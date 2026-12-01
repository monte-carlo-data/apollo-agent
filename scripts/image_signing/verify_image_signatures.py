#!/usr/bin/env python3
"""Verify the Cosign signatures on every image of an agent release.

Usage:
    python3 scripts/image_signing/verify_image_signatures.py --version 1.2.3 \\
        [--key cosign.pub] [--check-latest] [--ecr-regions us-east-1,eu-west-1] \\
        [--hub-repository montecarlodata/agent] [--no-hub] [--insecure-ignore-tlog]

Needs ``cosign`` and, for ECR, the ``aws`` CLI with any AWS identity. Each tag is resolved to
its digest and verified by digest. On ECR it first waits for the signature to reach the region,
since replication is asynchronous. Prints one line per image; exits 1 if any check fails.
"""

from __future__ import annotations

import argparse
import base64
import json
import os
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path

HUB_TARGETS = (
    "system-base",
    "oracle-pki",
    "azure",
    "cloudrun",
    "aws-proxied",
    "aws-generic",
    "lambda",
)
ECR_ACCOUNT = "590183797493"
ECR_REPOSITORY = "mcd-agent"
DEFAULT_KEY = Path(__file__).resolve().parents[2] / "cosign.pub"
SIG_POLL_SECONDS = 15
ACCEPT = ", ".join(
    [
        "application/vnd.oci.image.index.v1+json",
        "application/vnd.oci.image.manifest.v1+json",
        "application/vnd.docker.distribution.manifest.list.v2+json",
        "application/vnd.docker.distribution.manifest.v2+json",
    ]
)


class VerifyError(Exception):
    pass


def run(
    cmd: list[str], env: dict[str, str] | None = None, stdin: str | None = None
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(cmd, capture_output=True, text=True, env=env, input=stdin)


def http_head(url: str, headers: dict[str, str]) -> str | None:
    """The manifest digest at ``url``, or None if the registry has no such manifest."""
    request = urllib.request.Request(url, method="HEAD", headers=headers)
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            return response.headers.get("Docker-Content-Digest")
    except urllib.error.HTTPError as e:
        if e.code == 404:
            return None
        raise VerifyError(f"{url}: HTTP {e.code}") from e
    except urllib.error.URLError as e:
        raise VerifyError(f"{url}: {e.reason}") from e


def http_get_json(url: str) -> dict:
    try:
        with urllib.request.urlopen(url, timeout=30) as response:
            return json.load(response)
    except urllib.error.URLError as e:
        raise VerifyError(f"{url}: {e}") from e


class Registry:
    """Resolves tags to digests through the registry's HTTP API."""

    def __init__(
        self,
        host: str,
        repository: str,
        auth: str,
        ref_prefix: str,
        cosign_env: dict[str, str] | None = None,
    ):
        self.host, self.repository, self.auth = host, repository, auth
        self.ref_prefix = ref_prefix  # what cosign is given: <prefix>@<digest>
        self.cosign_env = cosign_env

    def digest(self, tag: str) -> str | None:
        url = f"https://{self.host}/v2/{self.repository}/manifests/{tag}"
        return http_head(url, {"Accept": ACCEPT, "Authorization": self.auth})

    @classmethod
    def docker_hub(cls, repository: str) -> Registry:
        scope = f"repository:{repository}:pull"
        token = http_get_json(
            f"https://auth.docker.io/token?service=registry.docker.io&scope={scope}"
        ).get("token")
        if not token:
            raise VerifyError(f"Docker Hub returned no pull token for {repository}")
        return cls("registry-1.docker.io", repository, f"Bearer {token}", repository)

    @classmethod
    def ecr(
        cls, account: str, region: str, repository: str, docker_config: Path
    ) -> Registry:
        """cosign does not log in to ECR from AWS credentials, so run ``cosign login``
        into a throwaway DOCKER_CONFIG."""
        result = run(["aws", "ecr", "get-login-password", "--region", region])
        if result.returncode != 0:
            raise VerifyError(
                f"aws ecr get-login-password failed: {result.stderr.strip()}"
            )
        password = result.stdout.strip()
        host = f"{account}.dkr.ecr.{region}.amazonaws.com"
        env = {**os.environ, "DOCKER_CONFIG": str(docker_config)}
        login = ["cosign", "login", host, "-u", "AWS", "--password-stdin"]
        result = run(login, env=env, stdin=password)
        if result.returncode != 0:
            raise VerifyError(f"cosign login {host} failed: {result.stderr.strip()}")
        basic = base64.b64encode(f"AWS:{password}".encode()).decode()
        return cls(host, repository, f"Basic {basic}", f"{host}/{repository}", env)


class Report:
    def __init__(self) -> None:
        self.failures = 0
        self.checks = 0

    def ok(self, ref: str, detail: str) -> None:
        self.checks += 1
        print(f"OK    {ref}  {detail}")

    def fail(self, ref: str, detail: str) -> None:
        self.checks += 1
        self.failures += 1
        print(f"FAIL  {ref}  {detail}")


def cosign_verify(
    key: Path, ref: str, ignore_tlog: bool, env: dict[str, str] | None = None
) -> str | None:
    """None when the signature verifies, else cosign's error."""
    cmd = ["cosign", "verify", "--key", str(key)]
    if ignore_tlog:
        cmd.append("--insecure-ignore-tlog")
    result = run(cmd + [ref], env=env)
    if result.returncode == 0:
        return None
    lines = result.stderr.strip().splitlines()
    return lines[-1] if lines else f"exit {result.returncode}"


def verify_tag(
    registry: Registry,
    tag: str,
    latest: str | None,
    args: argparse.Namespace,
    report: Report,
    wait_for_signature: bool = False,
) -> None:
    name = f"{registry.ref_prefix}:{tag}"
    digest = registry.digest(tag)
    if not digest:
        report.fail(name, "tag not found")
        return
    if wait_for_signature:
        sig_tag = digest.replace(":", "-") + ".sig"
        deadline = time.monotonic() + args.wait_seconds
        while not registry.digest(sig_tag):
            if time.monotonic() >= deadline:
                report.fail(
                    name, f"no signature in this region after {args.wait_seconds}s"
                )
                return
            time.sleep(SIG_POLL_SECONDS)
    ref = f"{registry.ref_prefix}@{digest}"
    error = cosign_verify(args.key, ref, args.insecure_ignore_tlog, registry.cosign_env)
    if error:
        report.fail(name, f"{digest}: {error}")
        return
    if latest is not None and args.check_latest:
        latest_digest = registry.digest(latest)
        if latest_digest != digest:
            report.fail(name, f"{latest} points to {latest_digest or 'nothing'}")
            return
    report.ok(name, digest)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Verify the signatures on an agent release."
    )
    parser.add_argument("--version", required=True, help="Release version, e.g. 1.2.3")
    parser.add_argument("--key", type=Path, default=DEFAULT_KEY)
    parser.add_argument(
        "--check-latest",
        action="store_true",
        help="Also require the latest tags to point to this release",
    )
    parser.add_argument("--hub-repository", default="montecarlodata/agent")
    parser.add_argument("--no-hub", action="store_true", help="Skip Docker Hub")
    parser.add_argument("--targets", default=",".join(HUB_TARGETS))
    parser.add_argument(
        "--ecr-regions", default="", help="Comma-separated; none skips ECR"
    )
    parser.add_argument("--ecr-account", default=ECR_ACCOUNT)
    parser.add_argument("--ecr-repository", default=ECR_REPOSITORY)
    parser.add_argument("--wait-seconds", type=int, default=600)
    parser.add_argument(
        "--insecure-ignore-tlog",
        action="store_true",
        help="Skip the Rekor transparency log check (offline verification)",
    )
    args = parser.parse_args(argv)
    if not args.key.is_file():
        print(f"public key {args.key} not found; pass --key", file=sys.stderr)
        return 2

    report = Report()
    if not args.no_hub:
        try:
            hub = Registry.docker_hub(args.hub_repository)
            for target in filter(None, args.targets.split(",")):
                verify_tag(
                    hub, f"{args.version}-{target}", f"latest-{target}", args, report
                )
        except VerifyError as e:
            report.fail(args.hub_repository, str(e))
    with tempfile.TemporaryDirectory() as docker_config:
        for region in filter(None, args.ecr_regions.split(",")):
            try:
                ecr = Registry.ecr(
                    args.ecr_account, region, args.ecr_repository, Path(docker_config)
                )
                verify_tag(
                    ecr, args.version, "latest", args, report, wait_for_signature=True
                )
            except VerifyError as e:
                report.fail(f"ecr {region}", str(e))
    if report.failures:
        print(f"{report.failures} check(s) failed")
        return 1
    if not report.checks:
        print(
            "nothing to verify: no Docker Hub targets and no --ecr-regions",
            file=sys.stderr,
        )
        return 2
    print("all signatures verified")
    return 0


if __name__ == "__main__":
    sys.exit(main())
