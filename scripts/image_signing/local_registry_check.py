#!/usr/bin/env python3
"""Run sign_image.py against a throwaway local registry with real cosign, docker and buildx.

Usage:
    python3 scripts/image_signing/local_registry_check.py [--port 5055]

Run by hand (not in CI) before changing sign_image.py or bumping cosign; paste the
output in the PR. Uses file keys from ``cosign generate-key-pair`` and ``--no-tlog``,
so nothing reaches Rekor. Starts its own ``registry:2`` and buildx builder and
removes both on exit.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import subprocess
import sys
import tempfile
import uuid
from pathlib import Path

HERE = Path(__file__).resolve().parent
SIGN_IMAGE = HERE / "sign_image.py"
sys.path.insert(0, str(HERE))
from sign_image import SIGNATURE_FAILURES  # noqa: E402

ENV = {**os.environ, "COSIGN_PASSWORD": ""}
ATTESTATION = "attestation-manifest"


class CheckFailed(Exception):
    pass


def run(cmd: list[str], check: bool = True) -> subprocess.CompletedProcess[str]:
    result = subprocess.run(cmd, capture_output=True, text=True, env=ENV)
    if check and result.returncode != 0:
        raise CheckFailed(f"{' '.join(cmd)} failed: {result.stderr.strip()}")
    return result


def sign_image(*args: str) -> subprocess.CompletedProcess[str]:
    return run([sys.executable, str(SIGN_IMAGE), "--no-tlog", *args], check=False)


def cosign_verify(pub: Path, ref: str) -> subprocess.CompletedProcess[str]:
    cmd = ["cosign", "verify", "--key", str(pub), "--insecure-ignore-tlog", ref]
    return run(cmd, check=False)


def digest_of(ref: str) -> str:
    out = run(["docker", "buildx", "imagetools", "inspect", ref, "--raw"]).stdout
    return "sha256:" + hashlib.sha256(out.encode()).hexdigest()


def children(ref: str) -> list[tuple[str, str]]:
    """(digest, label) for each manifest in an index; label is the platform or 'attestation'."""
    index = json.loads(
        run(["docker", "buildx", "imagetools", "inspect", ref, "--raw"]).stdout
    )
    result = []
    for m in index.get("manifests", []):
        annotations = m.get("annotations", {})
        if annotations.get("vnd.docker.reference.type") == ATTESTATION:
            label = "attestation"
        else:
            p = m.get("platform", {})
            label = f"{p.get('os')}/{p.get('architecture')}"
        result.append((m["digest"], label))
    return result


class Checks:
    def __init__(self) -> None:
        self.failures: list[str] = []

    def expect(self, name: str, ok: bool, detail: str = "") -> None:
        print(
            f"{'PASS' if ok else 'FAIL'}  {name}"
            + (f": {detail}" if detail and not ok else "")
        )
        if not ok:
            self.failures.append(name)


def build(builder: str, ref: str, context: Path, platforms: str, attest: bool) -> None:
    cmd = ["docker", "buildx", "build", "--builder", builder, "--platform", platforms]
    if attest:
        cmd += ["--sbom=true", "--provenance=mode=max"]
    else:
        cmd += ["--sbom=false", "--provenance=false"]
    run(cmd + ["--tag", ref, "--push", str(context)])


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Check sign_image.py on a local registry."
    )
    parser.add_argument("--port", type=int, default=5055)
    args = parser.parse_args(argv)

    suffix = uuid.uuid4().hex[:8]
    registry, builder = f"sign-check-registry-{suffix}", f"sign-check-{suffix}"
    repo = f"localhost:{args.port}/sign-check"
    checks = Checks()
    version = re.search(r"GitVersion:\s+(\S+)", run(["cosign", "version"]).stdout)
    print(f"cosign {version.group(1) if version else 'unknown'}")

    with tempfile.TemporaryDirectory() as tmp:
        work = Path(tmp)
        for name in ("key", "other"):
            (work / name).mkdir()
            run(
                [
                    "cosign",
                    "generate-key-pair",
                    "--output-key-prefix",
                    str(work / name / "cosign"),
                ]
            )
        key, pub = work / "key" / "cosign.key", work / "key" / "cosign.pub"
        other_pub = work / "other" / "cosign.pub"
        (work / "ctx").mkdir()
        (work / "ctx" / "hello").write_text(suffix)
        (work / "ctx" / "Dockerfile").write_text("FROM scratch\nCOPY hello /hello\n")
        (work / "buildkitd.toml").write_text(
            f'[registry."localhost:{args.port}"]\n  http = true\n  insecure = true\n'
        )

        try:
            run(
                [
                    "docker",
                    "run",
                    "-d",
                    "--name",
                    registry,
                    "-p",
                    f"{args.port}:5000",
                    "registry:2",
                ]
            )
            run(
                [
                    "docker",
                    "buildx",
                    "create",
                    "--name",
                    builder,
                    "--driver",
                    "docker-container",
                    "--driver-opt",
                    "network=host",
                    "--buildkitd-config",
                    str(work / "buildkitd.toml"),
                ]
            )
            multi, single = f"{repo}:multi", f"{repo}:single"
            unsigned, wrong_pub = f"{repo}:unsigned", f"{repo}:wrong-pub"
            build(builder, multi, work / "ctx", "linux/amd64,linux/arm64", attest=True)
            for ref in (single, unsigned, wrong_pub):
                (work / "ctx" / "hello").write_text(ref)
                build(builder, ref, work / "ctx", "linux/amd64", attest=False)
            base = ["--key", str(key), "--pub-out", str(work / "signing.pub")]

            # Positive: multi-arch index with SBOM and provenance, signed recursively.
            r = sign_image(
                "--image", multi, "--recursive", "--expected-pub", str(pub), *base
            )
            checks.expect(
                "multi-arch --recursive signs and verifies", r.returncode == 0, r.stderr
            )
            kids = children(multi)
            checks.expect(
                "sign_image verified every child",
                f"and {len(kids)} child manifest(s)" in r.stdout,
                r.stdout,
            )
            index = f"{repo}@{digest_of(multi)}"
            tree = run(["cosign", "tree", index], check=False).stdout
            checks.expect("cosign tree shows the .sig tag", ".sig" in tree, tree)
            checks.expect(
                "index has platform and attestation children", len(kids) >= 4, str(kids)
            )
            for digest, label in kids:
                v = cosign_verify(pub, f"{repo}@{digest}")
                checks.expect(
                    f"--recursive signed child {label}",
                    v.returncode == 0,
                    v.stderr.strip(),
                )

            # Positive: single manifest, no --recursive.
            r = sign_image("--image", single, *base)
            checks.expect(
                "single manifest signs and verifies", r.returncode == 0, r.stderr
            )

            # Negative: each must fail.
            r = sign_image(
                "--image", wrong_pub, "--expected-pub", str(other_pub), *base
            )
            checks.expect(
                "wrong --expected-pub fails",
                r.returncode != 0 and "does not match" in r.stderr,
                r.stderr,
            )
            v = cosign_verify(pub, f"{repo}@{digest_of(wrong_pub)}")
            checks.expect(
                "wrong --expected-pub left the image unsigned", v.returncode != 0
            )

            v = cosign_verify(other_pub, f"{repo}@{digest_of(single)}")
            checks.expect(
                "second key fails, matched as not retryable",
                v.returncode != 0 and bool(SIGNATURE_FAILURES.search(v.stderr)),
                v.stderr.strip(),
            )
            v = cosign_verify(pub, f"{repo}@{digest_of(unsigned)}")
            checks.expect(
                "unsigned digest fails with the retryable 'no signatures found'",
                v.returncode != 0
                and "no signatures found" in v.stderr
                and not SIGNATURE_FAILURES.search(v.stderr),
                v.stderr.strip(),
            )
            r = sign_image("--image", f"{repo}:missing", *base)
            checks.expect("missing tag fails", r.returncode != 0, r.stdout)
        except CheckFailed as e:
            checks.expect("setup", False, str(e))
        finally:
            run(["docker", "buildx", "rm", "--force", builder], check=False)
            run(["docker", "rm", "-f", registry], check=False)

    if checks.failures:
        print(f"\n{len(checks.failures)} check(s) failed")
        return 1
    print("\nall checks passed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
