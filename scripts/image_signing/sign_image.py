#!/usr/bin/env python3
"""Sign a published agent image with Cosign, by digest, and verify the signature.

Usage:
    python3 scripts/image_signing/sign_image.py --image montecarlodata/agent:1.2.3-azure \\
        [--registry dockerhub|ecr] [--recursive] [--expected-pub cosign.pub] \\
        [--key awskms:///alias/caas-agent-image-signing] [--pub-out signing.pub] [--no-tlog]

Runs on the CI host (stdlib only) and drives ``cosign``, plus ``docker`` (Docker Hub) or
``aws`` (ECR) to resolve the tag to a digest. The signature goes in the legacy
``sha256-<digest>.sig`` tag. The key defaults to ``$COSIGN_KMS_KEY``. With it empty, a
dev run (no ``--expected-pub``) signs nothing and exits 0, while a prod run fails;
``COSIGN_SIGNING_DISABLED=true`` turns signing off deliberately.
Build logs are public: never print anything secret.
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import json
import os
import re
import subprocess
import sys
import time
from pathlib import Path

DIGEST_RE = re.compile(r"^sha256:[0-9a-f]{64}$")
VERIFY_ATTEMPTS = 3
VERIFY_RETRY_SECONDS = 10
# cosign errors that mean the signature is wrong: retrying them would only hide a real
# failure. "no signatures found" is retried: a just-pushed .sig tag can lag.
SIGNATURE_FAILURES = re.compile(
    r"no matching signatures|invalid signature", re.IGNORECASE
)


class SigningError(Exception):
    pass


def run(cmd: list[str]) -> subprocess.CompletedProcess[str]:
    return subprocess.run(cmd, capture_output=True, text=True)


def split_ref(image: str) -> tuple[str, str]:
    """``repo:tag`` -> (repo, tag). The tag is required; a digest ref is refused."""
    if "@" in image:
        raise SigningError(f"pass the image by tag, not by digest: {image}")
    repo, sep, tag = image.rpartition(":")
    if not sep or "/" in tag or not repo:
        raise SigningError(f"image has no tag: {image}")
    return repo, tag


def resolve_digest(image: str, registry: str) -> str:
    repo, tag = split_ref(image)
    if registry == "ecr":
        # <account>.dkr.ecr.<region>.amazonaws.com/<repository>
        host, _, repository = repo.partition("/")
        region = host.split(".")[3] if host.count(".") >= 5 else ""
        cmd = ["aws", "ecr", "describe-images", "--repository-name", repository]
        cmd += ["--image-ids", f"imageTag={tag}"]
        cmd += ["--query", "imageDetails[0].imageDigest", "--output", "text"]
        if region:
            cmd += ["--region", region]
    else:
        cmd = ["docker", "buildx", "imagetools", "inspect", image]
        cmd += ["--format", "{{json .Manifest.Digest}}"]
    result = run(cmd)
    digest = result.stdout.strip().strip('"')
    if result.returncode != 0 or not DIGEST_RE.match(digest):
        detail = result.stderr.strip() or digest or "no output"
        raise SigningError(f"could not resolve {image} to a digest: {detail}")
    return digest


def child_digests(ref: str) -> list[str]:
    """Digests of the manifests in the index at ``ref``; empty for a single manifest."""
    result = run(["docker", "buildx", "imagetools", "inspect", ref, "--raw"])
    try:
        manifests = json.loads(result.stdout).get("manifests", [])
    except (ValueError, AttributeError):
        manifests = None
    if result.returncode != 0 or not isinstance(manifests, list):
        detail = result.stderr.strip() or "unreadable manifest"
        raise SigningError(f"could not read {ref}: {detail}")
    digests: list[str] = []
    for m in manifests:
        digest = m.get("digest") if isinstance(m, dict) else None
        if not isinstance(digest, str) or not DIGEST_RE.match(digest):
            raise SigningError(f"index {ref} lists an invalid child digest")
        digests.append(digest)
    return digests


def der_fingerprint(pem: str) -> str:
    """SHA-256 of the DER public key inside a PEM block (the base64 body is the DER)."""
    body = re.search(
        r"-----BEGIN PUBLIC KEY-----(.+?)-----END PUBLIC KEY-----", pem, re.DOTALL
    )
    if not body:
        raise SigningError("not a PEM public key")
    der = base64.b64decode("".join(body.group(1).split()))
    return hashlib.sha256(der).hexdigest()


def export_public_key(key: str, pub_out: Path) -> str:
    result = run(["cosign", "public-key", "--key", key])
    if result.returncode != 0:
        raise SigningError(f"cosign public-key failed: {result.stderr.strip()}")
    pub_out.write_text(result.stdout)
    return der_fingerprint(result.stdout)


def check_expected_pub(fingerprint: str, expected_pub: Path) -> None:
    if not expected_pub.is_file():
        raise SigningError(f"expected public key {expected_pub} is missing")
    expected = der_fingerprint(expected_pub.read_text())
    if fingerprint != expected:
        raise SigningError(
            f"signing key does not match {expected_pub}: "
            f"key {fingerprint}, file {expected}"
        )


def sign(key: str, ref: str, recursive: bool, tlog: bool) -> None:
    cmd = ["cosign", "sign", "--yes", "--key", key]
    # cosign 3 defaults to an OCI 1.1 bundle; the legacy .sig tag verifies with every
    # cosign version and needs no registry referrers support.
    cmd += ["--new-bundle-format=false", "--use-signing-config=false"]
    if recursive:
        cmd.append("--recursive")
    if not tlog:
        cmd.append("--tlog-upload=false")
    result = run(cmd + [ref])
    if result.returncode != 0:
        raise SigningError(f"cosign sign failed for {ref}: {result.stderr.strip()}")


def verify(pub: Path, ref: str, tlog: bool) -> None:
    cmd = ["cosign", "verify", "--key", str(pub)]
    if not tlog:
        cmd.append("--insecure-ignore-tlog")
    cmd.append(ref)
    for attempt in range(1, VERIFY_ATTEMPTS + 1):
        result = run(cmd)
        if result.returncode == 0:
            return
        error = result.stderr.strip()
        if SIGNATURE_FAILURES.search(error) or attempt == VERIFY_ATTEMPTS:
            raise SigningError(f"cosign verify failed for {ref}: {error}")
        print(f"verify attempt {attempt} failed, retrying in {VERIFY_RETRY_SECONDS}s")
        time.sleep(VERIFY_RETRY_SECONDS)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Sign a published image by digest.")
    parser.add_argument("--image", required=True, help="Published image, by tag")
    parser.add_argument("--registry", choices=("dockerhub", "ecr"), default="dockerhub")
    parser.add_argument(
        "--recursive", action="store_true", help="Also sign index children"
    )
    parser.add_argument("--key", default=os.environ.get("COSIGN_KMS_KEY", ""))
    parser.add_argument("--expected-pub", type=Path, help="Fail unless the key matches")
    parser.add_argument("--pub-out", type=Path, default=Path("signing.pub"))
    # Local tests only: keeps throwaway signatures out of the public Rekor log.
    parser.add_argument("--no-tlog", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args(argv)

    if os.environ.get("COSIGN_SIGNING_DISABLED", "").lower() == "true":
        print(f"COSIGN_SIGNING_DISABLED is set: not signing {args.image}")
        return 0
    if not args.key:
        if args.expected_pub:
            print(
                "IMAGE SIGNING FAILED: COSIGN_KMS_KEY is not set but --expected-pub "
                "is given: refusing to skip signing",
                file=sys.stderr,
            )
            return 1
        print(f"COSIGN_KMS_KEY is not set: not signing {args.image}")
        return 0
    try:
        repo = split_ref(args.image)[0]
        ref = f"{repo}@{resolve_digest(args.image, args.registry)}"
        fingerprint = export_public_key(args.key, args.pub_out)
        if args.expected_pub:
            check_expected_pub(fingerprint, args.expected_pub)
        sign(args.key, ref, args.recursive, tlog=not args.no_tlog)
        verify(args.pub_out, ref, tlog=not args.no_tlog)
        children = child_digests(ref) if args.recursive else []
        for child in children:
            verify(args.pub_out, f"{repo}@{child}", tlog=not args.no_tlog)
    except SigningError as e:
        print(f"IMAGE SIGNING FAILED: {e}", file=sys.stderr)
        return 1
    print(
        f"signed and verified {ref} and {len(children)} child manifest(s) "
        f"(key sha256 {fingerprint})"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
