#!/usr/bin/env python3
"""Steps of the Layer 3 CircleCI jobs that must keep account details out of the public log.

Stdlib only, Python >= 3.9: the build job runs it with the machine image's Python, the run
job with the bare CI Python. The CircleCI logs of this repo are public, so:

    assume-role   exchange $CIRCLE_OIDC_TOKEN_V2 for role credentials (STS
                  AssumeRoleWithWebIdentity) and append them as exports to an env file
                  ($BASH_ENV). Prints the expiry only, never the role ARN or credentials.
    quiet         run a command (terraform, docker push) with its output in a log file.
                  On success print only the summary lines; on failure only the
                  terraform `Error:` blocks, redacted. `--stdout` sends stdout to its own
                  file (for `terraform output -json`).
    redact        copy stdin to stdout through the redaction filter.
    output        print one non-identifying output of `terraform output -json`.
    check-stack   compare the stack's outputs with the context, printing no values.
    mirror-release   copy the published release manifest into the Layer 3 repository
                  (same digest) unless the tag is there, then check its digest.
    verify-release   check the repository's release tag is the published image.
    validate      the validation gate: mc_check.py validate over the requested connection
                  types the stack has a test connection for, retried after a wait while it
                  reports FAIL (IAM changes of an apply take a couple of minutes to apply).

Exit codes: 0 ok, 1 gate failed / mismatch, 2 usage or AWS error; `quiet` exits with the
command's code.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from pathlib import Path
from typing import Any, Callable, Iterable, Sequence

EXIT_OK = 0
EXIT_FAIL = 1
EXIT_USAGE = 2
# mc_check.py validate
MC_FAIL = 1
MC_NOTHING_VALIDATED = 7

ALL_TYPES = "all"
# Outputs `output` may print: none identifies an account, agent, deployment or connection.
PRINTABLE_OUTPUTS = (
    "platform",
    "image_variant",
    "health_initial_wait_seconds",
    "health_timeout_seconds",
)
DEFAULT_SUMMARY = (
    r"^(Apply complete!|No changes\.|Terraform has been successfully initialized!)"
)
MAX_BLOCKS = 10
MAX_BLOCK_LINES = 30

STS_NS = {"sts": "https://sts.amazonaws.com/doc/2011-06-15/"}


def log(message: str) -> None:
    print(message, file=sys.stderr, flush=True)


# ---------------------------------------------------------------------------------------
# Redaction


_REDACTIONS: tuple[tuple[re.Pattern[str], str], ...] = (
    (re.compile(r"https?://[^\s\"'<>]+"), "<url>"),
    (re.compile(r"\barn:aws[a-z-]*:[^\s\"'<>,()\[\]{}]*"), "<arn>"),
    (
        re.compile(
            r"\b[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\b"
        ),
        "<uuid>",
    ),
    (re.compile(r"\b(?:AKIA|ASIA)[A-Z0-9]{16}\b"), "<access-key-id>"),
    (re.compile(r"(?<!\d)\d{12}(?!\d)"), "<account-id>"),
)


def redact(text: str) -> str:
    """Replace URLs, AWS ARNs, UUIDs, access key ids and 12-digit account ids."""
    for pattern, replacement in _REDACTIONS:
        text = pattern.sub(replacement, text)
    return text


_BOX = re.compile(r"^[│╷╵]\s?")


def error_blocks(lines: Iterable[str]) -> list[list[str]]:
    """The `Error:` diagnostics of terraform output, plain (-no-color) or boxed.

    A block runs from its `Error:` line to the next diagnostic, the box's closing `╵`, or
    the end of the log; at most MAX_BLOCKS blocks of MAX_BLOCK_LINES lines.
    """
    blocks: list[list[str]] = []
    current: list[str] | None = None
    for raw in lines:
        raw = raw.rstrip("\n")
        text = _BOX.sub("", raw).rstrip()
        if re.match(r"(Error|ERROR|error): ", text):
            current = [text]
            blocks.append(current)
            continue
        if current is None:
            continue
        if text.startswith("Warning: ") or raw.startswith("╵"):
            current = None
            continue
        current.append(text)
    trimmed: list[list[str]] = []
    for block in blocks[:MAX_BLOCKS]:
        while block and not block[-1]:
            block.pop()
        if len(block) > MAX_BLOCK_LINES:
            block = block[:MAX_BLOCK_LINES] + ["  [... block truncated ...]"]
        trimmed.append(block)
    return trimmed


# ---------------------------------------------------------------------------------------
# quiet


def quiet(
    command: Sequence[str],
    log_path: Path,
    stdout_path: Path | None,
    summary: str,
    runner: Callable[..., int] | None = None,
) -> int:
    log_path.parent.mkdir(parents=True, exist_ok=True)
    name = " ".join([Path(command[0]).name, *command[1:2]])
    run = runner or _run
    with _private_file(log_path) as err:
        if stdout_path is None:
            code = run(command, err, err)
        else:
            with _private_file(stdout_path) as out:
                code = run(command, out, err)
    text = log_path.read_text(errors="replace")
    if code == 0:
        lines = [redact(line) for line in text.splitlines() if re.search(summary, line)]
        for line in lines or [f"{name}: done"]:
            print(line)
        return 0
    print(f"{name} failed (exit {code}). Full log not published; reproduce locally.")
    blocks = error_blocks(text.splitlines())
    if not blocks:
        print("No `Error:` block in the log.")
    for block in blocks:
        print(redact("\n".join(block)))
        print()
    return code


def _run(command: Sequence[str], out: Any, err: Any) -> int:
    try:
        return subprocess.run(list(command), stdout=out, stderr=err).returncode
    except OSError as error:
        err.write(f"Error: cannot run {command[0]}: {type(error).__name__}\n")
        return 127


class _private_file:
    """Open a file readable by the owner only."""

    def __init__(self, path: Path, mode: str = "w") -> None:
        self.path, self.mode = path, mode
        self.handle: Any = None

    def __enter__(self) -> Any:
        flags = (
            os.O_WRONLY | os.O_CREAT | (os.O_APPEND if "a" in self.mode else os.O_TRUNC)
        )
        self.handle = os.fdopen(os.open(self.path, flags, 0o600), self.mode)
        return self.handle

    def __exit__(self, *exc: object) -> None:
        self.handle.close()


# ---------------------------------------------------------------------------------------
# assume-role


class StsError(Exception):
    pass


def sts_endpoint(region: str) -> str:
    return f"https://sts.{region}.amazonaws.com/"


def assume_role_with_web_identity(
    role_arn: str,
    token: str,
    session_name: str,
    duration: int,
    region: str,
    opener: Callable[[urllib.request.Request], Any] | None = None,
) -> dict[str, str]:
    """AssumeRoleWithWebIdentity is not signed: the OIDC token is the credential."""
    body = urllib.parse.urlencode(
        {
            "Action": "AssumeRoleWithWebIdentity",
            "Version": "2011-06-15",
            "RoleArn": role_arn,
            "RoleSessionName": session_name,
            "WebIdentityToken": token,
            "DurationSeconds": str(duration),
        }
    ).encode()
    request = urllib.request.Request(
        sts_endpoint(region),
        data=body,
        headers={"Content-Type": "application/x-www-form-urlencoded"},
        method="POST",
    )
    open_ = opener or (lambda r: urllib.request.urlopen(r, timeout=30))
    try:
        with open_(request) as response:
            payload = response.read()
    except urllib.error.HTTPError as error:
        raise StsError(f"HTTP {error.code} {_sts_error_code(error.read())}".rstrip())
    except (urllib.error.URLError, OSError) as error:
        raise StsError(f"cannot reach STS: {type(error).__name__}")
    try:
        root = ET.fromstring(payload)
    except ET.ParseError:
        raise StsError("STS response is not XML")
    creds = root.find(".//sts:Credentials", STS_NS)
    if creds is None:
        raise StsError("STS response has no credentials")
    values = {
        key: (creds.findtext(f"sts:{key}", default="", namespaces=STS_NS) or "")
        for key in ("AccessKeyId", "SecretAccessKey", "SessionToken", "Expiration")
    }
    if not all(values.values()):
        raise StsError("STS response has incomplete credentials")
    return values


def _sts_error_code(payload: bytes) -> str:
    """Only the error code: STS messages can name the role ARN (account id)."""
    try:
        code = ET.fromstring(payload).find(".//sts:Code", STS_NS)
    except ET.ParseError:
        return ""
    if code is None or not code.text:
        return ""
    return code.text


def session_name(raw: str) -> str:
    cleaned = re.sub(r"[^\w+=,.@-]", "-", raw)[:64]
    return cleaned if len(cleaned) >= 2 else "apollo-agent-layer3"


def _shell_quote(value: str) -> str:
    return "'" + value.replace("'", "'\"'\"'") + "'"


def assume_role(args: argparse.Namespace, opener: Any = None) -> int:
    role_arn = os.environ.get(args.role_arn_env, "")
    token = os.environ.get(args.token_env, "")
    region = os.environ.get("AWS_REGION") or os.environ.get("AWS_DEFAULT_REGION", "")
    missing = [
        name
        for name, value in (
            (args.role_arn_env, role_arn),
            (args.token_env, token),
            ("AWS_REGION", region),
        )
        if not value
    ]
    if missing:
        log(f"error: not set: {', '.join(missing)} (context apollo-agent-layer3?)")
        return EXIT_USAGE
    try:
        creds = assume_role_with_web_identity(
            role_arn,
            token,
            session_name(args.session_name),
            args.duration,
            region,
            opener,
        )
    except StsError as error:
        log(f"error: could not assume the role in {args.role_arn_env}: {error}")
        return EXIT_USAGE
    exports = {
        "AWS_ACCESS_KEY_ID": creds["AccessKeyId"],
        "AWS_SECRET_ACCESS_KEY": creds["SecretAccessKey"],
        "AWS_SESSION_TOKEN": creds["SessionToken"],
        "AWS_REGION": region,
        "AWS_DEFAULT_REGION": region,
    }
    with _private_file(args.env_file, "a") as handle:
        for key, value in exports.items():
            handle.write(f"export {key}={_shell_quote(value)}\n")
    print(
        f"assumed the role in {args.role_arn_env} for {args.duration}s "
        f"(expires {creds['Expiration']})"
    )
    return EXIT_OK


# ---------------------------------------------------------------------------------------
# terraform outputs


class UsageError(Exception):
    pass


def load_outputs(path: Path) -> dict[str, Any]:
    """`terraform output -json`: {name: {"value": ..., "sensitive": ..., "type": ...}}."""
    try:
        data = json.loads(path.read_text())
    except (OSError, ValueError) as error:
        raise UsageError(f"cannot read {path}: {type(error).__name__}") from None
    if not isinstance(data, dict):
        raise UsageError(f"{path} is not a terraform output -json object")
    return {
        name: item.get("value") if isinstance(item, dict) else None
        for name, item in data.items()
    }


def output_value(path: Path, name: str) -> str:
    if name not in PRINTABLE_OUTPUTS:
        raise UsageError(f"{name} is not one of {', '.join(PRINTABLE_OUTPUTS)}")
    value = load_outputs(path).get(name)
    if value is None or isinstance(value, (dict, list)):
        raise UsageError(f"output {name} is missing or not a scalar")
    return str(value)


def check_stack(
    path: Path, platform: str, expected: dict[str, str | None]
) -> list[str]:
    """Names of outputs that differ from the expected values (values never printed)."""
    outputs = load_outputs(path)
    problems = []
    if outputs.get("platform") != platform:
        problems.append("platform")
    for name, value in expected.items():
        if value is not None and outputs.get(name) != value:
            problems.append(name)
    if not isinstance(outputs.get("connection_ids"), dict):
        problems.append("connection_ids")
    return problems


# ---------------------------------------------------------------------------------------
# validate


def parse_csv(value: str) -> list[str]:
    items: list[str] = []
    for item in value.split(","):
        item = item.strip()
        if item and item not in items:
            items.append(item)
    return items


def types_to_validate(requested: list[str], covered: Iterable[str]) -> list[str]:
    covered = list(covered)
    if ALL_TYPES in requested:
        return sorted(covered)
    return [t for t in requested if t in covered]


def report_outcomes(report: Path) -> list[str]:
    try:
        data = json.loads(report.read_text())
        return [str(r.get("outcome")) for r in data.get("results", [])]
    except (OSError, ValueError, AttributeError):
        return []


def validate(
    args: argparse.Namespace,
    runner: Callable[[list[str]], int] | None = None,
    sleep: Callable[[float], None] = time.sleep,
) -> int:
    connection_ids = load_outputs(args.outputs).get("connection_ids")
    if not isinstance(connection_ids, dict):
        raise UsageError(f"{args.outputs} has no connection_ids map")
    requested = parse_csv(args.requested)
    types = types_to_validate(requested, connection_ids)
    uncovered = [t for t in requested if t != ALL_TYPES and t not in connection_ids]
    if uncovered:
        print(
            f"no test connection on this agent (manual checklist): {', '.join(uncovered)}"
        )
    if not types:
        print(
            "none of the requested connection types has a test connection here; "
            "nothing to validate"
        )
        return EXIT_OK
    print(f"validating: {', '.join(types)}")
    command = [
        sys.executable,
        str(args.mc_check),
        "validate",
        "--connection-ids",
        f"{args.outputs}:connection_ids.value",
        "--types",
        ",".join(types),
        "--report",
        str(args.report),
    ]
    run = runner or (lambda cmd: subprocess.run(cmd).returncode)
    code = EXIT_OK
    for attempt in range(1, args.attempts + 1):
        code = run(command)
        if code not in (MC_FAIL, MC_NOTHING_VALIDATED):
            break
        if attempt < args.attempts:
            what = "FAIL" if code == MC_FAIL else "nothing validated"
            print(
                f"attempt {attempt}/{args.attempts}: {what}; retrying in "
                f"{args.retry_wait}s (an apply's IAM changes take a few minutes)"
            )
            sleep(args.retry_wait)
    if code == MC_FAIL:
        print("gate: FAIL (a connection failed validation)")
        return EXIT_FAIL
    if code == MC_NOTHING_VALIDATED:
        print("gate: FAIL (no connection could be validated: backend errors or skips)")
        return EXIT_FAIL
    if code != EXIT_OK:
        print(f"gate: FAIL (mc_check.py exited {code})")
        return code
    if args.fail_on_warn and "WARN" in report_outcomes(args.report):
        print("gate: FAIL (a connection ended WARN and --fail-on-warn is set)")
        return EXIT_FAIL
    print("gate: PASS")
    return EXIT_OK


# ---------------------------------------------------------------------------------------
# Release mirror (C-IMG): the test agent is reset to the published release before the
# branch upgrade. The mirror is a carbon copy of Docker Hub's linux/amd64 manifest of
# <release>-<variant>, so the Layer 3 repository's tag must have that exact manifest digest.
# Any branch can assume the build role, so the run job checks the digest before using it.


class RegistryError(Exception):
    pass


HUB_AUTH = "https://auth.docker.io/token?service=registry.docker.io&scope=repository:{repo}:pull"
HUB_MANIFEST = "https://registry-1.docker.io/v2/{repo}/manifests/{ref}"
MANIFEST_ACCEPT = ", ".join(
    (
        "application/vnd.oci.image.index.v1+json",
        "application/vnd.docker.distribution.manifest.list.v2+json",
        "application/vnd.oci.image.manifest.v1+json",
        "application/vnd.docker.distribution.manifest.v2+json",
    )
)
INDEX_TYPES = (
    "application/vnd.oci.image.index.v1+json",
    "application/vnd.docker.distribution.manifest.list.v2+json",
)
_DIGEST = re.compile(r"^sha256:[0-9a-f]{64}$")


def _get(
    url: str, headers: dict[str, str], opener: Any
) -> tuple[bytes, dict[str, str]]:
    request = urllib.request.Request(url, headers=headers)
    open_ = opener or (lambda r: urllib.request.urlopen(r, timeout=30))
    try:
        with open_(request) as response:
            return response.read(), {k.lower(): v for k, v in response.headers.items()}
    except urllib.error.HTTPError as error:
        raise RegistryError(
            f"HTTP {error.code} from {urllib.parse.urlsplit(url).hostname}"
        )
    except (urllib.error.URLError, OSError) as error:
        raise RegistryError(
            f"cannot reach {urllib.parse.urlsplit(url).hostname}: {type(error).__name__}"
        )


def hub_platform_digest(
    repository: str, tag: str, platform: str = "linux/amd64", opener: Any = None
) -> str:
    """Digest of the `platform` image manifest of a public Docker Hub tag."""
    body, _ = _get(HUB_AUTH.format(repo=repository), {}, opener)
    try:
        token = json.loads(body)["token"]
    except (ValueError, KeyError, TypeError):
        raise RegistryError("Docker Hub returned no pull token") from None
    body, headers = _get(
        HUB_MANIFEST.format(repo=repository, ref=urllib.parse.quote(tag)),
        {"Authorization": f"Bearer {token}", "Accept": MANIFEST_ACCEPT},
        opener,
    )
    try:
        manifest = json.loads(body)
    except ValueError:
        raise RegistryError(f"{repository}:{tag} manifest is not JSON") from None
    media_type = manifest.get("mediaType") or headers.get("content-type", "")
    os_name, _, arch = platform.partition("/")
    if media_type in INDEX_TYPES or "manifests" in manifest:
        matches = [
            m.get("digest")
            for m in manifest.get("manifests", [])
            if isinstance(m, dict)
            and (m.get("platform") or {}).get("os") == os_name
            and (m.get("platform") or {}).get("architecture") == arch
        ]
        if len(matches) != 1 or not isinstance(matches[0], str):
            raise RegistryError(
                f"{repository}:{tag} has {len(matches)} {platform} manifests"
            )
        digest = matches[0]
    else:
        # A single manifest: its digest is the sha256 of the bytes served.
        digest = "sha256:" + hashlib.sha256(body).hexdigest()
    if not _DIGEST.match(digest):
        raise RegistryError(f"{repository}:{tag} has a malformed digest")
    return digest


def split_repository(repository_url: str) -> tuple[str, str]:
    """`<registry>/<name>` -> (registry, name)."""
    registry, _, name = repository_url.partition("/")
    if not registry or not name:
        raise UsageError("the image repository must be <registry>/<name>")
    return registry, name


def ecr_image_digest(repository_url: str, tag: str) -> str | None:
    """Manifest digest of an ECR tag, None when the tag is absent. Uses boto3 when it is
    installed (run job), the AWS CLI otherwise (build job, machine image)."""
    _, name = split_repository(repository_url)
    try:
        import boto3  # type: ignore[import-not-found]
        from botocore.exceptions import BotoCoreError, ClientError  # type: ignore
    except ImportError:
        return _ecr_digest_cli(name, tag)
    try:
        response = boto3.client("ecr").describe_images(
            repositoryName=name, imageIds=[{"imageTag": tag}]
        )
    except ClientError as error:
        code = error.response.get("Error", {}).get("Code", "")
        if code == "ImageNotFoundException":
            return None
        raise RegistryError(f"ECR DescribeImages: {code}") from None
    except BotoCoreError as error:
        raise RegistryError(f"ECR DescribeImages: {type(error).__name__}") from None
    details = response.get("imageDetails") or [{}]
    return details[0].get("imageDigest")


def _ecr_digest_cli(name: str, tag: str) -> str | None:
    proc = subprocess.run(
        [
            "aws",
            "ecr",
            "describe-images",
            "--repository-name",
            name,
            "--image-ids",
            f"imageTag={tag}",
            "--query",
            "imageDetails[0].imageDigest",
            "--output",
            "text",
        ],
        capture_output=True,
        text=True,
    )
    if proc.returncode == 0:
        return proc.stdout.strip() or None
    if "ImageNotFoundException" in proc.stderr:
        return None
    code = re.search(r"An error occurred \((\w+)\)", proc.stderr)
    raise RegistryError(
        f"ECR DescribeImages: {code.group(1) if code else 'aws CLI failed'}"
    )


def _source(args: argparse.Namespace) -> str:
    return f"{args.source_repository}:{args.tag}-{args.variant}"


def compare_release(
    args: argparse.Namespace, current: str | None, published: str
) -> int:
    source = _source(args)
    if current is None:
        print(
            f"release tag {args.tag} is not in the Layer 3 repository (the build job mirrors it)"
        )
        return EXIT_FAIL
    if current != published:
        print(
            f"release tag {args.tag} in the Layer 3 repository is NOT the published image: "
            f"{current} != {source} {args.platform} {published}. A wrong image was pushed "
            "under the release tag; an admin must delete the tag (immutable) and re-mirror."
        )
        return EXIT_FAIL
    print(f"release tag {args.tag} is {source} {args.platform} ({published})")
    return EXIT_OK


def verify_release(
    args: argparse.Namespace,
    hub: Callable[..., str] = hub_platform_digest,
    describe: Callable[[str, str], str | None] = ecr_image_digest,
) -> int:
    repository = _repository(args)
    try:
        published = hub(
            args.source_repository, f"{args.tag}-{args.variant}", args.platform
        )
        current = describe(repository, args.tag)
    except RegistryError as error:
        print(f"could not check the release image: {error}")
        return EXIT_USAGE
    return compare_release(args, current, published)


def mirror_release(
    args: argparse.Namespace,
    hub: Callable[..., str] = hub_platform_digest,
    describe: Callable[[str, str], str | None] = ecr_image_digest,
    runner: Callable[..., int] | None = None,
) -> int:
    """Copy the published manifest into the repository unless the tag is there, then
    check the tag's digest. Two pipelines can race to mirror the same release; with
    immutable release tags the loser's push fails, and passes if the tag now exists."""
    repository = _repository(args)
    try:
        published = hub(
            args.source_repository, f"{args.tag}-{args.variant}", args.platform
        )
        current = describe(repository, args.tag)
        if current is None:
            # --prefer-index=false: push the source manifest as is (same digest), not a
            # new index wrapping it. Lambda takes the single-platform manifest.
            command = [
                "docker",
                "buildx",
                "imagetools",
                "create",
                "--prefer-index=false",
                "--tag",
                f"{repository}:{args.tag}",
                f"docker.io/{args.source_repository}@{published}",
            ]
            code = quiet(command, args.log, None, r"^$", runner)
            current = describe(repository, args.tag)
            if code != 0:
                if current is None:
                    print(
                        f"mirroring release {args.tag} failed and the tag is still missing"
                    )
                    return code
                print(
                    f"push failed, but release tag {args.tag} exists now (mirrored concurrently)"
                )
        else:
            print(f"release tag {args.tag} is already in the Layer 3 repository")
    except RegistryError as error:
        print(f"could not mirror the release image: {error}")
        return EXIT_USAGE
    return compare_release(args, current, published)


def _repository(args: argparse.Namespace) -> str:
    value = os.environ.get(args.repository_env, "")
    if not value:
        raise UsageError(
            f"{args.repository_env} is not set (context apollo-agent-layer3?)"
        )
    split_repository(value)
    return value


# ---------------------------------------------------------------------------------------
# CLI


def positive_int(value: str) -> int:
    number = int(value)
    if number <= 0:
        raise argparse.ArgumentTypeError(f"must be > 0: {value}")
    return number


def non_negative_int(value: str) -> int:
    number = int(value)
    if number < 0:
        raise argparse.ArgumentTypeError(f"must be >= 0: {value}")
    return number


def parse_args(argv: list[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="ci_steps.py",
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p = sub.add_parser(
        "assume-role", help="OIDC token -> role credentials in an env file"
    )
    p.add_argument("--role-arn-env", required=True, help="env var holding the role ARN")
    p.add_argument("--token-env", default="CIRCLE_OIDC_TOKEN_V2")
    p.add_argument("--session-name", required=True)
    p.add_argument("--duration", type=positive_int, default=3600)
    p.add_argument("--env-file", required=True, type=Path, help="usually $BASH_ENV")

    p = sub.add_parser("quiet", help="run a command with its output in a log file")
    p.add_argument("--log", required=True, type=Path)
    p.add_argument("--stdout", type=Path, help="send stdout here instead of the log")
    p.add_argument("--summary", default=DEFAULT_SUMMARY, help="regex of lines to print")
    p.add_argument("cmd", nargs=argparse.REMAINDER, help="-- command ...")

    sub.add_parser("redact", help="stdin -> stdout through the redaction filter")

    p = sub.add_parser("output", help="print one non-identifying terraform output")
    p.add_argument("--outputs", required=True, type=Path)
    p.add_argument("--name", required=True, choices=PRINTABLE_OUTPUTS)

    p = sub.add_parser("check-stack", help="compare outputs with the context")
    p.add_argument("--outputs", required=True, type=Path)
    p.add_argument("--platform", required=True)
    p.add_argument("--agent-id-env", help="env var with the expected agent_id")
    p.add_argument(
        "--image-repository-env", help="env var with the expected repository"
    )

    for name, help_ in (
        ("mirror-release", "mirror the release image (build job)"),
        ("verify-release", "check the mirrored release image (run job)"),
    ):
        p = sub.add_parser(name, help=help_)
        p.add_argument(
            "--repository-env", required=True, help="env var: <registry>/<name>"
        )
        p.add_argument("--tag", required=True, help="release version, e.g. 1.14.8")
        p.add_argument(
            "--variant", required=True, help="Docker Hub tag suffix, e.g. lambda"
        )
        p.add_argument("--platform", default="linux/amd64")
        p.add_argument("--source-repository", default="montecarlodata/agent")
        if name == "mirror-release":
            p.add_argument("--log", required=True, type=Path)

    p = sub.add_parser("validate", help="the validation gate")
    p.add_argument("--outputs", required=True, type=Path)
    p.add_argument("--requested", required=True, help=f"csv of types, or '{ALL_TYPES}'")
    p.add_argument("--report", required=True, type=Path)
    p.add_argument(
        "--mc-check", type=Path, default=Path(__file__).resolve().parent / "mc_check.py"
    )
    p.add_argument("--attempts", type=positive_int, default=3)
    p.add_argument("--retry-wait", type=non_negative_int, default=90)
    p.add_argument("--fail-on-warn", action="store_true")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(sys.argv[1:] if argv is None else argv)
    try:
        if args.command == "assume-role":
            return assume_role(args)
        if args.command == "quiet":
            cmd = args.cmd[1:] if args.cmd[:1] == ["--"] else args.cmd
            if not cmd:
                raise UsageError("quiet needs a command after --")
            return quiet(cmd, args.log, args.stdout, args.summary)
        if args.command == "redact":
            for line in sys.stdin:
                sys.stdout.write(redact(line))
            return EXIT_OK
        if args.command == "output":
            print(output_value(args.outputs, args.name))
            return EXIT_OK
        if args.command == "check-stack":
            expected = {
                "agent_id": (
                    os.environ.get(args.agent_id_env) if args.agent_id_env else None
                ),
                "image_repository": (
                    os.environ.get(args.image_repository_env)
                    if args.image_repository_env
                    else None
                ),
            }
            problems = check_stack(args.outputs, args.platform, expected)
            if problems:
                print(f"stack outputs do not match the context: {', '.join(problems)}")
                return EXIT_FAIL
            print("stack outputs match the context")
            return EXIT_OK
        if args.command == "mirror-release":
            return mirror_release(args)
        if args.command == "verify-release":
            return verify_release(args)
        return validate(args)
    except UsageError as error:
        log(f"error: {error}")
        return EXIT_USAGE


if __name__ == "__main__":
    sys.exit(main())
