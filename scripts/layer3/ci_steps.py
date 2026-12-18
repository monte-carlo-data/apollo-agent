#!/usr/bin/env python3
"""Steps of the Layer 3 CircleCI jobs that must keep account details out of the public log.

Python >= 3.9, stdlib only except `update-image` (boto3) and `verify-release` (boto3 when
installed, else the AWS CLI): the build job runs it with the machine image's Python, the run
job in a venv with boto3. The CircleCI logs of this repo are public, so:

    assume-role   exchange $CIRCLE_OIDC_TOKEN_V2 for role credentials (STS
                  AssumeRoleWithWebIdentity) and append them as exports to an env file
                  ($BASH_ENV). Prints the expiry only, never the role ARN or credentials.
    quiet         run a command (docker) with its output in a log file. On success print
                  only the lines matching --summary (default: the push digest); on
                  failure only its error lines, redacted.
    redact        copy stdin to stdout through the redaction filter.
    write-connection-ids   write the context's connection id map to a file for
                  mc_check.py, printing only the connection types.
    record-image  (build job) write the tag and manifest digest of the image docker just
                  pushed to a small JSON file, which the workspace hands to the run job.
    image-digest  print the digest of such a file, checking the tag it was written for.
    update-image  point the test agent's Lambda function at an image digest
                  (UpdateFunctionCode with <repository>@sha256:...), wait for the update
                  and check the function's CodeSha256 is that digest. Never by tag: tags
                  can be repointed between the push and the update. Prints statuses only.
    mirror-release   copy the published release manifest into the Layer 3 repository
                  (same digest) unless the tag is there, then check its digest.
    verify-release   check the repository's release tag is the published image;
                  --digest-out writes that digest for the reset.
    validate      the validation gate: mc_check.py validate over the requested connection
                  types the agent has a test connection for (every test connection when
                  it has one for none of them), retried after a wait while it reports
                  FAIL (a just-updated agent can fail for a few minutes).

Exit codes: 0 ok, 1 gate failed / mismatch (also: the function is not at the requested
digest after an update), 2 usage (a tag or malformed digest included), AWS, docker or
registry error, 3
(`mirror-release`, `verify-release`) the release is tagged but its image is not on Docker
Hub yet: rerun the job once the release pipeline has finished. `quiet` exits with the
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
EXIT_NOT_PUBLISHED = 3
# mc_check.py validate
MC_FAIL = 1
MC_NOTHING_VALIDATED = 7

ALL_TYPES = "all"
DEFAULT_SUMMARY = r"digest: sha256:"  # docker push's last line
MAX_ERROR_LINES = 10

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


_ERROR_LINE = re.compile(r"^\s*(ERROR|Error|error)[: ]")


def error_lines(lines: Iterable[str]) -> list[str]:
    """The error lines of a docker / AWS CLI log (`ERROR: ...`, `Error response ...`),
    at most MAX_ERROR_LINES, not yet redacted."""
    return [line.rstrip() for line in lines if _ERROR_LINE.match(line)][
        :MAX_ERROR_LINES
    ]


# ---------------------------------------------------------------------------------------
# quiet


def quiet(
    command: Sequence[str],
    log_path: Path,
    summary: str,
    runner: Callable[..., int] | None = None,
) -> int:
    log_path.parent.mkdir(parents=True, exist_ok=True)
    name = " ".join([Path(command[0]).name, *command[1:2]])
    run = runner or _run
    with _private_file(log_path) as handle:
        code = run(command, handle, handle)
    text = log_path.read_text(errors="replace")
    if code == 0:
        lines = [redact(line) for line in text.splitlines() if re.search(summary, line)]
        for line in lines or [f"{name}: done"]:
            print(line)
        return 0
    print(f"{name} failed (exit {code}). Full log not published; reproduce locally.")
    errors = error_lines(text.splitlines())
    if not errors:
        print("No error line in the log.")
    for line in errors:
        print(redact(line))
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
# connection ids (from the context, not printed)


class UsageError(Exception):
    pass


_TYPE = re.compile(r"^[a-z0-9][a-z0-9-]*$")


def parse_connection_ids(raw: str) -> dict[str, str]:
    """A JSON map of REST v2 connection type -> connection id. Errors never quote values."""
    try:
        data = json.loads(raw)
    except ValueError:
        raise UsageError("connection ids are not valid JSON") from None
    if not isinstance(data, dict) or not data:
        raise UsageError("connection ids must be a non-empty JSON object")
    bad = [
        k if isinstance(k, str) and _TYPE.match(k) else "<invalid key>"
        for k, v in data.items()
        if not (isinstance(k, str) and _TYPE.match(k) and isinstance(v, str) and v)
    ]
    if bad:
        raise UsageError(
            f"connection ids: bad entries for {', '.join(sorted(set(bad)))}"
        )
    return data


def write_connection_ids(env_name: str, platform: str, out: Path) -> list[str]:
    """Write {"platform", "connection_ids"} for mc_check.py (owner-only); return the types."""
    raw = os.environ.get(env_name, "")
    if not raw:
        raise UsageError(f"{env_name} is not set (context apollo-agent-layer3?)")
    ids = parse_connection_ids(raw)
    out.parent.mkdir(parents=True, exist_ok=True)
    with _private_file(out) as handle:
        json.dump({"platform": platform, "connection_ids": ids}, handle)
    return sorted(ids)


def load_connection_ids(path: Path) -> dict[str, str]:
    try:
        data = json.loads(path.read_text())
    except (OSError, ValueError) as error:
        raise UsageError(f"cannot read {path}: {type(error).__name__}") from None
    ids = data.get("connection_ids") if isinstance(data, dict) else None
    if not isinstance(ids, dict):
        raise UsageError(f"{path} has no connection_ids map")
    return ids


# ---------------------------------------------------------------------------------------
# Image digests. The function is only ever pointed at <repository>@sha256:<digest>: a tag
# (rc tags are mutable) could be repointed by another branch between the push and the
# update. A digest names one manifest, so what was built or verified is what runs.

_DIGEST = re.compile(r"^sha256:[0-9a-f]{64}$")


def checked_digest(value: Any) -> str:
    # fullmatch: `$` alone would let a trailing newline through.
    if not isinstance(value, str) or not _DIGEST.fullmatch(value):
        raise UsageError(
            "an image digest must be sha256:<64 hex digits>; a tag is not accepted "
            "(tags can be repointed)"
        )
    return value


def function_image_uri(repository: str, digest: str) -> str:
    return f"{repository}@{checked_digest(digest)}"


def write_image_record(path: Path, tag: str, digest: str) -> None:
    """{"tag", "digest"} of an image in the Layer 3 repository. Nothing else: the branch
    image's record goes into the workspace, so no registry name or account id."""
    record = {"tag": tag, "digest": checked_digest(digest)}
    path.parent.mkdir(parents=True, exist_ok=True)
    with _private_file(path) as handle:
        json.dump(record, handle)


def read_image_record(path: Path, expect_tag: str | None) -> str:
    """The digest of a record, refusing one written for another tag."""
    try:
        data = json.loads(path.read_text())
    except (OSError, ValueError) as error:
        raise UsageError(f"cannot read {path}: {type(error).__name__}") from None
    if not isinstance(data, dict):
        raise UsageError(f"{path} is not an image record")
    tag = data.get("tag")
    if expect_tag is not None and tag != expect_tag:
        shown = tag if isinstance(tag, str) and re.fullmatch(r"[\w.-]+", tag) else "?"
        raise UsageError(f"{path} is for tag {shown}, not {expect_tag}")
    try:
        return checked_digest(data.get("digest"))
    except UsageError as error:
        raise UsageError(f"{path}: {error}") from None


# record-image (build job). The digest comes from docker's own record of the push
# (RepoDigests of the local image, the entry for the Layer 3 repository), not from the
# registry by tag: asking "what does the tag point at now" has the very race digests are
# for. The push log's `digest:` line must agree when given.

_PUSH_DIGEST = re.compile(r"digest: (sha256:[0-9a-f]{64})\b")


def _docker_repo_digests(reference: str) -> tuple[int, str]:
    command = ["docker", "image", "inspect", "--format", "{{json .RepoDigests}}"]
    try:
        proc = subprocess.run(command + [reference], capture_output=True, text=True)
    except OSError:
        return 127, ""
    return proc.returncode, proc.stdout


def pushed_digest(
    repository: str, tag: str, inspect: Callable[[str], tuple[int, str]]
) -> str:
    """Digest docker pushed the local image `repository:tag` under. Errors never quote
    docker's output: it names the registry."""
    code, output = inspect(f"{repository}:{tag}")
    if code != 0:
        raise RegistryError(f"docker image inspect failed (exit {code})")
    try:
        entries = json.loads(output)
    except ValueError:
        raise RegistryError("docker image inspect did not print JSON") from None
    if not isinstance(entries, list):
        entries = []
    prefix = repository + "@"
    digests = sorted(
        {
            e[len(prefix) :]
            for e in entries
            if isinstance(e, str) and e.startswith(prefix)
        }
    )
    if len(digests) != 1:
        raise RegistryError(
            f"docker has {len(digests)} pushed digests of the image in the Layer 3 "
            "repository, expected 1"
        )
    if not _DIGEST.fullmatch(digests[0]):
        raise RegistryError("docker reports a malformed digest")
    return digests[0]


def push_log_digest(path: Path) -> str | None:
    try:
        found = _PUSH_DIGEST.findall(path.read_text(errors="replace"))
    except OSError:
        return None
    return found[-1] if found else None


def record_image(
    args: argparse.Namespace,
    inspect: Callable[[str], tuple[int, str]] = _docker_repo_digests,
) -> int:
    repository = _repository(args)
    try:
        digest = pushed_digest(repository, args.tag, inspect)
    except RegistryError as error:
        print(f"could not read the pushed image's digest: {error}")
        return EXIT_USAGE
    if args.push_log is not None:
        logged = push_log_digest(args.push_log)
        if logged != digest:
            said = f"says {logged}" if logged else "has no digest line"
            print(
                f"docker reports {digest} for the pushed image, but the push log {said}"
            )
            return EXIT_FAIL
    write_image_record(args.out, args.tag, digest)
    print(f"image {args.tag} was pushed as {digest} (recorded in {args.out.name})")
    return EXIT_OK


# ---------------------------------------------------------------------------------------
# Lambda image update (the reset and the upgrade): UpdateFunctionCode on the test agent's
# function with <repository>@<digest>, wait for LastUpdateStatus, then check CodeSha256
# (for image functions: the image digest without `sha256:`). Only statuses, digests and
# error codes are printed: Lambda responses hold the function ARN, role, environment and
# image URI. The run role has UpdateFunctionCode and GetFunctionConfiguration only.


def _client_error_code(error: Exception) -> str:
    response = getattr(error, "response", None)
    if isinstance(response, dict):
        return str(response.get("Error", {}).get("Code") or type(error).__name__)
    return type(error).__name__


def wait_function_updated(
    client: Any,
    function: str,
    timeout: int,
    poll: int,
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.monotonic,
) -> tuple[bool, str, dict[str, Any]]:
    """(done, status, last configuration) once LastUpdateStatus leaves InProgress, or
    (False, "timeout ...", ...)."""
    deadline = clock() + timeout
    while True:
        config = client.get_function_configuration(FunctionName=function)
        status = config.get("LastUpdateStatus") or "Successful"
        state = config.get("State") or "Active"
        if status == "Successful" and state != "Pending":
            return state != "Failed", f"{status}, state {state}", config
        if status == "Failed":
            reason = config.get("LastUpdateStatusReasonCode") or "no reason code"
            return False, f"Failed ({reason})", config
        if clock() >= deadline:
            return False, f"timeout after {timeout}s ({status}, state {state})", config
        sleep(poll)


def function_code_digest(config: dict[str, Any]) -> str | None:
    """The image digest an image function runs, from GetFunctionConfiguration."""
    code = config.get("CodeSha256")
    if isinstance(code, str) and re.fullmatch(r"[0-9a-f]{64}", code):
        return f"sha256:{code}"
    return None


def update_function_image(
    args: argparse.Namespace,
    client: Any = None,
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.monotonic,
) -> int:
    function = os.environ.get(args.function_env, "")
    if not function:
        raise UsageError(
            f"{args.function_env} is not set (context apollo-agent-layer3?)"
        )
    digest = checked_digest(args.digest)
    image = function_image_uri(_repository(args), digest)
    what = f"{args.label} ({digest})" if args.label else digest
    if client is None:
        import boto3  # type: ignore[import-not-found]

        client = boto3.client("lambda")
    started = clock()
    try:
        # A previous update still in progress makes UpdateFunctionCode fail with a conflict.
        done, status, _ = wait_function_updated(
            client, function, args.timeout, args.poll, sleep, clock
        )
        if not done and status.startswith("timeout"):
            print(f"the function is still being updated: {status}")
            return EXIT_FAIL
        print(f"updating the test agent's image to {what}")
        client.update_function_code(FunctionName=function, ImageUri=image)
        done, status, config = wait_function_updated(
            client, function, args.timeout, args.poll, sleep, clock
        )
    except (
        Exception
    ) as error:  # botocore ClientError / BotoCoreError; never print the message
        print(f"Lambda call failed: {_client_error_code(error)}")
        return EXIT_USAGE
    elapsed = int(clock() - started)
    if not done:
        print(f"image update to {what} did not succeed: {status}")
        return EXIT_FAIL
    running = function_code_digest(config)
    if running != digest:
        print(
            "the function does not point at the requested image: its code is "
            f"{running or 'unknown'}, requested {digest}"
        )
        return EXIT_FAIL
    print(
        f"image update to {what}: {status} after {elapsed}s; "
        "the function points at that digest"
    )
    return EXIT_OK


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
    connection_ids = load_connection_ids(args.connections)
    requested = parse_csv(args.requested)
    types = types_to_validate(requested, connection_ids)
    uncovered = [t for t in requested if t != ALL_TYPES and t not in connection_ids]
    if uncovered:
        print(
            f"no test connection on this agent (manual checklist): {', '.join(uncovered)}"
        )
    if not connection_ids:
        print("this agent has no test connection; nothing to validate")
        return EXIT_OK
    if types:
        print(f"validating: {', '.join(types)}")
    else:
        # Nothing requested can be validated here: validate every test connection, so
        # the run still checks the image on the agent.
        types = sorted(connection_ids)
        why = (
            "none of the requested connection types has a test connection here"
            if requested
            else "no connection type was requested"
        )
        print(f"{why}; validating every test connection instead: {', '.join(types)}")
    command = [
        sys.executable,
        str(args.mc_check),
        "validate",
        "--connection-ids",
        f"{args.connections}:connection_ids",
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
                f"{args.retry_wait}s (a just-updated agent can fail for a few minutes)"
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
    def __init__(self, message: str, status: int | None = None) -> None:
        super().__init__(message)
        self.status = status  # HTTP status, when the registry answered with an error


class HubTagNotFound(RegistryError):
    """Docker Hub has no manifest for the tag (HTTP 404)."""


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
            f"HTTP {error.code} from {urllib.parse.urlsplit(url).hostname}", error.code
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
    try:
        body, headers = _get(
            HUB_MANIFEST.format(repo=repository, ref=urllib.parse.quote(tag)),
            {"Authorization": f"Bearer {token}", "Accept": MANIFEST_ACCEPT},
            opener,
        )
    except RegistryError as error:
        if error.status == 404:
            raise HubTagNotFound(str(error), 404) from None
        raise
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


def release_not_published(args: argparse.Namespace) -> int:
    """The newest v* tag on main is used as soon as it is pushed; the release pipeline
    publishes its image some minutes later. No fallback to the previous release: the build
    and run jobs each work out the release version and could then disagree."""
    print(
        f"release {args.tag} is tagged but its image ({_source(args)}) is not published "
        "on Docker Hub yet; rerun this job once the release pipeline has finished"
    )
    return EXIT_NOT_PUBLISHED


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
    except HubTagNotFound:
        return release_not_published(args)
    except RegistryError as error:
        print(f"could not check the release image: {error}")
        return EXIT_USAGE
    code = compare_release(args, current, published)
    if code == EXIT_OK and args.digest_out is not None:
        # The reset uses this digest: the one just checked, not a second lookup.
        write_image_record(args.digest_out, args.tag, published)
    return code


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
            code = quiet(command, args.log, r"^$", runner)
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
    except HubTagNotFound:
        return release_not_published(args)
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
    p.add_argument("--summary", default=DEFAULT_SUMMARY, help="regex of lines to print")
    p.add_argument("cmd", nargs=argparse.REMAINDER, help="-- command ...")

    sub.add_parser("redact", help="stdin -> stdout through the redaction filter")

    p = sub.add_parser(
        "write-connection-ids", help="context JSON map -> file for mc_check.py"
    )
    p.add_argument("--env", required=True, help="env var holding the JSON map")
    p.add_argument("--platform", required=True)
    p.add_argument("--out", required=True, type=Path)

    p = sub.add_parser("record-image", help="write the pushed image's tag and digest")
    p.add_argument("--repository-env", required=True, help="env var: <registry>/<name>")
    p.add_argument("--tag", required=True, help="tag the image was pushed under")
    p.add_argument("--push-log", type=Path, help="docker push log that must agree")
    p.add_argument("--out", required=True, type=Path)

    p = sub.add_parser("image-digest", help="print the digest of an image record")
    p.add_argument("--file", required=True, type=Path)
    p.add_argument("--expect-tag", help="fail unless the record is for this tag")

    # No --tag on purpose: the function is only ever pointed at a digest.
    p = sub.add_parser(
        "update-image", help="point the test function at an image digest"
    )
    p.add_argument("--function-env", required=True, help="env var: function name")
    p.add_argument("--repository-env", required=True, help="env var: <registry>/<name>")
    p.add_argument("--digest", required=True, help="sha256:<64 hex digits>")
    p.add_argument("--label", help="what the digest is, for the log (e.g. its tag)")
    p.add_argument("--timeout", type=positive_int, default=600)
    p.add_argument("--poll", type=positive_int, default=5)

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
        else:
            p.add_argument(
                "--digest-out", type=Path, help="write the checked tag and digest here"
            )

    p = sub.add_parser("validate", help="the validation gate")
    p.add_argument(
        "--connections", required=True, type=Path, help="write-connection-ids output"
    )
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
            return quiet(cmd, args.log, args.summary)
        if args.command == "redact":
            for line in sys.stdin:
                sys.stdout.write(redact(line))
            return EXIT_OK
        if args.command == "write-connection-ids":
            types = write_connection_ids(args.env, args.platform, args.out)
            print(f"test connections: {', '.join(types)}")
            return EXIT_OK
        if args.command == "record-image":
            return record_image(args)
        if args.command == "image-digest":
            print(read_image_record(args.file, args.expect_tag))
            return EXIT_OK
        if args.command == "update-image":
            return update_function_image(args)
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
