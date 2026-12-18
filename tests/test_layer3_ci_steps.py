"""Tests for scripts/layer3/ci_steps.py (no network, no AWS)."""

import argparse
import importlib.util
import io
import json
import os
import stat
import subprocess
import sys
import urllib.error
import urllib.parse
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts" / "layer3" / "ci_steps.py"
if not SCRIPT.is_file():
    # The `tests` Docker stages copy tests/ but not scripts/; run-linter runs these.
    pytest.skip("scripts/layer3 is not in this checkout", allow_module_level=True)

spec = importlib.util.spec_from_file_location("layer3_ci_steps", SCRIPT)
steps = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = steps
spec.loader.exec_module(steps)

ACCOUNT = "123456789012"
AGENT = "11111111-2222-3333-4444-555555555555"
ROLE = f"arn:aws:iam::{ACCOUNT}:role/apollo-agent-ci-layer3-run"
REPO = f"{ACCOUNT}.dkr.ecr.us-east-1.amazonaws.com/apollo-agent-ci"


# -- redaction -------------------------------------------------------------------------


@pytest.mark.parametrize(
    "text,expected",
    [
        (f"account {ACCOUNT} here", "account <account-id> here"),
        (
            f"{REPO}:1.2.3",
            "<account-id>.dkr.ecr.us-east-1.amazonaws.com/apollo-agent-ci:1.2.3",
        ),
        (f'role "{ROLE}" denied', 'role "<arn>" denied'),
        (
            f"arn:aws:lambda:us-east-1:{ACCOUNT}:function:mcd-agent-service-ab12, next",
            "<arn>, next",
        ),
        (
            f"secret arn:aws:secretsmanager:us-east-1:{ACCOUNT}:secret:dev/x-AbC123)",
            "secret <arn>)",
        ),
        (f"agent {AGENT} failed", "agent <uuid> failed"),
        (f"agent {AGENT.upper()}", "agent <uuid>"),
        (
            "POST https://api.dev.getmontecarlo.com/graphql?x=1 returned 500",
            "POST <url> returned 500",
        ),
        (
            "key AKIAABCDEFGHIJKLMNOP and ASIAABCDEFGHIJKLMNOP",
            "key <access-key-id> and <access-key-id>",
        ),
        # not an account id: 11 or 13 digits, versions, timestamps with separators
        (
            "12345678901 1234567890123 1.14.8rc4242",
            "12345678901 1234567890123 1.14.8rc4242",
        ),
        (
            "1.14.9rc1: digest: sha256:abc size: 1234",
            "1.14.9rc1: digest: sha256:abc size: 1234",
        ),
    ],
)
def test_redact(text, expected):
    assert steps.redact(text) == expected


def test_redact_arn_inside_url_and_json():
    text = (
        f'{{"Resource":"{ROLE}","Url":"https://sts.amazonaws.com/?RoleArn={ROLE}",'
        f'"RequestId":"{AGENT}"}}'
    )
    out = steps.redact(text)
    assert ACCOUNT not in out and AGENT not in out and "arn:aws" not in out
    assert "https://" not in out


# -- error lines -----------------------------------------------------------------------

PUSH_LOG = f"""\
The push refers to repository [{REPO}]
5f70bf18a086: Preparing
denied {REPO}
ERROR: failed to push {REPO}:1.14.9rc1: unexpected status from PUT request to https://{ACCOUNT}.dkr.ecr.us-east-1.amazonaws.com/v2/apollo-agent-ci/manifests/1.14.9rc1: 403 Forbidden
Error response from daemon: User: arn:aws:sts::{ACCOUNT}:assumed-role/build/x is not authorized, request id {AGENT}
"""


def test_error_lines():
    lines = steps.error_lines(PUSH_LOG.splitlines())
    assert len(lines) == 2
    assert lines[0].startswith("ERROR: failed to push")
    assert lines[1].startswith("Error response from daemon")


def test_error_lines_are_capped():
    lines = steps.error_lines([f"ERROR: e{i}" for i in range(50)])
    assert len(lines) == steps.MAX_ERROR_LINES


def test_error_lines_none():
    assert steps.error_lines(["5f70bf18a086: Pushed", "errors were not found"]) == []


# -- quiet -----------------------------------------------------------------------------


def _fake(code, output=""):
    def run(command, out, err):
        out.write(output)
        return code

    return run


def test_quiet_success_prints_only_the_summary(tmp_path, capsys):
    log = tmp_path / ".l3" / "push.log"
    text = (
        f"The push refers to repository [{REPO}]\n"
        "5f70bf18a086: Pushed\n"
        "1.14.9rc1: digest: sha256:abc size: 1234\n"
    )
    code = steps.quiet(
        ["docker", "push", f"{REPO}:1.14.9rc1"],
        log,
        steps.DEFAULT_SUMMARY,
        _fake(0, text),
    )
    assert code == 0
    assert capsys.readouterr().out == "1.14.9rc1: digest: sha256:abc size: 1234\n"
    assert ACCOUNT in log.read_text()  # the full log stays in the file
    assert stat.S_IMODE(log.stat().st_mode) == 0o600


def test_quiet_success_without_summary_line(tmp_path, capsys):
    code = steps.quiet(
        ["docker", "push", "x"], tmp_path / "push.log", r"^nothing$", _fake(0, REPO)
    )
    assert code == 0
    assert capsys.readouterr().out == "docker push: done\n"


def test_quiet_failure_prints_redacted_error_lines(tmp_path, capsys):
    code = steps.quiet(
        ["docker", "push", "x"],
        tmp_path / "push.log",
        steps.DEFAULT_SUMMARY,
        _fake(1, PUSH_LOG),
    )
    out = capsys.readouterr().out
    assert code == 1
    assert "docker push failed (exit 1)" in out
    assert (
        "ERROR: failed to push <account-id>.dkr.ecr" in out and "403 Forbidden" in out
    )
    assert "not authorized" in out
    for leak in (ACCOUNT, AGENT, "arn:aws", "https://", "Preparing", "denied"):
        assert leak not in out


def test_quiet_failure_without_error_line_prints_nothing_from_the_log(tmp_path, capsys):
    code = steps.quiet(
        ["docker", "push"], tmp_path / "p.log", ".", _fake(3, f"denied {REPO}\n")
    )
    out = capsys.readouterr().out
    assert code == 3
    assert "No error line" in out and "denied" not in out


def test_quiet_runs_a_real_command(tmp_path, capsys):
    code = steps.quiet(
        [
            sys.executable,
            "-c",
            "print('x: digest: sha256:1 size: 2'); print('secret 123456789012')",
        ],
        tmp_path / "l.log",
        steps.DEFAULT_SUMMARY,
    )
    assert code == 0
    assert capsys.readouterr().out == "x: digest: sha256:1 size: 2\n"


def test_quiet_missing_command(tmp_path, capsys):
    code = steps.quiet(
        ["/nonexistent/docker", "push"], tmp_path / "l.log", steps.DEFAULT_SUMMARY
    )
    assert code == 127
    assert "cannot run" in capsys.readouterr().out


def test_quiet_cli(tmp_path):
    proc = subprocess.run(
        [
            sys.executable,
            str(SCRIPT),
            "quiet",
            "--log",
            str(tmp_path / "x.log"),
            "--",
            sys.executable,
            "-c",
            "import sys; print('ERROR: boom 123456789012', file=sys.stderr); sys.exit(4)",
        ],
        capture_output=True,
        text=True,
    )
    assert proc.returncode == 4
    assert "ERROR: boom <account-id>" in proc.stdout
    assert ACCOUNT not in proc.stdout + proc.stderr


def test_redact_cli():
    proc = subprocess.run(
        [sys.executable, str(SCRIPT), "redact"],
        input=f"pushed {REPO}:1\n",
        capture_output=True,
        text=True,
    )
    assert (
        proc.stdout
        == "pushed <account-id>.dkr.ecr.us-east-1.amazonaws.com/apollo-agent-ci:1\n"
    )


# -- assume-role -----------------------------------------------------------------------

STS_OK = b"""<AssumeRoleWithWebIdentityResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/">
  <AssumeRoleWithWebIdentityResult>
    <Credentials>
      <AccessKeyId>ASIAABCDEFGHIJKLMNOP</AccessKeyId>
      <SecretAccessKey>s3cr3t'key</SecretAccessKey>
      <SessionToken>tok/en+=</SessionToken>
      <Expiration>2026-11-28T12:00:00Z</Expiration>
    </Credentials>
    <AssumedRoleUser><Arn>arn:aws:sts::123456789012:assumed-role/run/s</Arn></AssumedRoleUser>
  </AssumeRoleWithWebIdentityResult>
</AssumeRoleWithWebIdentityResponse>"""

STS_DENIED = b"""<ErrorResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/">
  <Error><Type>Sender</Type><Code>AccessDenied</Code>
  <Message>Not authorized to perform sts:AssumeRoleWithWebIdentity on arn:aws:iam::123456789012:role/x</Message></Error>
</ErrorResponse>"""


class FakeResponse(io.BytesIO):
    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


def _opener(payload=STS_OK, error=None, seen=None):
    def open_(request):
        if seen is not None:
            seen.append(request)
        if error is not None:
            raise error
        return FakeResponse(payload)

    return open_


def _assume_args(tmp_path, **overrides):
    values = {
        "role_arn_env": "L3_AWS_RUN_ROLE_ARN",
        "token_env": "CIRCLE_OIDC_TOKEN_V2",
        "session_name": "apollo-agent-l3-4242-layer3-run-aws",
        "duration": 7200,
        "env_file": tmp_path / "bash_env",
    }
    values.update(overrides)
    return argparse.Namespace(**values)


@pytest.fixture
def oidc_env(monkeypatch):
    monkeypatch.setenv("L3_AWS_RUN_ROLE_ARN", ROLE)
    monkeypatch.setenv("CIRCLE_OIDC_TOKEN_V2", "oidc-token")
    monkeypatch.setenv("AWS_REGION", "us-east-1")


def test_assume_role_writes_exports_and_prints_no_secret(tmp_path, oidc_env, capsys):
    seen = []
    code = steps.assume_role(_assume_args(tmp_path), _opener(seen=seen))
    out = capsys.readouterr()
    assert code == 0
    request = seen[0]
    assert request.full_url == "https://sts.us-east-1.amazonaws.com/"
    body = request.data.decode()
    assert "DurationSeconds=7200" in body and "WebIdentityToken=oidc-token" in body
    assert "oidc-token" not in request.full_url
    printed = out.out + out.err
    for leak in (ACCOUNT, "ASIA", "s3cr3t", "tok/en", "oidc-token"):
        assert leak not in printed
    assert "expires 2026-11-28T12:00:00Z" in printed
    env_file = tmp_path / "bash_env"
    assert stat.S_IMODE(env_file.stat().st_mode) == 0o600
    # the exports survive a shell round trip, quotes included
    result = subprocess.run(
        [
            "bash",
            "-c",
            f". {env_file}; printf '%s|%s|%s' "
            '"$AWS_ACCESS_KEY_ID" "$AWS_SECRET_ACCESS_KEY" "$AWS_SESSION_TOKEN"',
        ],
        capture_output=True,
        text=True,
        check=True,
    )
    assert result.stdout == "ASIAABCDEFGHIJKLMNOP|s3cr3t'key|tok/en+="


def test_assume_role_appends_to_an_existing_env_file(tmp_path, oidc_env):
    env_file = tmp_path / "bash_env"
    env_file.write_text("export NEXT_VERSION=1.2.3rc4\n")
    assert steps.assume_role(_assume_args(tmp_path), _opener()) == 0
    assert env_file.read_text().startswith("export NEXT_VERSION=1.2.3rc4\n")


def test_assume_role_denied_reports_only_the_code(tmp_path, oidc_env, capsys):
    error = urllib.error.HTTPError(
        "https://sts.us-east-1.amazonaws.com/",
        403,
        "Forbidden",
        {},
        io.BytesIO(STS_DENIED),
    )
    code = steps.assume_role(_assume_args(tmp_path), _opener(error=error))
    printed = "".join(capsys.readouterr())
    assert code == 2
    assert "HTTP 403 AccessDenied" in printed
    assert ACCOUNT not in printed and "arn:aws" not in printed
    assert not (tmp_path / "bash_env").exists()


def test_assume_role_unreachable(tmp_path, oidc_env, capsys):
    code = steps.assume_role(
        _assume_args(tmp_path), _opener(error=urllib.error.URLError("dns"))
    )
    assert code == 2
    assert "cannot reach STS" in capsys.readouterr().err


@pytest.mark.parametrize(
    "payload", [b"not xml", b"<a/>", STS_OK.replace(b"tok/en+=", b"")]
)
def test_assume_role_bad_response(tmp_path, oidc_env, payload):
    assert steps.assume_role(_assume_args(tmp_path), _opener(payload)) == 2


def test_assume_role_missing_env(tmp_path, monkeypatch, capsys):
    monkeypatch.delenv("L3_AWS_RUN_ROLE_ARN", raising=False)
    monkeypatch.delenv("CIRCLE_OIDC_TOKEN_V2", raising=False)
    monkeypatch.setenv("AWS_REGION", "us-east-1")
    assert steps.assume_role(_assume_args(tmp_path), _opener()) == 2
    assert "L3_AWS_RUN_ROLE_ARN, CIRCLE_OIDC_TOKEN_V2" in capsys.readouterr().err


@pytest.mark.parametrize(
    "raw,expected",
    [
        ("apollo-agent-l3-12-layer3-run-aws", "apollo-agent-l3-12-layer3-run-aws"),
        ("a b/c", "a-b-c"),
        ("x" * 80, "x" * 64),
        ("", "apollo-agent-layer3"),
    ],
)
def test_session_name(raw, expected):
    assert steps.session_name(raw) == expected


# -- connection ids ---------------------------------------------------------------------

CONNECTION_IDS = {"postgres": "c-1", "sql-server": "c-2", "snowflake": "c-3"}


def _connections(tmp_path, ids=None):
    path = tmp_path / "connections.json"
    path.write_text(
        json.dumps(
            {
                "platform": "aws",
                "connection_ids": CONNECTION_IDS if ids is None else ids,
            }
        )
    )
    return path


def test_write_connection_ids(tmp_path, monkeypatch, capsys):
    monkeypatch.setenv(
        "L3_AWS_CONNECTION_IDS", json.dumps({**CONNECTION_IDS, "athena": AGENT})
    )
    out = tmp_path / ".l3" / "connections.json"
    assert steps.write_connection_ids("L3_AWS_CONNECTION_IDS", "aws", out) == [
        "athena",
        "postgres",
        "snowflake",
        "sql-server",
    ]
    assert json.loads(out.read_text()) == {
        "platform": "aws",
        "connection_ids": {**CONNECTION_IDS, "athena": AGENT},
    }
    assert stat.S_IMODE(out.stat().st_mode) == 0o600
    assert steps.load_connection_ids(out)["athena"] == AGENT


@pytest.mark.parametrize(
    "raw",
    [
        "",
        "not json",
        "[]",
        "{}",
        f'{{"postgres": 1}}',
        f'{{"Bad Key": "{AGENT}"}}',
        '{"postgres": ""}',
    ],
)
def test_write_connection_ids_rejects_bad_values_without_quoting_them(
    tmp_path, monkeypatch, raw
):
    monkeypatch.setenv("L3_AWS_CONNECTION_IDS", raw)
    with pytest.raises(steps.UsageError) as error:
        steps.write_connection_ids("L3_AWS_CONNECTION_IDS", "aws", tmp_path / "c.json")
    assert AGENT not in str(error.value) and "Bad Key" not in str(error.value)
    assert not (tmp_path / "c.json").exists()


def test_write_connection_ids_cli_prints_types_only(tmp_path):
    env = {**os.environ, "L3_AWS_CONNECTION_IDS": json.dumps({"postgres": AGENT})}
    proc = subprocess.run(
        [
            sys.executable,
            str(SCRIPT),
            "write-connection-ids",
            "--env",
            "L3_AWS_CONNECTION_IDS",
            "--platform",
            "aws",
            "--out",
            str(tmp_path / "c.json"),
        ],
        capture_output=True,
        text=True,
        env=env,
    )
    assert proc.returncode == 0, proc.stderr
    assert proc.stdout == "test connections: postgres\n"
    assert AGENT not in proc.stdout + proc.stderr


def test_load_connection_ids_errors(tmp_path):
    with pytest.raises(steps.UsageError):
        steps.load_connection_ids(tmp_path / "missing.json")
    with pytest.raises(steps.UsageError):
        steps.load_connection_ids(_connections(tmp_path, ids="x"))


# -- image records (tag + digest, handed from step to step) -----------------------------

BRANCH_TAG = "1.14.9rc42"
BRANCH_DIGEST = "sha256:" + "c" * 64
OTHER_DIGEST = "sha256:" + "d" * 64

MALFORMED_DIGESTS = [
    "",
    BRANCH_TAG,
    "latest",
    "sha256:abc",
    "sha256:" + "C" * 64,
    "sha256:" + "c" * 63,
    "sha256:" + "c" * 65,
    "sha512:" + "c" * 64,
    "c" * 64,
    f"{REPO}:{BRANCH_TAG}",
    f"{BRANCH_TAG}@{BRANCH_DIGEST}",
    BRANCH_DIGEST + "\n",
]


@pytest.mark.parametrize("value", MALFORMED_DIGESTS)
def test_function_image_uri_rejects_anything_but_a_digest(value):
    with pytest.raises(steps.UsageError, match="sha256:<64 hex"):
        steps.function_image_uri(REPO, value)


def test_function_image_uri_is_the_repository_at_the_digest():
    assert steps.function_image_uri(REPO, BRANCH_DIGEST) == f"{REPO}@{BRANCH_DIGEST}"


def test_image_record_round_trip(tmp_path):
    path = tmp_path / "l3" / "branch-image.json"
    steps.write_image_record(path, BRANCH_TAG, BRANCH_DIGEST)
    # Tag and digest only: the file goes into the workspace, so no registry or account.
    assert json.loads(path.read_text()) == {"tag": BRANCH_TAG, "digest": BRANCH_DIGEST}
    assert steps.read_image_record(path, BRANCH_TAG) == BRANCH_DIGEST
    assert steps.read_image_record(path, None) == BRANCH_DIGEST


def test_image_record_of_another_tag_is_refused(tmp_path):
    path = tmp_path / "branch-image.json"
    steps.write_image_record(path, "1.14.9rc41", BRANCH_DIGEST)
    with pytest.raises(steps.UsageError, match="is for tag 1.14.9rc41, not 1.14.9rc42"):
        steps.read_image_record(path, BRANCH_TAG)


@pytest.mark.parametrize(
    "content",
    [
        None,
        "not json",
        "[]",
        json.dumps({"tag": BRANCH_TAG}),
        json.dumps({"tag": BRANCH_TAG, "digest": BRANCH_TAG}),
        json.dumps({"tag": BRANCH_TAG, "digest": "sha256:abc"}),
        json.dumps({"tag": BRANCH_TAG, "digest": 7}),
    ],
)
def test_image_record_unreadable_or_malformed(tmp_path, content):
    path = tmp_path / "branch-image.json"
    if content is not None:
        path.write_text(content)
    with pytest.raises(steps.UsageError):
        steps.read_image_record(path, BRANCH_TAG)


def test_write_image_record_refuses_a_malformed_digest(tmp_path):
    with pytest.raises(steps.UsageError):
        steps.write_image_record(tmp_path / "x.json", BRANCH_TAG, BRANCH_TAG)
    assert not (tmp_path / "x.json").exists()


def test_image_digest_cli_prints_the_digest_only(tmp_path, capsys):
    path = tmp_path / "branch-image.json"
    steps.write_image_record(path, BRANCH_TAG, BRANCH_DIGEST)
    argv = ["image-digest", "--file", str(path), "--expect-tag", BRANCH_TAG]
    assert steps.main(argv) == 0
    assert capsys.readouterr().out == BRANCH_DIGEST + "\n"


def test_image_digest_cli_prints_nothing_on_stdout_when_it_fails(tmp_path, capsys):
    # The job uses $(... image-digest ...): a failure must leave nothing to pass on.
    path = tmp_path / "branch-image.json"
    steps.write_image_record(path, "1.14.9rc41", BRANCH_DIGEST)
    argv = ["image-digest", "--file", str(path), "--expect-tag", BRANCH_TAG]
    assert steps.main(argv) == 2
    out = capsys.readouterr()
    assert out.out == "" and "not 1.14.9rc42" in out.err
    assert steps.main(["image-digest", "--file", str(tmp_path / "none.json")]) == 2
    assert capsys.readouterr().out == ""


# -- record-image (build job): the digest of the image docker just pushed ---------------


def _inspect(entries=None, code=0, raw=None):
    seen = []

    def run(reference):
        seen.append(reference)
        return code, raw if raw is not None else json.dumps(entries)

    run.seen = seen
    return run


def _record_args(tmp_path, **overrides):
    values = {
        "repository_env": "L3_IMAGE_REPOSITORY",
        "tag": BRANCH_TAG,
        "push_log": None,
        "out": tmp_path / "l3" / "branch-image.json",
    }
    values.update(overrides)
    return argparse.Namespace(**values)


def _no_registry_in(capsys):
    out = capsys.readouterr()
    printed = out.out + out.err
    for leak in (ACCOUNT, "amazonaws", "dkr.ecr"):
        assert leak not in printed
    return printed


def test_record_image_writes_the_digest_docker_pushed(tmp_path, repo_env, capsys):
    inspect = _inspect([f"{REPO}@{BRANCH_DIGEST}"])
    args = _record_args(tmp_path)
    assert steps.record_image(args, inspect) == 0
    assert inspect.seen == [f"{REPO}:{BRANCH_TAG}"]
    assert json.loads(args.out.read_text()) == {
        "tag": BRANCH_TAG,
        "digest": BRANCH_DIGEST,
    }
    printed = _no_registry_in(capsys)
    assert f"image {BRANCH_TAG} was pushed as {BRANCH_DIGEST}" in printed


def test_record_image_ignores_digests_of_other_repositories(tmp_path, repo_env):
    inspect = _inspect(
        [
            f"{REPO}-other@{OTHER_DIGEST}",
            f"docker.io/library/apollo-l3@{OTHER_DIGEST}",
            f"{REPO}@{BRANCH_DIGEST}",
        ]
    )
    args = _record_args(tmp_path)
    assert steps.record_image(args, inspect) == 0
    assert steps.read_image_record(args.out, BRANCH_TAG) == BRANCH_DIGEST


@pytest.mark.parametrize(
    "inspect",
    [
        _inspect([]),  # not pushed
        _inspect([f"{REPO}-other@{BRANCH_DIGEST}"]),
        _inspect([f"{REPO}@{BRANCH_DIGEST}", f"{REPO}@{OTHER_DIGEST}"]),  # ambiguous
        _inspect([f"{REPO}@sha256:abc"]),
        _inspect(raw="null"),
        _inspect(raw=f"Error: No such image: {REPO}:x"),
        _inspect(code=1, raw=f"Error: No such image: {REPO}:x"),
    ],
)
def test_record_image_without_exactly_one_pushed_digest(
    tmp_path, repo_env, capsys, inspect
):
    args = _record_args(tmp_path)
    assert steps.record_image(args, inspect) == 2
    assert not args.out.exists()
    assert "could not read the pushed image's digest" in _no_registry_in(capsys)


def test_record_image_agrees_with_the_push_log(tmp_path, repo_env, capsys):
    log = tmp_path / "push.log"
    log.write_text(
        f"The push refers to repository [{REPO}]\n"
        f"{BRANCH_TAG}: digest: {BRANCH_DIGEST} size: 4321\n"
    )
    args = _record_args(tmp_path, push_log=log)
    assert steps.record_image(args, _inspect([f"{REPO}@{BRANCH_DIGEST}"])) == 0
    assert args.out.exists()


@pytest.mark.parametrize(
    "log_text,message",
    [
        (f"x: digest: {OTHER_DIGEST} size: 1\n", "the push log says " + OTHER_DIGEST),
        ("pushed\n", "the push log has no digest line"),
        (None, "the push log has no digest line"),
    ],
)
def test_record_image_disagreeing_with_the_push_log_fails(
    tmp_path, repo_env, capsys, log_text, message
):
    log = tmp_path / "push.log"
    if log_text is not None:
        log.write_text(log_text)
    args = _record_args(tmp_path, push_log=log)
    assert steps.record_image(args, _inspect([f"{REPO}@{BRANCH_DIGEST}"])) == 1
    assert not args.out.exists()
    assert message in _no_registry_in(capsys)


def test_record_image_cli_asks_docker(tmp_path, repo_env, monkeypatch, capsys):
    calls = []

    def fake_run(command, **kwargs):
        calls.append(command)
        return subprocess.CompletedProcess(
            command, 0, json.dumps([f"{REPO}@{BRANCH_DIGEST}"]) + "\n", ""
        )

    monkeypatch.setattr(steps.subprocess, "run", fake_run)
    out = tmp_path / "branch-image.json"
    argv = ["record-image", "--repository-env", "L3_IMAGE_REPOSITORY"]
    argv += ["--tag", BRANCH_TAG, "--out", str(out)]
    assert steps.main(argv) == 0
    assert calls == [
        ["docker", "image", "inspect", "--format", "{{json .RepoDigests}}"]
        + [f"{REPO}:{BRANCH_TAG}"]
    ]
    assert steps.read_image_record(out, BRANCH_TAG) == BRANCH_DIGEST
    _no_registry_in(capsys)


# -- Lambda image update -----------------------------------------------------------------

FUNCTION = "mcd-agent-service-ab12"
RELEASE_SHA = "e" * 64  # what the function runs before an update


class ClientError(Exception):
    def __init__(self, code, message):
        super().__init__(message)
        self.response = {"Error": {"Code": code, "Message": message}}


class FakeLambda:
    """Only the two calls the run role allows. For image functions CodeSha256 is the
    image digest without `sha256:`; `code_after` overrides what an update leaves."""

    def __init__(self, configs, update_error=None, code_after=...):
        self.configs = list(configs)
        self.update_error = update_error
        self.updates = []
        self.code_sha = RELEASE_SHA
        self.code_after = code_after

    def get_function_configuration(self, FunctionName):
        assert FunctionName == FUNCTION
        config = self.configs[0] if len(self.configs) == 1 else self.configs.pop(0)
        response = {
            "FunctionArn": f"arn:aws:lambda:us-east-1:{ACCOUNT}:function:{FUNCTION}",
            "Environment": {"Variables": {"SECRET": "do-not-print"}},
            "CodeSha256": self.code_sha,
            **config,
        }
        return {k: v for k, v in response.items() if v is not None}

    def update_function_code(self, FunctionName, ImageUri):
        if self.update_error:
            raise self.update_error
        self.updates.append((FunctionName, ImageUri))
        if self.code_after is ...:
            self.code_sha = ImageUri.rsplit("@sha256:", 1)[1]
        else:
            self.code_sha = self.code_after
        return {"FunctionArn": f"arn:aws:lambda:us-east-1:{ACCOUNT}:function:x"}


class Clock:
    def __init__(self):
        self.now = 0.0

    def __call__(self):
        return self.now

    def sleep(self, seconds):
        self.now += seconds


OK = {"State": "Active", "LastUpdateStatus": "Successful"}
IN_PROGRESS = {"State": "Active", "LastUpdateStatus": "InProgress"}


def _update_args(**overrides):
    values = {
        "function_env": "L3_AWS_FUNCTION_NAME",
        "repository_env": "L3_IMAGE_REPOSITORY",
        "digest": BRANCH_DIGEST,
        "label": BRANCH_TAG,
        "timeout": 60,
        "poll": 5,
    }
    values.update(overrides)
    return argparse.Namespace(**values)


@pytest.fixture
def lambda_env(monkeypatch):
    monkeypatch.setenv("L3_AWS_FUNCTION_NAME", FUNCTION)
    monkeypatch.setenv("L3_IMAGE_REPOSITORY", REPO)


def _printed(capsys):
    out = capsys.readouterr()
    printed = out.out + out.err
    for leak in (ACCOUNT, "arn:aws", "do-not-print", "amazonaws"):
        assert leak not in printed
    return printed


def test_update_image_by_digest_waits_for_success(lambda_env, capsys):
    client = FakeLambda([OK, IN_PROGRESS, IN_PROGRESS, OK])
    clock = Clock()
    assert steps.update_function_image(_update_args(), client, clock.sleep, clock) == 0
    # By digest, never by tag: rc tags can be repointed between push and update.
    assert client.updates == [(FUNCTION, f"{REPO}@{BRANCH_DIGEST}")]
    printed = _printed(capsys)
    assert (
        f"image update to 1.14.9rc42 ({BRANCH_DIGEST}): Successful, state Active "
        "after 10s; the function points at that digest" in printed
    )


def test_update_image_without_a_label(lambda_env, capsys):
    client = FakeLambda([OK])
    clock = Clock()
    args = _update_args(label=None)
    assert steps.update_function_image(args, client, clock.sleep, clock) == 0
    assert f"image update to {BRANCH_DIGEST}: Successful" in _printed(capsys)


@pytest.mark.parametrize("value", MALFORMED_DIGESTS)
def test_update_image_rejects_a_tag_or_malformed_digest(lambda_env, capsys, value):
    client = FakeLambda([OK])
    with pytest.raises(steps.UsageError, match="sha256:<64 hex"):
        steps.update_function_image(_update_args(digest=value), client)
    assert client.updates == []


def test_update_image_cli_has_no_tag_option(lambda_env, capsys):
    argv = ["update-image", "--function-env", "L3_AWS_FUNCTION_NAME"]
    argv += ["--repository-env", "L3_IMAGE_REPOSITORY"]
    with pytest.raises(SystemExit) as exc:
        steps.main(argv + ["--tag", BRANCH_TAG])
    assert exc.value.code == 2
    with pytest.raises(SystemExit) as exc:
        steps.main(argv)  # --digest is required
    assert exc.value.code == 2
    with pytest.raises(SystemExit) as exc:
        steps.main(argv + ["--digest", BRANCH_DIGEST, "--tag", BRANCH_TAG])
    assert exc.value.code == 2
    capsys.readouterr()


@pytest.mark.parametrize("value", [BRANCH_TAG, "", f"{REPO}:{BRANCH_TAG}"])
def test_update_image_cli_rejects_a_tag_as_the_digest(lambda_env, capsys, value):
    # Before any AWS call: no boto3 client is created for a bad digest.
    argv = ["update-image", "--function-env", "L3_AWS_FUNCTION_NAME"]
    argv += ["--repository-env", "L3_IMAGE_REPOSITORY", "--digest", value]
    assert steps.main(argv) == 2
    assert "a tag is not accepted" in _printed(capsys)


@pytest.mark.parametrize(
    "code_after,shown",
    [
        (RELEASE_SHA, "sha256:" + RELEASE_SHA),  # the update did not change the code
        ("d" * 64, OTHER_DIGEST),  # another image
        (None, "unknown"),  # no CodeSha256 in the response
        (f"arn:aws:lambda:us-east-1:{ACCOUNT}:x", "unknown"),  # never echo junk
    ],
)
def test_update_image_fails_when_the_function_is_not_at_the_digest(
    lambda_env, capsys, code_after, shown
):
    client = FakeLambda([OK], code_after=code_after)
    clock = Clock()
    assert steps.update_function_image(_update_args(), client, clock.sleep, clock) == 1
    printed = _printed(capsys)
    assert (
        f"the function does not point at the requested image: its code is {shown}, "
        f"requested {BRANCH_DIGEST}" in printed
    )
    assert "Successful, state Active after" not in printed


def test_update_image_waits_for_a_previous_update_first(lambda_env, capsys):
    client = FakeLambda([IN_PROGRESS, OK, IN_PROGRESS, OK])
    clock = Clock()
    assert steps.update_function_image(_update_args(), client, clock.sleep, clock) == 0
    assert len(client.updates) == 1


def test_update_image_failed(lambda_env, capsys):
    failed = {
        "State": "Active",
        "LastUpdateStatus": "Failed",
        "LastUpdateStatusReason": f"image arn:aws:ecr:us-east-1:{ACCOUNT}:repository/x",
        "LastUpdateStatusReasonCode": "ImageAccessDenied",
    }
    client = FakeLambda([OK, failed])
    clock = Clock()
    assert steps.update_function_image(_update_args(), client, clock.sleep, clock) == 1
    assert "did not succeed: Failed (ImageAccessDenied)" in _printed(capsys)


def test_update_image_timeout(lambda_env, capsys):
    client = FakeLambda([OK, IN_PROGRESS])
    clock = Clock()
    assert (
        steps.update_function_image(
            _update_args(timeout=30), client, clock.sleep, clock
        )
        == 1
    )
    assert "timeout after 30s" in _printed(capsys)


def test_update_image_previous_update_never_ends(lambda_env, capsys):
    client = FakeLambda([IN_PROGRESS])
    clock = Clock()
    assert (
        steps.update_function_image(
            _update_args(timeout=30), client, clock.sleep, clock
        )
        == 1
    )
    assert client.updates == []
    assert "still being updated" in _printed(capsys)


def test_update_image_failed_state_after_success(lambda_env, capsys):
    client = FakeLambda([OK, {"State": "Failed", "LastUpdateStatus": "Successful"}])
    clock = Clock()
    assert steps.update_function_image(_update_args(), client, clock.sleep, clock) == 1


def test_update_image_access_denied_prints_the_code_only(lambda_env, capsys):
    error = ClientError(
        "AccessDeniedException",
        f"User arn:aws:sts::{ACCOUNT}:assumed-role/run is not authorized on {FUNCTION}",
    )
    client = FakeLambda([OK], update_error=error)
    clock = Clock()
    assert steps.update_function_image(_update_args(), client, clock.sleep, clock) == 2
    printed = _printed(capsys)
    assert "Lambda call failed: AccessDeniedException" in printed


def test_update_image_needs_the_function(monkeypatch):
    monkeypatch.delenv("L3_AWS_FUNCTION_NAME", raising=False)
    monkeypatch.setenv("L3_IMAGE_REPOSITORY", REPO)
    with pytest.raises(steps.UsageError):
        steps.update_function_image(_update_args(), FakeLambda([OK]))


# -- validate gate ---------------------------------------------------------------------


def _validate_args(tmp_path, requested, **overrides):
    values = {
        "connections": _connections(tmp_path),
        "requested": requested,
        "report": tmp_path / "report.json",
        "mc_check": ROOT / "scripts" / "layer3" / "mc_check.py",
        "attempts": 3,
        "retry_wait": 90,
        "fail_on_warn": False,
    }
    values.update(overrides)
    return argparse.Namespace(**values)


class Runner:
    def __init__(self, codes, outcomes=("PASS",), report=None):
        self.codes, self.outcomes, self.report = list(codes), outcomes, report
        self.commands = []

    def __call__(self, command):
        self.commands.append(command)
        if self.report is not None:
            self.report.write_text(
                json.dumps({"results": [{"outcome": o} for o in self.outcomes]})
            )
        return self.codes.pop(0)


def test_types_to_validate():
    covered = ["postgres", "sql-server", "snowflake"]
    assert steps.types_to_validate(["sql-server", "athena"], covered) == ["sql-server"]
    assert steps.types_to_validate(["all"], covered) == [
        "postgres",
        "snowflake",
        "sql-server",
    ]
    assert steps.types_to_validate(["athena"], covered) == []


def test_validate_runs_mc_check_on_the_intersection(tmp_path, capsys):
    runner, sleeps = Runner([0]), []
    args = _validate_args(tmp_path, "sql-server,athena,postgres")
    assert steps.validate(args, runner, sleeps.append) == 0
    command = runner.commands[0]
    assert command[2:] == [
        "validate",
        "--connection-ids",
        f"{args.connections}:connection_ids",
        "--types",
        "sql-server,postgres",
        "--report",
        str(args.report),
    ]
    out = capsys.readouterr().out
    assert "manual checklist): athena" in out and "gate: PASS" in out
    assert sleeps == []


def _types(command):
    return command[command.index("--types") + 1]


ALL_MAPPED = "postgres,snowflake,sql-server"
FALLBACK = (
    f"validating every test connection instead: {', '.join(ALL_MAPPED.split(','))}"
)


def test_validate_nothing_covered_validates_every_test_connection(tmp_path, capsys):
    runner = Runner([0])
    args = _validate_args(tmp_path, "athena,glue")
    assert steps.validate(args, runner, lambda s: None) == 0
    # Same command as a normal run, with every mapped type.
    assert runner.commands[0][2:] == [
        "validate",
        "--connection-ids",
        f"{args.connections}:connection_ids",
        "--types",
        ALL_MAPPED,
        "--report",
        str(args.report),
    ]
    assert capsys.readouterr().out.splitlines() == [
        "no test connection on this agent (manual checklist): athena, glue",
        f"none of the requested connection types has a test connection here; {FALLBACK}",
        "gate: PASS",
    ]


def test_validate_partly_covered_does_not_fall_back(tmp_path, capsys):
    runner = Runner([0])
    args = _validate_args(tmp_path, "athena,snowflake")
    assert steps.validate(args, runner, lambda s: None) == 0
    assert _types(runner.commands[0]) == "snowflake"
    assert capsys.readouterr().out.splitlines() == [
        "no test connection on this agent (manual checklist): athena",
        "validating: snowflake",
        "gate: PASS",
    ]


@pytest.mark.parametrize("requested", ["", " , "])
def test_validate_empty_request_validates_every_test_connection(
    tmp_path, capsys, requested
):
    runner = Runner([0])
    args = _validate_args(tmp_path, requested)
    assert steps.validate(args, runner, lambda s: None) == 0
    assert _types(runner.commands[0]) == ALL_MAPPED
    assert capsys.readouterr().out.splitlines() == [
        f"no connection type was requested; {FALLBACK}",
        "gate: PASS",
    ]


@pytest.mark.parametrize("requested", ["athena,glue", "all", ""])
def test_validate_empty_connection_map_passes_without_mc_check(
    tmp_path, capsys, requested
):
    runner = Runner([])
    args = _validate_args(tmp_path, requested)
    _connections(tmp_path, ids={})  # rewrites args.connections
    assert steps.validate(args, runner, lambda s: None) == 0
    assert runner.commands == []
    out = capsys.readouterr().out
    assert "this agent has no test connection; nothing to validate" in out
    assert "instead" not in out and "gate:" not in out


def test_validate_fallback_fail_is_retried_then_fails(tmp_path, capsys):
    runner, sleeps = Runner([1, 1, 1]), []
    args = _validate_args(tmp_path, "athena")
    assert steps.validate(args, runner, sleeps.append) == 1
    assert [_types(c) for c in runner.commands] == [ALL_MAPPED] * 3
    assert sleeps == [90, 90]
    out = capsys.readouterr().out
    assert out.count(FALLBACK) == 1 and "gate: FAIL (a connection failed" in out


def test_validate_fallback_nothing_validated_fails(tmp_path, capsys):
    # mc_check.py exits 7 when every fallback connection ends BACKEND or SKIP.
    runner = Runner([7, 7], ())
    args = _validate_args(tmp_path, "athena", attempts=2, retry_wait=5)
    assert steps.validate(args, runner, lambda s: None) == 1
    assert "no connection could be validated" in capsys.readouterr().out


@pytest.mark.parametrize(
    "outcomes, fail_on_warn, code",
    [
        (("PASS", "EXPECTED", "WARN"), False, 0),
        (("PASS", "EXPECTED", "PASS"), True, 0),
        (("PASS", "EXPECTED", "WARN"), True, 1),
    ],
)
def test_validate_fallback_warn_and_expected_gate_as_usual(
    tmp_path, outcomes, fail_on_warn, code
):
    runner = Runner([0], outcomes, tmp_path / "report.json")
    args = _validate_args(tmp_path, "athena", fail_on_warn=fail_on_warn)
    assert steps.validate(args, runner, lambda s: None) == code


def test_validate_retries_a_fail_then_passes(tmp_path, capsys):
    runner, sleeps = Runner([1, 0]), []
    assert steps.validate(_validate_args(tmp_path, "all"), runner, sleeps.append) == 0
    assert len(runner.commands) == 2 and sleeps == [90]
    assert "attempt 1/3: FAIL" in capsys.readouterr().out


def test_validate_fails_after_the_last_attempt(tmp_path, capsys):
    runner, sleeps = Runner([1, 1, 1]), []
    assert steps.validate(_validate_args(tmp_path, "all"), runner, sleeps.append) == 1
    assert len(runner.commands) == 3 and sleeps == [90, 90]
    assert "gate: FAIL (a connection failed" in capsys.readouterr().out


def test_validate_nothing_validated_is_retried_then_fails(tmp_path, capsys):
    runner = Runner([7, 7], ())
    args = _validate_args(tmp_path, "postgres", attempts=2, retry_wait=5)
    assert steps.validate(args, runner, lambda s: None) == 1
    assert "no connection could be validated" in capsys.readouterr().out


def test_validate_usage_error_is_not_retried(tmp_path):
    runner = Runner([2])
    assert (
        steps.validate(_validate_args(tmp_path, "postgres"), runner, lambda s: None)
        == 2
    )
    assert len(runner.commands) == 1


def test_validate_warn_passes_by_default(tmp_path):
    report = tmp_path / "report.json"
    runner = Runner([0], ("PASS", "WARN"), report)
    assert steps.validate(_validate_args(tmp_path, "all"), runner, lambda s: None) == 0


def test_validate_warn_fails_with_fail_on_warn(tmp_path, capsys):
    report = tmp_path / "report.json"
    runner = Runner([0], ("PASS", "WARN"), report)
    args = _validate_args(tmp_path, "all", fail_on_warn=True)
    assert steps.validate(args, runner, lambda s: None) == 1
    assert "--fail-on-warn" in capsys.readouterr().out


def test_validate_expected_warnings_pass_with_fail_on_warn(tmp_path, capsys):
    # EXPECTED: the connection's only warnings are on mc_check.py's expected list.
    report = tmp_path / "report.json"
    runner = Runner([0], ("PASS", "EXPECTED"), report)
    args = _validate_args(tmp_path, "all", fail_on_warn=True)
    assert steps.validate(args, runner, lambda s: None) == 0
    assert "gate: PASS" in capsys.readouterr().out


def test_validate_without_connection_ids(tmp_path):
    args = _validate_args(tmp_path, "all")
    _connections(tmp_path, ids="x")  # rewrites args.connections
    with pytest.raises(steps.UsageError):
        steps.validate(args, Runner([]), lambda s: None)


def test_validate_cli_with_a_stub_mc_check(tmp_path):
    stub = tmp_path / "mc_check.py"
    stub.write_text("import sys; print('sql-server: PASS'); sys.exit(0)\n")
    proc = subprocess.run(
        [
            sys.executable,
            str(SCRIPT),
            "validate",
            "--connections",
            str(_connections(tmp_path)),
            "--requested",
            "sql-server",
            "--report",
            str(tmp_path / "r.json"),
            "--mc-check",
            str(stub),
        ],
        capture_output=True,
        text=True,
    )
    assert proc.returncode == 0, proc.stderr
    assert "sql-server: PASS" in proc.stdout and "gate: PASS" in proc.stdout


# -- release mirror and check ----------------------------------------------------------

PUBLISHED = "sha256:" + "a" * 64
SWAPPED = "sha256:" + "b" * 64


def _index(platforms):
    return {
        "mediaType": "application/vnd.oci.image.index.v1+json",
        "manifests": [
            {"digest": digest, "platform": {"os": os_, "architecture": arch}}
            for digest, os_, arch in platforms
        ],
    }


def _hub_opener(manifest_body, content_type="application/vnd.oci.image.index.v1+json"):
    seen = []

    class Response(FakeResponse):
        def __init__(self, body, headers):
            super().__init__(body)
            self.headers = headers

    def open_(request):
        seen.append(request)
        if urllib.parse.urlsplit(request.full_url).hostname == "auth.docker.io":
            return Response(b'{"token": "t"}', {})
        return Response(manifest_body, {"Content-Type": content_type})

    open_.seen = seen
    return open_


def test_hub_platform_digest_picks_amd64_from_the_index():
    body = json.dumps(
        _index(
            [
                (PUBLISHED, "linux", "amd64"),
                ("sha256:" + "c" * 64, "unknown", "unknown"),  # attestation manifest
            ]
        )
    ).encode()
    opener = _hub_opener(body)
    assert (
        steps.hub_platform_digest(
            "montecarlodata/agent", "1.14.8-lambda", opener=opener
        )
        == PUBLISHED
    )
    manifest_request = opener.seen[1]
    assert manifest_request.full_url == (
        "https://registry-1.docker.io/v2/montecarlodata/agent/manifests/1.14.8-lambda"
    )
    assert manifest_request.get_header("Authorization") == "Bearer t"


def test_hub_platform_digest_of_a_single_manifest_is_the_body_hash():
    body = b'{"mediaType": "application/vnd.oci.image.manifest.v1+json", "layers": []}'
    digest = steps.hub_platform_digest(
        "r", "t", opener=_hub_opener(body, "application/vnd.oci.image.manifest.v1+json")
    )
    import hashlib

    assert digest == "sha256:" + hashlib.sha256(body).hexdigest()


@pytest.mark.parametrize(
    "platforms",
    [
        [],
        [(PUBLISHED, "linux", "arm64")],
        [(PUBLISHED, "linux", "amd64"), (SWAPPED, "linux", "amd64")],
    ],
)
def test_hub_platform_digest_needs_exactly_one_match(platforms):
    with pytest.raises(steps.RegistryError):
        steps.hub_platform_digest(
            "r", "t", opener=_hub_opener(json.dumps(_index(platforms)).encode())
        )


def test_hub_platform_digest_http_error_names_no_url():
    def open_(request):
        raise urllib.error.HTTPError(
            request.full_url, 429, "Too Many", {}, io.BytesIO(b"")
        )

    with pytest.raises(steps.RegistryError, match="HTTP 429 from auth.docker.io"):
        steps.hub_platform_digest("r", "t", opener=open_)


def _hub_error_opener(code, host="registry-1.docker.io"):
    """Docker Hub answering `code` from `host`; the other host works."""

    def open_(request):
        if urllib.parse.urlsplit(request.full_url).hostname == host:
            raise urllib.error.HTTPError(
                request.full_url, code, "error", {}, io.BytesIO(b"")
            )
        response = FakeResponse(b'{"token": "t"}')
        response.headers = {}
        return response

    return open_


def test_hub_platform_digest_manifest_404_is_tag_not_found():
    with pytest.raises(steps.HubTagNotFound):
        steps.hub_platform_digest("r", "t", opener=_hub_error_opener(404))


@pytest.mark.parametrize(
    "code,host",
    [
        (401, "registry-1.docker.io"),
        (429, "registry-1.docker.io"),
        (500, "registry-1.docker.io"),
        (404, "auth.docker.io"),  # not about the tag
    ],
)
def test_hub_platform_digest_other_errors_are_not_tag_not_found(code, host):
    with pytest.raises(steps.RegistryError, match=f"HTTP {code} from {host}") as info:
        steps.hub_platform_digest("r", "t", opener=_hub_error_opener(code, host))
    assert not isinstance(info.value, steps.HubTagNotFound)


def _release_args(tmp_path, **overrides):
    values = {
        "repository_env": "L3_IMAGE_REPOSITORY",
        "tag": "1.14.8",
        "variant": "lambda",
        "platform": "linux/amd64",
        "source_repository": "montecarlodata/agent",
        "log": tmp_path / "mirror.log",
        "digest_out": None,
    }
    values.update(overrides)
    return argparse.Namespace(**values)


@pytest.fixture
def repo_env(monkeypatch):
    monkeypatch.setenv("L3_IMAGE_REPOSITORY", REPO)


class Registry:
    """ECR tag state: describe() answers from `states`, one per call (last one repeats)."""

    def __init__(self, *states):
        self.states = list(states)
        self.calls = 0

    def __call__(self, repository, tag):
        assert repository == REPO and tag == "1.14.8"
        state = self.states[min(self.calls, len(self.states) - 1)]
        self.calls += 1
        return state


def _hub(repository, tag, platform):
    assert (repository, tag, platform) == (
        "montecarlodata/agent",
        "1.14.8-lambda",
        "linux/amd64",
    )
    return PUBLISHED


def _copy(code, stderr=""):
    commands = []

    def run(command, out, err):
        commands.append(command)
        err.write(stderr)
        return code

    run.commands = commands
    return run


def test_mirror_copies_the_published_manifest_when_missing(tmp_path, repo_env, capsys):
    copy = _copy(0)
    code = steps.mirror_release(
        _release_args(tmp_path), _hub, Registry(None, PUBLISHED), copy
    )
    out = capsys.readouterr().out
    assert code == 0
    assert copy.commands == [
        [
            "docker",
            "buildx",
            "imagetools",
            "create",
            "--prefer-index=false",
            "--tag",
            f"{REPO}:1.14.8",
            f"docker.io/montecarlodata/agent@{PUBLISHED}",
        ]
    ]
    assert "is montecarlodata/agent:1.14.8-lambda linux/amd64" in out
    assert ACCOUNT not in out


def test_mirror_skips_an_existing_tag(tmp_path, repo_env, capsys):
    copy = _copy(0)
    assert (
        steps.mirror_release(_release_args(tmp_path), _hub, Registry(PUBLISHED), copy)
        == 0
    )
    assert copy.commands == []
    assert "already in the Layer 3 repository" in capsys.readouterr().out


def test_mirror_race_lost_push_passes_when_the_tag_exists_now(
    tmp_path, repo_env, capsys
):
    stderr = (
        f"ERROR: failed to push {REPO}:1.14.8: ImageTagAlreadyExistsException: tag invalid: "
        f"The image tag '1.14.8' already exists in the 'apollo-agent-ci' repository and cannot be "
        f"overwritten because the repository is immutable. registry {ACCOUNT}\n"
    )
    registry = Registry(None, PUBLISHED)
    code = steps.mirror_release(
        _release_args(tmp_path), _hub, registry, _copy(1, stderr)
    )
    out = capsys.readouterr().out
    assert code == 0
    assert registry.calls == 2
    assert "mirrored concurrently" in out
    assert ACCOUNT not in out and "<account-id>.dkr.ecr" in out


def test_mirror_failed_push_fails_when_the_tag_is_still_missing(
    tmp_path, repo_env, capsys
):
    stderr = (
        f"ERROR: failed to push {REPO}:1.14.8: denied: User arn:aws:sts::{ACCOUNT}:x\n"
    )
    code = steps.mirror_release(
        _release_args(tmp_path), _hub, Registry(None, None), _copy(1, stderr)
    )
    out = capsys.readouterr().out
    assert code == 1
    assert "failed and the tag is still missing" in out
    assert "ERROR: failed to push <account-id>" in out  # redacted, not hidden
    assert ACCOUNT not in out and "arn:aws" not in out


def test_mirror_race_won_by_a_swapped_image_fails(tmp_path, repo_env, capsys):
    code = steps.mirror_release(
        _release_args(tmp_path), _hub, Registry(None, SWAPPED), _copy(1)
    )
    assert code == 1
    assert "NOT the published image" in capsys.readouterr().out


def test_mirror_existing_swapped_tag_fails(tmp_path, repo_env, capsys):
    copy = _copy(0)
    assert (
        steps.mirror_release(_release_args(tmp_path), _hub, Registry(SWAPPED), copy)
        == 1
    )
    assert copy.commands == []


def test_mirror_registry_error(tmp_path, repo_env, capsys):
    def describe(repository, tag):
        raise steps.RegistryError("ECR DescribeImages: AccessDeniedException")

    assert steps.mirror_release(_release_args(tmp_path), _hub, describe, _copy(0)) == 2
    assert "AccessDeniedException" in capsys.readouterr().out


NOT_PUBLISHED = (
    "release 1.14.8 is tagged but its image (montecarlodata/agent:1.14.8-lambda) is not "
    "published on Docker Hub yet; rerun this job once the release pipeline has finished\n"
)


def _hub_via(opener):
    def hub(repository, tag, platform):
        return steps.hub_platform_digest(repository, tag, platform, opener=opener)

    return hub


def _no_describe(repository, tag):
    raise AssertionError("the Layer 3 repository is not looked at")


def test_mirror_release_not_published_yet(tmp_path, repo_env, capsys):
    copy = _copy(0)
    args = _release_args(tmp_path)
    hub = _hub_via(_hub_error_opener(404))
    assert steps.mirror_release(args, hub, _no_describe, copy) == 3
    assert steps.EXIT_NOT_PUBLISHED == 3
    assert capsys.readouterr().out == NOT_PUBLISHED
    assert copy.commands == []


def test_verify_release_not_published_yet(tmp_path, repo_env, capsys):
    hub = _hub_via(_hub_error_opener(404))
    assert steps.verify_release(_release_args(tmp_path), hub, _no_describe) == 3
    assert capsys.readouterr().out == NOT_PUBLISHED


@pytest.mark.parametrize("code", [401, 500])
@pytest.mark.parametrize("step", ["mirror_release", "verify_release"])
def test_release_other_hub_errors_keep_their_handling(
    tmp_path, repo_env, capsys, step, code
):
    hub = _hub_via(_hub_error_opener(code))
    extra = (_copy(0),) if step == "mirror_release" else ()
    assert getattr(steps, step)(_release_args(tmp_path), hub, _no_describe, *extra) == 2
    out = capsys.readouterr().out
    assert f"HTTP {code} from registry-1.docker.io" in out
    assert "not published" not in out and "https://" not in out


def test_release_not_published_cli(tmp_path, repo_env, monkeypatch, capsys):
    monkeypatch.setattr(
        steps.urllib.request, "urlopen", lambda r, timeout: _hub_error_opener(404)(r)
    )
    argv = ["verify-release", "--repository-env", "L3_IMAGE_REPOSITORY"]
    argv += ["--tag", "1.14.8", "--variant", "lambda"]
    assert steps.main(argv) == 3
    assert capsys.readouterr().out == NOT_PUBLISHED


def test_verify_release_passes_on_the_published_digest(tmp_path, repo_env, capsys):
    assert steps.verify_release(_release_args(tmp_path), _hub, Registry(PUBLISHED)) == 0
    assert PUBLISHED in capsys.readouterr().out


def test_verify_release_records_the_published_digest_for_the_reset(
    tmp_path, repo_env, capsys
):
    out = tmp_path / "l3" / "release-image.json"
    args = _release_args(tmp_path, digest_out=out)
    assert steps.verify_release(args, _hub, Registry(PUBLISHED)) == 0
    assert json.loads(out.read_text()) == {"tag": "1.14.8", "digest": PUBLISHED}
    assert steps.read_image_record(out, "1.14.8") == PUBLISHED


@pytest.mark.parametrize("state", [SWAPPED, None])
def test_verify_release_records_nothing_unless_the_tag_is_the_published_image(
    tmp_path, repo_env, capsys, state
):
    out = tmp_path / "release-image.json"
    args = _release_args(tmp_path, digest_out=out)
    assert steps.verify_release(args, _hub, Registry(state)) == 1
    assert not out.exists()


def test_verify_release_not_published_records_nothing(tmp_path, repo_env, capsys):
    out = tmp_path / "release-image.json"
    hub = _hub_via(_hub_error_opener(404))
    args = _release_args(tmp_path, digest_out=out)
    assert steps.verify_release(args, hub, _no_describe) == 3
    assert not out.exists()


def test_verify_release_cli_takes_digest_out(tmp_path, repo_env):
    out = tmp_path / "release-image.json"
    argv = ["verify-release", "--repository-env", "L3_IMAGE_REPOSITORY"]
    argv += ["--tag", "1.14.8", "--variant", "lambda"]
    assert steps.parse_args(argv).digest_out is None
    args = steps.parse_args(argv + ["--digest-out", str(out)])
    assert steps.verify_release(args, _hub, Registry(PUBLISHED)) == 0
    assert steps.read_image_record(out, "1.14.8") == PUBLISHED


def test_verify_release_fails_on_a_swapped_image(tmp_path, repo_env, capsys):
    assert steps.verify_release(_release_args(tmp_path), _hub, Registry(SWAPPED)) == 1
    out = capsys.readouterr().out
    assert "NOT the published image" in out and SWAPPED in out and PUBLISHED in out
    assert ACCOUNT not in out and "amazonaws" not in out


def test_verify_release_fails_on_a_missing_tag(tmp_path, repo_env, capsys):
    assert steps.verify_release(_release_args(tmp_path), _hub, Registry(None)) == 1
    assert "not in the Layer 3 repository" in capsys.readouterr().out


def test_release_needs_the_repository(tmp_path, monkeypatch):
    monkeypatch.delenv("L3_IMAGE_REPOSITORY", raising=False)
    with pytest.raises(steps.UsageError):
        steps.verify_release(_release_args(tmp_path), _hub, Registry(PUBLISHED))


def test_ecr_digest_cli_fallback(monkeypatch):
    calls = []

    def fake_run(command, **kwargs):
        calls.append(command)
        tag = command[command.index("--image-ids") + 1]
        if tag == "imageTag=1.14.8":
            return subprocess.CompletedProcess(command, 0, PUBLISHED + "\n", "")
        if tag == "imageTag=0.0.1":
            return subprocess.CompletedProcess(
                command,
                254,
                "",
                "An error occurred (ImageNotFoundException) when calling...",
            )
        return subprocess.CompletedProcess(
            command, 254, "", f"An error occurred (AccessDeniedException) ... {ACCOUNT}"
        )

    monkeypatch.setattr(steps.subprocess, "run", fake_run)
    assert steps._ecr_digest_cli("apollo-agent-ci", "1.14.8") == PUBLISHED
    assert steps._ecr_digest_cli("apollo-agent-ci", "0.0.1") is None
    with pytest.raises(steps.RegistryError, match="AccessDeniedException$"):
        steps._ecr_digest_cli("apollo-agent-ci", "x")
    assert calls[0][:4] == ["aws", "ecr", "describe-images", "--repository-name"]
