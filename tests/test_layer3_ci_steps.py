"""Tests for scripts/layer3/ci_steps.py (no network, no AWS, no terraform)."""

import argparse
import importlib.util
import io
import json
import os
import stat
import subprocess
import sys
import urllib.error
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
            "Apply complete! Resources: 0 added, 1 changed, 0 destroyed.",
            "Apply complete! Resources: 0 added, 1 changed, 0 destroyed.",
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


# -- error blocks ----------------------------------------------------------------------

PLAIN_LOG = f"""\
module.agent.aws_lambda_function.mcd_agent_service: Modifying... [id=mcd-agent-service-ab12]

Error: updating Lambda Function (mcd-agent-service-ab12) code: operation error Lambda: UpdateFunctionCode, https response error StatusCode: 403, RequestID: {AGENT}, api error AccessDeniedException: User: arn:aws:sts::{ACCOUNT}:assumed-role/run/x is not authorized

  with module.agent.aws_lambda_function.mcd_agent_service,
  on .terraform/modules/agent/main.tf line 40, in resource "aws_lambda_function" "mcd_agent_service":
  40: resource "aws_lambda_function" "mcd_agent_service" {{

Warning: Argument is deprecated

  something {ACCOUNT}

Error: No valid credential sources found

Please see https://registry.terraform.io/providers/hashicorp/aws for more information
"""

BOXED_LOG = f"""\
Plan: 0 to add, 1 to change, 0 to destroy.
╷
│ Error: reading ECR Image ({REPO}:9.9.9): couldn't find resource
│
│   with data.aws_ecr_image.agent,
│   on main.tf line 15, in data "aws_ecr_image" "agent":
│   15: data "aws_ecr_image" "agent" {{
│
╵
some trailing line {ACCOUNT}
"""


def test_error_blocks_plain():
    blocks = steps.error_blocks(PLAIN_LOG.splitlines())
    assert len(blocks) == 2
    assert blocks[0][0].startswith("Error: updating Lambda Function")
    assert any("line 40" in line for line in blocks[0])
    assert not any("deprecated" in line for line in blocks[0])
    assert blocks[1][0] == "Error: No valid credential sources found"


def test_error_blocks_boxed():
    blocks = steps.error_blocks(BOXED_LOG.splitlines())
    assert len(blocks) == 1
    assert blocks[0][0].startswith("Error: reading ECR Image")
    assert blocks[0][-1].startswith("  15: data")
    assert not any("trailing" in line for line in blocks[0])


def test_error_blocks_are_capped():
    log = "\n".join(f"Error: e{i}\n" + "x\n" * 100 for i in range(20))
    blocks = steps.error_blocks(log.splitlines())
    assert len(blocks) == steps.MAX_BLOCKS
    assert len(blocks[0]) == steps.MAX_BLOCK_LINES + 1


def test_error_blocks_none():
    assert steps.error_blocks(["Apply complete!", "all good"]) == []


# -- quiet -----------------------------------------------------------------------------


def _fake(code, stdout="", stderr=""):
    def run(command, out, err):
        out.write(stdout)
        err.write(stderr)
        return code

    return run


def test_quiet_success_prints_only_the_summary(tmp_path, capsys):
    log = tmp_path / ".l3" / "apply.log"
    text = (
        f'  ~ image_uri = "{REPO}:1.14.8" -> "{REPO}:1.14.9rc1"\n'
        "Apply complete! Resources: 0 added, 1 changed, 0 destroyed.\n"
    )
    code = steps.quiet(
        ["terraform", "apply"], log, None, steps.DEFAULT_SUMMARY, _fake(0, text)
    )
    out = capsys.readouterr().out
    assert code == 0
    assert out == "Apply complete! Resources: 0 added, 1 changed, 0 destroyed.\n"
    assert ACCOUNT in log.read_text()  # the full log stays in the file
    assert stat.S_IMODE(log.stat().st_mode) == 0o600


def test_quiet_success_without_summary_line(tmp_path, capsys):
    code = steps.quiet(
        ["docker", "push", "x"],
        tmp_path / "push.log",
        None,
        r"^nothing$",
        _fake(0, REPO),
    )
    assert code == 0
    assert capsys.readouterr().out == "docker push: done\n"


def test_quiet_failure_prints_redacted_error_blocks(tmp_path, capsys):
    log = tmp_path / "apply.log"
    code = steps.quiet(
        ["terraform", "apply"],
        log,
        None,
        steps.DEFAULT_SUMMARY,
        _fake(1, "", PLAIN_LOG),
    )
    out = capsys.readouterr().out
    assert code == 1
    assert "terraform apply failed (exit 1)" in out
    assert "AccessDeniedException" in out and "No valid credential sources" in out
    for leak in (ACCOUNT, AGENT, "arn:aws", "https://", "deprecated"):
        assert leak not in out


def test_quiet_failure_without_error_block_prints_nothing_from_the_log(
    tmp_path, capsys
):
    code = steps.quiet(
        ["docker", "push"], tmp_path / "p.log", None, ".", _fake(3, f"denied {REPO}\n")
    )
    out = capsys.readouterr().out
    assert code == 3
    assert "No `Error:` block" in out and "denied" not in out


def test_quiet_stdout_to_its_own_file(tmp_path, capsys):
    out_json = tmp_path / "out.json"
    log = tmp_path / "output.log"
    code = steps.quiet(
        ["terraform", "output", "-json"],
        log,
        out_json,
        steps.DEFAULT_SUMMARY,
        _fake(0, '{"agent_id": {"value": "%s"}}' % AGENT, "warn\n"),
    )
    assert code == 0
    assert AGENT in out_json.read_text() and log.read_text() == "warn\n"
    assert stat.S_IMODE(out_json.stat().st_mode) == 0o600
    assert AGENT not in capsys.readouterr().out


def test_quiet_runs_a_real_command(tmp_path, capsys):
    code = steps.quiet(
        [
            sys.executable,
            "-c",
            "print('Apply complete! x'); print('secret 123456789012')",
        ],
        tmp_path / "l.log",
        None,
        steps.DEFAULT_SUMMARY,
    )
    assert code == 0
    assert capsys.readouterr().out == "Apply complete! x\n"


def test_quiet_missing_command(tmp_path, capsys):
    code = steps.quiet(
        ["/nonexistent/terraform", "init"],
        tmp_path / "l.log",
        None,
        steps.DEFAULT_SUMMARY,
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
            "import sys; print('Error: boom 123456789012', file=sys.stderr); sys.exit(4)",
        ],
        capture_output=True,
        text=True,
    )
    assert proc.returncode == 4
    assert "Error: boom <account-id>" in proc.stdout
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


# -- outputs ---------------------------------------------------------------------------


def _outputs(tmp_path, **overrides):
    data = {
        "platform": "aws",
        "agent_id": AGENT,
        "image_repository": REPO,
        "image_variant": "lambda",
        "health_initial_wait_seconds": 0,
        "health_timeout_seconds": 600,
        "connection_ids": {"postgres": "c-1", "sql-server": "c-2", "snowflake": "c-3"},
    }
    data.update(overrides)
    path = tmp_path / "out.json"
    path.write_text(
        json.dumps(
            {k: {"value": v, "type": "x", "sensitive": False} for k, v in data.items()}
        )
    )
    return path


def test_output_value(tmp_path):
    path = _outputs(tmp_path)
    assert steps.output_value(path, "health_timeout_seconds") == "600"
    assert steps.output_value(path, "health_initial_wait_seconds") == "0"
    assert steps.output_value(path, "platform") == "aws"


@pytest.mark.parametrize("name", ["agent_id", "connection_ids", "agent_endpoint"])
def test_output_value_refuses_identifying_outputs(tmp_path, name):
    with pytest.raises(steps.UsageError):
        steps.output_value(_outputs(tmp_path), name)


def test_output_cli_refuses_agent_id(tmp_path):
    proc = subprocess.run(
        [
            sys.executable,
            str(SCRIPT),
            "output",
            "--outputs",
            str(_outputs(tmp_path)),
            "--name",
            "agent_id",
        ],
        capture_output=True,
        text=True,
    )
    assert proc.returncode == 2 and AGENT not in proc.stdout + proc.stderr


def test_check_stack(tmp_path):
    path = _outputs(tmp_path)
    assert (
        steps.check_stack(path, "aws", {"agent_id": AGENT, "image_repository": REPO})
        == []
    )
    assert steps.check_stack(path, "gcp", {"agent_id": AGENT}) == ["platform"]
    assert steps.check_stack(
        path, "aws", {"agent_id": "other", "image_repository": None}
    ) == ["agent_id"]
    assert steps.check_stack(_outputs(tmp_path, connection_ids=None), "aws", {}) == [
        "connection_ids"
    ]


def test_check_stack_cli_prints_no_values(tmp_path, monkeypatch):
    env = {**os.environ, "L3_AWS_AGENT_ID": "22222222-2222-3333-4444-555555555555"}
    proc = subprocess.run(
        [
            sys.executable,
            str(SCRIPT),
            "check-stack",
            "--outputs",
            str(_outputs(tmp_path)),
            "--platform",
            "aws",
            "--agent-id-env",
            "L3_AWS_AGENT_ID",
        ],
        capture_output=True,
        text=True,
        env=env,
    )
    assert proc.returncode == 1
    assert "agent_id" in proc.stdout
    assert AGENT not in proc.stdout and "2222" not in proc.stdout


def test_unreadable_outputs(tmp_path):
    with pytest.raises(steps.UsageError):
        steps.load_outputs(tmp_path / "missing.json")


# -- validate gate ---------------------------------------------------------------------


def _validate_args(tmp_path, requested, **overrides):
    values = {
        "outputs": _outputs(tmp_path),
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
        f"{args.outputs}:connection_ids.value",
        "--types",
        "sql-server,postgres",
        "--report",
        str(args.report),
    ]
    out = capsys.readouterr().out
    assert "manual checklist): athena" in out and "gate: PASS" in out
    assert sleeps == []


def test_validate_nothing_covered_passes_without_mc_check(tmp_path, capsys):
    runner = Runner([])
    assert (
        steps.validate(_validate_args(tmp_path, "athena,glue"), runner, lambda s: None)
        == 0
    )
    assert runner.commands == []
    assert "nothing to validate" in capsys.readouterr().out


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


def test_validate_without_connection_ids(tmp_path):
    args = _validate_args(tmp_path, "all")
    _outputs(tmp_path, connection_ids="x")  # rewrites args.outputs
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
            "--outputs",
            str(_outputs(tmp_path)),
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
        if "auth.docker.io" in request.full_url:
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
    assert manifest_request.full_url.endswith(
        "/montecarlodata/agent/manifests/1.14.8-lambda"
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


def _release_args(tmp_path, **overrides):
    values = {
        "repository_env": "L3_IMAGE_REPOSITORY",
        "tag": "1.14.8",
        "variant": "lambda",
        "platform": "linux/amd64",
        "source_repository": "montecarlodata/agent",
        "log": tmp_path / "mirror.log",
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


def test_verify_release_passes_on_the_published_digest(tmp_path, repo_env, capsys):
    assert steps.verify_release(_release_args(tmp_path), _hub, Registry(PUBLISHED)) == 0
    assert PUBLISHED in capsys.readouterr().out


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
