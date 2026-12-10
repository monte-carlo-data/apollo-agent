"""scripts/harness/check_agent_image.py, the customer test harness (stage 1). No Docker needed:
the end-to-end tests run it against tests/fake_docker_harness.py in place of the docker CLI."""

import importlib.util
import io
import json
import os
import subprocess
import sys
import urllib.parse
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
HARNESS = ROOT / "scripts" / "harness" / "check_agent_image.py"
if not HARNESS.exists():
    # The `tests` Docker stages copy tests/ but not scripts/; run-linter runs these.
    pytest.skip("scripts/ is not in this checkout", allow_module_level=True)

FAKE_DOCKER = Path(__file__).resolve().parent / "fake_docker_harness.py"
# Recognisable, obviously fake; built at run time so no credential-looking literal is committed.
SECRET = "fake-" + "harness-secret-" + "x9K!q/7"

spec = importlib.util.spec_from_file_location("check_agent_image", HARNESS)
assert spec and spec.loader
harness = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = harness
spec.loader.exec_module(harness)


def write_connections(path: Path, entries: list) -> Path:
    path.write_text(json.dumps({"connections": entries}))
    return path


def pg_entry(password) -> dict:
    return {
        "name": "orders",
        "connection_type": "postgres",
        "credentials": {
            "connect_args": {
                "host": "db.example.com",
                "port": 5432,
                "dbname": "analytics",
                "user": "readonly",
                "password": password,
            }
        },
    }


# -- redaction ---------------------------------------------------------------------------------


def test_redactor_replaces_every_form():
    redact = harness.Redactor()
    secret = 'pa"ss word/\\x'
    redact.add(secret)
    text = " | ".join(
        [
            secret,
            json.dumps(secret),
            repr(secret),
            "postgres://u:" + urllib.parse.quote(secret, safe="") + "@h",
            urllib.parse.quote_plus(secret),
        ]
    )
    redacted = redact(text)
    assert "ss word" not in redacted
    assert redacted.count("[REDACTED]") == 5


def test_output_redacts_stdout_and_stderr_and_debug():
    redact = harness.Redactor()
    redact.add(SECRET)
    stdout, stderr = io.StringIO(), io.StringIO()
    out = harness.Output(redact, stdout, stderr, verbose=True)
    out.print(f"a {SECRET}")
    out.error(f"b {SECRET}")
    out.debug(f"c {SECRET}")
    assert SECRET not in stdout.getvalue() + stderr.getvalue()
    assert "debug: c [REDACTED]" in stderr.getvalue()


# -- connections file --------------------------------------------------------------------------


def test_connections_env_and_file_values_are_resolved_and_secret(tmp_path):
    key = tmp_path / "key.pem"
    key.write_text("fake-key-material\n")
    entry = pg_entry({"$env": "PG_PASSWORD"})
    entry["credentials"]["ssl_options"] = {"ca_data": {"$file": "key.pem"}}
    path = write_connections(tmp_path / "c.json", [entry])
    redact = harness.Redactor()
    [conn] = harness.load_connections(str(path), redact, {"PG_PASSWORD": SECRET})
    assert conn.credentials["connect_args"]["password"] == SECRET
    assert conn.credentials["ssl_options"]["ca_data"] == "fake-key-material\n"
    assert redact(f"{SECRET} fake-key-material") == "[REDACTED] [REDACTED]"
    # host, user, dbname are shown; unknown keys are secrets
    assert (
        redact("db.example.com readonly analytics")
        == "db.example.com readonly analytics"
    )


def test_literal_values_under_unknown_keys_are_secret(tmp_path):
    entry = pg_entry("fake-literal-password")
    entry["credentials"]["connect_args"]["user"] = {"$env": "PG_USER"}
    path = write_connections(tmp_path / "c.json", [entry])
    redact = harness.Redactor()
    harness.load_connections(str(path), redact, {"PG_USER": "env-user"})
    assert redact("fake-literal-password env-user") == "[REDACTED] [REDACTED]"


@pytest.mark.parametrize(
    "entries, message",
    [
        ([pg_entry({"$env": "MISSING"})], "environment variable 'MISSING' is not set"),
        ([pg_entry("abc")], "shorter than 4 characters"),
        ([{**pg_entry("fake-password"), "connection_type": "../x"}], "connection_type"),
        ([pg_entry("fake-password"), pg_entry("fake-password")], "duplicate name"),
        ([{**pg_entry("fake-password"), "extra": 1}], "unknown keys"),
        ([], "at least one entry"),
    ],
)
def test_connections_file_errors_name_no_values(tmp_path, entries, message):
    path = write_connections(tmp_path / "c.json", entries)
    with pytest.raises(harness.ConfigError, match=message) as exc:
        harness.load_connections(str(path), harness.Redactor(), {})
    assert "fake-password" not in str(exc.value)


def test_invalid_json_error_has_no_content(tmp_path):
    path = tmp_path / "c.json"
    path.write_text('{"connections": [{"password": "fake-password"')
    with pytest.raises(harness.ConfigError) as exc:
        harness.load_connections(str(path), harness.Redactor(), {})
    assert "fake-password" not in str(exc.value)


# -- agent responses ---------------------------------------------------------------------------


def test_agent_error():
    ok = {"status": 200, "json": {"__mcd_result__": {"ok": True}}}
    assert harness.agent_error(ok) == (None, "")
    err = {"status": 200, "json": {"__mcd_error__": "boom", "__mcd_error_type__": "X"}}
    assert harness.agent_error(err) == ("X", "boom")
    assert harness.agent_error({"status": 500, "text": "oops"})[0] == "HTTPError"
    assert harness.agent_error({"error": "gone"}) == ("HarnessError", "gone")
    assert harness.agent_error({"status": 200, "json": {"__mcd_result__": 1}})[0] == (
        "UnexpectedResult"
    )


def test_parse_names():
    assert harness.parse_names(" Postgres, mysql ,postgres") == ["mysql", "postgres"]
    assert harness.parse_names("all") is None
    assert harness.parse_names("") is None


def test_validate_operation_is_the_agents_no_op():
    body = harness.execute_body({"a": 1})
    assert body["operation"]["commands"] == [
        {"target": "__utils", "method": "build_dict", "kwargs": {"ok": True}}
    ]
    assert body["operation"]["skip_cache"] is True


# -- end to end, with a fake docker ------------------------------------------------------------


def run_harness(tmp_path: Path, *args: str, platform: str = "linux/amd64"):
    bin_dir = tmp_path.parent / f"{tmp_path.name}-bin"
    bin_dir.mkdir(exist_ok=True)
    docker = bin_dir / "docker"
    docker.write_text(f"#!{sys.executable}\n" + FAKE_DOCKER.read_text())
    docker.chmod(0o755)
    calls = tmp_path.parent / f"{tmp_path.name}-calls.jsonl"
    env = {
        **os.environ,
        "PATH": f"{bin_dir}{os.pathsep}{os.environ['PATH']}",
        "PG_PASSWORD": SECRET,
        "FAKE_DOCKER_PLATFORM": platform,
        "FAKE_DOCKER_SECRET": SECRET,
        "FAKE_DOCKER_CALLS": str(calls),
    }
    proc = subprocess.run(
        [sys.executable, str(HARNESS), *args],
        cwd=tmp_path,
        env=env,
        capture_output=True,
        text=True,
        timeout=120,
    )
    lines = calls.read_text().splitlines() if calls.exists() else []
    return proc, [json.loads(line) for line in lines]


def test_credentials_never_reach_output_json_or_files(tmp_path):
    work = tmp_path / "work"
    work.mkdir()
    write_connections(work / "connections.json", [pg_entry({"$env": "PG_PASSWORD"})])
    proc, calls = run_harness(
        work,
        "--image",
        "my-agent:generic",
        "--target",
        "generic",
        "--integrations",
        "postgres",
        "--connections",
        "connections.json",
        "--json",
        "result.json",
        "--verbose",
    )
    # The fake agent leaked the password into its error, stack trace and log: all redacted.
    assert proc.returncode == 1, proc.stdout + proc.stderr
    assert "[REDACTED]" in proc.stdout
    assert "[REDACTED]" in proc.stderr  # the agent log, shown with --verbose
    assert SECRET not in proc.stdout
    assert SECRET not in proc.stderr
    for path in work.rglob("*"):
        if path.is_file():
            assert SECRET not in path.read_text(errors="replace"), path
    assert not any(SECRET in arg for call in calls for arg in call)

    result = json.loads((work / "result.json").read_text())
    assert result["schema_version"] == 1
    assert result["result"] == "fail"
    by_id = {c["id"]: c for c in result["checks"]}
    assert by_id["image.imports"]["status"] == "pass"
    assert by_id["agent.health"]["status"] == "pass"
    assert by_id["agent.selection"]["status"] == "pass"
    assert by_id["agent.selection"]["integrations"] == ["postgres"]
    assert by_id["agent.refusal"]["status"] == "pass"
    conn = by_id["connection.orders"]
    assert conn["status"] == "fail"
    assert conn["kind"] == "connection"
    assert conn["error_type"] == "OperationalError"
    assert conn["integration"] == "postgres"
    assert "[REDACTED]" in conn["summary"]
    assert result["agent"]["custom_build"] is True
    # credentials travel on stdin of `docker exec -i`, and the container has the network
    assert any(c[:2] == ["exec", "-i"] and c[-1] == "request" for c in calls)
    serve = next(c for c in calls if c[-1] == "serve")
    assert serve[serve.index("--network") + 1] == "bridge"
    assert serve[serve.index("--log-driver") + 1] == "none"


def test_static_checks_pass_without_network(tmp_path):
    proc, calls = run_harness(
        tmp_path,
        "--image",
        "my-agent:generic",
        "--target",
        "generic",
        "--json",
        "r.json",
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert "==> PASS" in proc.stdout
    serve = next(c for c in calls if c[-1] == "serve")
    assert serve[serve.index("--network") + 1] == "none"
    assert "-p" not in serve and "--publish" not in serve


def test_wrong_expected_selection_fails(tmp_path):
    proc, _ = run_harness(
        tmp_path,
        "--image",
        "my-agent:generic",
        "--target",
        "generic",
        "--integrations",
        "mysql",
    )
    assert proc.returncode == 1
    assert "FAIL  agent.selection: expected MCD_INTEGRATIONS=mysql" in proc.stdout


def test_config_error_exits_2_before_docker(tmp_path):
    write_connections(tmp_path / "c.json", [pg_entry({"$env": "NOT_SET_ANYWHERE"})])
    proc, calls = run_harness(
        tmp_path, "--image", "x", "--target", "generic", "--connections", "c.json"
    )
    assert proc.returncode == 2
    assert "NOT_SET_ANYWHERE" in proc.stderr
    assert calls == []


def test_azure_skips_functions_host_by_default():
    assert "health" not in harness.image_checks_for("azure", False)
    assert "health" in harness.image_checks_for("azure", True)
    assert "health" in harness.image_checks_for("lambda", False)


def test_numeric_secret_values_are_redacted(tmp_path):
    entry = pg_entry(98765432)
    path = write_connections(tmp_path / "c.json", [entry])
    redact = harness.Redactor()
    [conn] = harness.load_connections(str(path), redact, {})
    assert conn.credentials["connect_args"]["password"] == 98765432  # type is kept
    assert redact("pw 98765432 port 5432") == "pw [REDACTED] port 5432"


def test_binary_file_value_is_a_config_error(tmp_path):
    (tmp_path / "key.der").write_bytes(b"\xff\xfe\x80fake")
    entry = pg_entry({"$file": "key.der"})
    path = write_connections(tmp_path / "c.json", [entry])
    with pytest.raises(harness.ConfigError, match="not UTF-8 text") as exc:
        harness.load_connections(str(path), harness.Redactor(), {})
    assert "0xff" not in str(exc.value)


def test_image_for_another_platform_is_refused_before_running_it(tmp_path):
    proc, calls = run_harness(
        tmp_path, "--image", "x", "--target", "generic", platform="linux/arm64"
    )
    assert proc.returncode == 2
    assert "is linux/arm64; agent images must be built for linux/amd64" in proc.stderr
    assert [c[:2] for c in calls] == [["image", "inspect"]]
