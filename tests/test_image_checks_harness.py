"""scripts/harness/check_agent_image.py, the customer test harness (stage 1). No Docker needed:
the end-to-end tests run it against tests/fake_docker_harness.py in place of the docker CLI."""

import importlib.util
import base64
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


def run_harness(
    tmp_path: Path,
    *args: str,
    platform: str = "linux/amd64",
    env: dict | None = None,
    secrets: list | None = None,
    mode: str = "",
):
    bin_dir = tmp_path.parent / f"{tmp_path.name}-bin"
    bin_dir.mkdir(exist_ok=True)
    docker = bin_dir / "docker"
    docker.write_text(f"#!{sys.executable}\n" + FAKE_DOCKER.read_text())
    docker.chmod(0o755)
    calls = tmp_path.parent / f"{tmp_path.name}-calls.jsonl"
    full_env = {
        **os.environ,
        "PATH": f"{bin_dir}{os.pathsep}{os.environ['PATH']}",
        "PG_PASSWORD": SECRET,
        "FAKE_DOCKER_PLATFORM": platform,
        "FAKE_DOCKER_SECRETS": json.dumps(secrets or [SECRET]),
        "FAKE_DOCKER_CALLS": str(calls),
        "FAKE_DOCKER_MODE": mode,
        **(env or {}),
    }
    proc = subprocess.run(
        [sys.executable, str(HARNESS), *args],
        cwd=tmp_path,
        env=full_env,
        capture_output=True,
        text=True,
        timeout=120,
    )
    lines = calls.read_text().splitlines() if calls.exists() else []
    return proc, [json.loads(line) for line in lines]


def encoded_forms(secret: str) -> set:
    """Every form of ``secret`` a driver or the agent may echo, and pieces of it."""
    forms = {
        secret,
        json.dumps(secret)[1:-1],
        json.dumps(json.dumps(secret))[1:-1],
        repr(secret)[1:-1],
        urllib.parse.quote(secret, safe=""),
        base64.b64encode(secret.encode()).decode().rstrip("="),
    }
    forms |= {line.strip() for line in secret.splitlines() if len(line.strip()) >= 4}
    if len(secret) >= 40:  # a truncated echo must not keep either end
        forms |= {secret[:40], secret[-40:]}
    return forms


def fake_pem() -> str:
    """A multi-line, PEM-shaped fake value, built at run time (no key-shaped literal in git)."""
    dashes = "-" * 5
    body = ["fakeLine" + str(i) * 20 for i in range(4)]
    return "\n".join(
        [
            f"{dashes}BEGIN FAKE TEST KEY{dashes}",
            *body,
            f"{dashes}END FAKE TEST KEY{dashes}",
        ]
    )


def test_credentials_never_reach_output_json_or_files(tmp_path):
    """Long, multi-line, quoted and ordinary-word secrets, echoed back by the agent raw, as a
    repr and as JSON, appear in no encoded form in stdout, stderr, the result or any file; the
    result stays valid JSON with its own fields intact."""
    work = tmp_path / "work"
    work.mkdir()
    private = (
        tmp_path / "private"
    )  # the customer's inputs, outside the scanned directory
    private.mkdir()
    long_token = "fake-tok-" + "A1b2C3d4" * 40
    quoted = 'fake"quo\\te\nsecond-part-x'
    pem = fake_pem()
    (private / "key.pem").write_text(pem + "\n")
    entries = [
        {**pg_entry({"$env": "PG_PASSWORD"}), "name": "plain"},
        {**pg_entry({"$env": "LONG_TOKEN"}), "name": "long"},
        {**pg_entry({"$file": "key.pem"}), "name": "pem"},
        {**pg_entry({"$env": "QUOTED"}), "name": "quoted"},
        {**pg_entry("true"), "name": "word-true"},
        {**pg_entry("fail"), "name": "word-fail"},
    ]
    connections = write_connections(private / "connections.json", entries)
    secrets = [SECRET, long_token, quoted, pem, "true", "fail"]
    proc, calls = run_harness(
        work,
        "--image",
        "my-agent:generic",
        "--target",
        "generic",
        "--integrations",
        "postgres",
        "--connections",
        str(connections),
        "--json",
        "result.json",
        "--verbose",
        env={"LONG_TOKEN": long_token, "QUOTED": quoted},
        secrets=secrets,
    )
    assert proc.returncode == 1, proc.stdout + proc.stderr
    assert "[REDACTED]" in proc.stdout
    assert "[REDACTED]" in proc.stderr  # the agent log, shown with --verbose
    written = {p: p.read_text(errors="replace") for p in work.rglob("*") if p.is_file()}
    assert list(written) == [work / "result.json"]
    for secret in secrets:
        for form in encoded_forms(secret):
            assert form not in proc.stdout, (secret[:8], form[:8])
            assert form not in proc.stderr, (secret[:8], form[:8])
            if secret not in (
                "true",
                "fail",
            ):  # also JSON words: checked field by field below
                assert form not in written[work / "result.json"], (secret[:8], form[:8])
    assert not any(
        s in arg for s in secrets if len(s) > 4 for call in calls for arg in call
    )

    result = json.loads(written[work / "result.json"])
    assert result["schema_version"] == 1
    assert result["result"] == "fail"
    assert set(result["counts"]) == {"pass", "warn", "fail", "skip"}
    assert result["counts"]["fail"] == len(entries)
    assert result["agent"]["custom_build"] is True
    for check in result["checks"]:
        assert check["status"] in ("pass", "warn", "fail", "skip")
        for key, value in check.items():
            if key == "status":  # the harness's own word, checked above
                continue
            for secret in secrets:
                assert secret not in json.dumps(value), (check["id"], secret[:8])
    by_id = {c["id"]: c for c in result["checks"]}
    assert by_id["image.imports"]["status"] == "pass"
    assert by_id["agent.health"]["status"] == "pass"
    assert by_id["agent.selection"]["status"] == "pass"
    assert by_id["agent.selection"]["integrations"] == ["postgres"]
    assert by_id["agent.refusal"]["status"] == "pass"
    conn = by_id["connection.plain"]
    assert conn["status"] == "fail"
    assert conn["kind"] == "connection"
    assert conn["error_type"] == "OperationalError"
    assert conn["integration"] == "postgres"
    assert "[REDACTED]" in conn["summary"]
    # credentials travel on stdin of `docker exec -i`, and the container has the network
    assert any(c[:2] == ["exec", "-i"] and c[-1] == "request" for c in calls)
    serve = next(c for c in calls if c[-1] == "serve")
    assert serve[serve.index("--network") + 1] == "bridge"
    assert serve[serve.index("--log-driver") + 1] == "none"
    assert "/tmp:rw,mode=1777" in serve[serve.index("--tmpfs") + 1]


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


def test_agent_that_cannot_start_still_reports_and_writes_json(tmp_path):
    proc, _ = run_harness(
        tmp_path,
        "--image",
        "x",
        "--target",
        "generic",
        "--json",
        "r.json",
        mode="start-fails",
    )
    assert proc.returncode == 1
    assert "FAIL  agent.health: the agent container did not start" in proc.stdout
    assert "==> FAIL" in proc.stdout
    result = json.loads((tmp_path / "r.json").read_text())
    by_id = {c["id"]: c for c in result["checks"]}
    assert by_id["image.imports"]["status"] == "pass"
    assert by_id["agent.health"]["status"] == "fail"


def test_health_without_the_agents_fields_fails(tmp_path):
    proc, _ = run_harness(
        tmp_path, "--image", "x", "--target", "generic", mode="health-empty"
    )
    assert proc.returncode == 1
    assert "FAIL  agent.health: the health response is not the agent's" in proc.stdout


def test_left_out_type_that_is_served_fails_refusal(tmp_path):
    proc, _ = run_harness(
        tmp_path, "--image", "x", "--target", "generic", mode="refusal-succeeds"
    )
    assert proc.returncode == 1
    assert (
        "FAIL  agent.refusal: bigquery (bigquery, left out) was not refused"
        in proc.stdout
    )


def test_host_network_is_refused(tmp_path):
    write_connections(tmp_path / "c.json", [pg_entry({"$env": "PG_PASSWORD"})])
    proc, calls = run_harness(
        tmp_path,
        "--image",
        "x",
        "--target",
        "generic",
        "--connections",
        "c.json",
        "--network",
        "host",
    )
    assert proc.returncode == 2
    assert "--network host" in proc.stderr
    assert calls == []


def test_secret_parts_lines_and_json_leaves_are_secrets(tmp_path):
    redact = harness.Redactor()
    odbc = "DRIVER={ODBC Driver 18};SERVER=db.example.com;UID=reader;PWD=fake-odbc-pw"
    redact.add(odbc)
    assert redact("login failed: PWD=fake-odbc-pw") == "login failed: PWD=[REDACTED]"
    redact.add('{"type": "fake", "private_key": "fake-json-leaf-value"}')
    assert redact("key fake-json-leaf-value") == "key [REDACTED]"
    redact.add("postgresql://reader:fake-url-pw@db.example.com/x")
    assert redact("auth fake-url-pw") == "auth [REDACTED]"
    redact.add("fake-base64-me")
    assert "ZmFrZS1iYXNlNjQtbWU" not in redact(
        "hdr " + base64.b64encode(b"fake-base64-me").decode()
    )


def test_short_numbers_under_secret_looking_keys_are_refused(tmp_path):
    entry = pg_entry(123)
    path = write_connections(tmp_path / "c.json", [entry])
    with pytest.raises(harness.ConfigError, match="shorter than 4"):
        harness.load_connections(str(path), harness.Redactor(), {})
    entry = pg_entry("fake-password")
    entry["credentials"]["connect_args"]["keepalives_idle"] = 30  # not a secret
    path = write_connections(tmp_path / "c.json", [entry])
    harness.load_connections(str(path), harness.Redactor(), {})


def test_words_containing_secret_names_are_not_secret_keys(tmp_path):
    entry = pg_entry("fake-password")
    entry["credentials"]["connect_args"]["ping_interval"] = 30
    entry["credentials"]["connect_args"]["keepalives"] = 1
    path = write_connections(tmp_path / "c.json", [entry])
    harness.load_connections(str(path), harness.Redactor(), {})
    entry = pg_entry("fake-password")
    entry["credentials"]["connect_args"]["pin"] = 12
    path = write_connections(tmp_path / "c.json", [entry])
    with pytest.raises(harness.ConfigError, match="shorter than 4"):
        harness.load_connections(str(path), harness.Redactor(), {})


def test_redaction_keeps_response_keys_and_unique_ids(tmp_path):
    redact = harness.Redactor()
    redact.add("error")
    assert redact.deep({"__mcd_error__": "error here"}) == {
        "__mcd_error__": "[REDACTED] here"
    }
    work = tmp_path / "w"
    work.mkdir()
    entries = [
        {**pg_entry({"$env": "PG_PASSWORD"}), "name": SECRET},
        {**pg_entry({"$env": "PG_PASSWORD"}), "name": SECRET + "-2"},
    ]
    connections = write_connections(tmp_path / "c.json", entries)
    _, _ = run_harness(
        work,
        "--image",
        "x",
        "--target",
        "generic",
        "--connections",
        str(connections),
        "--json",
        "r.json",
    )
    ids = [c["id"] for c in json.loads((work / "r.json").read_text())["checks"]]
    assert len(ids) == len(set(ids))


def test_secrecy_is_decided_by_key(tmp_path):
    entry = pg_entry("fake-password")
    entry["connection_type"] = "sql-server"
    args = entry["credentials"]["connect_args"]
    # Connection flags, in either spelling, are shown whatever their length.
    args.update(
        {
            "trust_server_certificate": "yes",
            "encrypt": "no",
            "TrustServerCertificate": "no",
            "Encrypt": "yes",
            "UID": "sa",
            "SERVER": "db,1433",
            "port": 1433,
            "login_timeout": 15,
            "ssl": True,
        }
    )
    entry["credentials"]["client_id"] = "fake-client-0001"
    path = write_connections(tmp_path / "c.json", [entry])
    redact = harness.Redactor()
    [conn] = harness.load_connections(str(path), redact, {})
    assert conn.credentials["connect_args"]["trust_server_certificate"] == "yes"
    assert redact("yes no sa db,1433 1433 15") == "yes no sa db,1433 1433 15"
    # Everything not on the list is a secret: client_id included.
    assert redact("id fake-client-0001") == "id [REDACTED]"
    # A short value under any other key can't be redacted reliably: refused.
    for key, value in (("authkey", "ab"), ("pin", 12), ("whatever", "x1")):
        entry = pg_entry("fake-password")
        entry["credentials"]["connect_args"][key] = value
        path = write_connections(tmp_path / "c.json", [entry])
        with pytest.raises(harness.ConfigError, match=f"{key}: a value shorter"):
            harness.load_connections(str(path), harness.Redactor(), {})


def test_selection_mismatch_names_missing_and_extra(tmp_path):
    proc, _ = run_harness(
        tmp_path,
        "--image",
        "my-agent:generic",
        "--target",
        "generic",
        "--integrations",
        "mysql",
        "--skip-image-checks",
    )
    assert proc.returncode == 1
    assert "missing: mysql; not expected: postgres" in proc.stdout


def test_unknown_expected_integration_is_named_with_the_known_list(tmp_path):
    proc, _ = run_harness(
        tmp_path,
        "--image",
        "my-agent:generic",
        "--target",
        "generic",
        "--integrations",
        "postgres,oracel",
        "--skip-image-checks",
    )
    assert proc.returncode == 1
    assert (
        "unknown integration oracel (known: bigquery, looker, mysql, oracle, postgres)"
        in proc.stdout
    )


def test_refusal_is_checked_once_per_left_out_integration(tmp_path):
    proc, _ = run_harness(
        tmp_path, "--image", "my-agent:generic", "--target", "generic"
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr
    line = next(l for l in proc.stdout.splitlines() if "agent.refusal" in l)
    assert "mysql" in line and "oracle" in line


def test_lazy_clients_are_verified_or_warned_never_passed_unverified(tmp_path):
    work = tmp_path / "w"
    work.mkdir()
    entries = [
        {
            "name": "bq",
            "connection_type": "bigquery",
            "credentials": {"connect_args": {"private_key": {"$env": "PG_PASSWORD"}}},
        },
        {
            "name": "lk",
            "connection_type": "looker",
            "credentials": {"client_secret": {"$env": "PG_PASSWORD"}},
        },
    ]
    connections = write_connections(tmp_path / "c.json", entries)
    proc, _ = run_harness(
        work,
        "--image",
        "x",
        "--target",
        "generic",
        "--connections",
        str(connections),
        "--skip-image-checks",
        env={"FAKE_DOCKER_SELECTION": "bigquery,looker"},
    )
    # bigquery: an authenticated call runs, and bad credentials fail it.
    assert "FAIL  connection.bq: bigquery: " in proc.stdout
    assert "invalid_grant" in proc.stdout
    # looker: building the client proves nothing about the credentials.
    assert (
        "WARN  connection.lk: looker: client built; credentials not verified"
        in proc.stdout
    )
    assert proc.returncode == 1


def test_summary_names_skipped_checks_and_how_to_run_them(tmp_path):
    proc, _ = run_harness(tmp_path, "--image", "my-agent:azure", "--target", "azure")
    last = proc.stdout.strip().splitlines()[-1]
    assert "1 skipped" in proc.stdout
    assert last.startswith("    skipped: image.health")
    assert "--azure-functions-host" in last


def test_example_connections_file_loads(tmp_path):
    example = HARNESS.parent / "connections.example.json"
    copy = tmp_path / "connections.json"
    copy.write_text(example.read_text())
    (tmp_path / "bq-private-key.pem").write_text("fake-private-key-material\n")
    environ = {
        name: f"fake-value-for-{name.lower()}"
        for name in (
            "WAREHOUSE_PASSWORD",
            "ORDERS_MYSQL_PASSWORD",
            "MSSQL_PASSWORD",
            "BQ_PRIVATE_KEY_ID",
            "BQ_CLIENT_ID",
        )
    }
    connections = harness.load_connections(str(copy), harness.Redactor(), environ)
    assert [c.connection_type for c in connections] == [
        "postgres",
        "mysql",
        "sql-server",
        "bigquery",
    ]


def test_account_like_keys_stay_secret():
    assert harness.is_secret_key("service_account")
    assert harness.is_secret_key("storage_account")
    assert not harness.is_secret_key("keepalives_count")
    assert not harness.is_secret_key("account")


def test_short_value_refusal_says_how_to_fix_it(tmp_path):
    entry = pg_entry("fake-password")
    entry["credentials"]["connect_args"]["MultiSubnetFailover"] = "yes"
    path = write_connections(tmp_path / "c.json", [entry])
    with pytest.raises(harness.ConfigError, match="not a listed connection setting"):
        harness.load_connections(str(path), harness.Redactor(), {})


def test_session_id_is_not_taken_as_authenticated():
    assert harness.verifies_on_build("salesforce-crm", {"connect_args": {}})
    assert not harness.verifies_on_build(
        "salesforce-crm", {"connect_args": {"session_id": "fake-session"}}
    )
    assert not harness.verifies_on_build("informatica", {"session_id": "fake"})
