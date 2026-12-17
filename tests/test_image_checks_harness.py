"""scripts/harness/check_agent_image.py, the customer test harness (stage 1). No Docker needed:
the end-to-end tests run it against tests/fake_docker_harness.py in place of the docker CLI.
"""

import importlib.machinery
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


def test_output_redacts_debug_and_agent_text_and_hides_agent_text_by_default():
    redact = harness.Redactor()
    redact.add(SECRET)
    stdout, stderr = io.StringIO(), io.StringIO()
    out = harness.Output(redact, stdout, stderr, verbose=True)
    out.debug(f"c {SECRET}")
    out.agent_text("x", f"d {SECRET}")  # not asked for: not printed at all
    assert SECRET not in stdout.getvalue() + stderr.getvalue()
    assert "debug: c [REDACTED]" in stderr.getvalue()
    assert "d " not in stderr.getvalue()
    shown = harness.Output(
        redact, stdout, stderr, verbose=False, show_agent_errors=True
    )
    shown.agent_text("x", f"line one\ne {SECRET}")
    assert "agent: x: e [REDACTED]" in stderr.getvalue()
    assert "best-effort" in stderr.getvalue()
    assert "warning: --show-agent-errors prints" in stderr.getvalue()
    assert stdout.getvalue() == ""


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
        ([pg_entry({"$env": "MISSING"})], "environment variable MISSING is not set"),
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
    assert harness.agent_error({"status": 200, "json": {"other": 1}})[0] == (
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


# -- per-type tables vs the manifest ------------------------------------------------------------

# Connection types whose client proves nothing about the credentials when it is built, and that
# have no authenticated call: the harness reports them as WARN "client built; credentials not
# verified". With AUTHENTICATED_ON_BUILD and AUTHENTICATED_CALLS, every connection type of the
# manifest is classified: a new or renamed type fails test_every_manifest_type_is_classified
# until someone decides which of the three it belongs to.
NO_BUILD_TIME_PROOF = frozenset(
    {
        "athena",
        "azure-data-factory",
        "databricks-rest",
        "dremio",
        "fivetran",
        "gcp-dataform",
        "git",
        "glue",
        "hive",
        "http",
        "looker",
        "mcp",
        "msk-connect",
        "msk-kafka",
        "power-bi",
        "presto",
        "s3",
        "salesforce-data-cloud",
        "starburst-enterprise",
        "starburst-galaxy",
        "storage",
        "tableau",
    }
)


def manifest_connection_types() -> set[str]:
    import tomllib

    manifest = tomllib.loads(
        (ROOT / "apollo" / "integrations" / "integrations.toml").read_text()
    )
    types = set(manifest["core"]["connection_types"])
    for integration in manifest["integrations"].values():
        types.update(integration["connection_types"])
    return types


def test_per_type_tables_name_manifest_types():
    known = manifest_connection_types()
    tables = {
        "AUTHENTICATED_ON_BUILD": set(harness.AUTHENTICATED_ON_BUILD),
        "PRESHAPED_KEYS": set(harness.PRESHAPED_KEYS),
        "AUTHENTICATED_CALLS": set(harness.AUTHENTICATED_CALLS),
        "EXPECTED_RESULTS": set(harness.EXPECTED_RESULTS),
        "NO_BUILD_TIME_PROOF": set(NO_BUILD_TIME_PROOF),
    }
    unknown = {
        name: sorted(keys - known) for name, keys in tables.items() if keys - known
    }
    assert not unknown, f"not connection types of the manifest: {unknown}"
    # A ready-made session only matters for a client that would otherwise log in on build.
    assert set(harness.PRESHAPED_KEYS) <= set(harness.AUTHENTICATED_ON_BUILD)
    # Only an authenticated call has a result other than the no-op's to check.
    assert set(harness.EXPECTED_RESULTS) <= set(harness.AUTHENTICATED_CALLS)


def test_every_manifest_type_is_classified():
    groups = [
        set(harness.AUTHENTICATED_ON_BUILD),
        set(harness.AUTHENTICATED_CALLS),
        set(NO_BUILD_TIME_PROOF),
    ]
    unclassified = manifest_connection_types() - set().union(*groups)
    assert not unclassified, (
        "classify these connection types in AUTHENTICATED_ON_BUILD, AUTHENTICATED_CALLS "
        f"(scripts/harness/check_agent_image.py) or NO_BUILD_TIME_PROOF: {sorted(unclassified)}"
    )
    for i, group in enumerate(groups):
        for other in groups[i + 1 :]:
            assert not group & other, f"in more than one group: {sorted(group & other)}"


# -- end to end, with a fake docker ------------------------------------------------------------


def run_harness(
    tmp_path: Path,
    *args: str,
    platform: str = "linux/amd64",
    env: dict | None = None,
    secrets: list | None = None,
    mode: str = "",
    selection: str = "",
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
        "FAKE_DOCKER_WATCHED": json.dumps(secrets or [SECRET]),
        "FAKE_DOCKER_CALLS": str(calls),
        "FAKE_DOCKER_MODE": mode,
        **({"FAKE_DOCKER_SELECTION": selection} if selection else {}),
        **(env or {}),
    }
    # Linux refuses an environment string over 128 KiB (MAX_ARG_STRLEN); macOS has no such
    # limit, so check here that a test stays within it.
    assert all(len(f"{k}={v}") < 128 * 1024 for k, v in full_env.items())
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
        "--show-agent-errors",
        env={"LONG_TOKEN": long_token, "QUOTED": quoted},
        secrets=secrets,
    )
    assert proc.returncode == 1, proc.stdout + proc.stderr
    assert "[REDACTED]" in proc.stderr  # the agent's text, shown on request
    assert "agent: " not in proc.stdout
    written = {p: p.read_text(errors="replace") for p in work.rglob("*") if p.is_file()}
    assert list(written) == [work / "result.json"]
    for secret in secrets:
        if secret in (
            "true",
            "fail",
        ):  # also the harness's own words; no agent text below
            assert "connection failed" not in proc.stdout
            continue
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
                if secret in ("true", "fail"):  # words: also in labels and statuses
                    continue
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
    assert conn["error_type"] == "other"  # not in the agent's vocabulary
    assert conn["integration"] == "postgres"
    assert conn["summary"] == "postgres: other error"
    assert conn["category"] == "other"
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
    assert "FAIL  connection.bq: bigquery: authentication rejected\n" in proc.stdout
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


def _fake_module():
    spec = importlib.util.spec_from_file_location("fake_docker_harness", FAKE_DOCKER)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_default_mode_prints_no_agent_text_for_a_hostile_agent(tmp_path):
    """The agent echoes every credential in every form it can think of: raw, decoded,
    repr, JSON, URL-encoded both ways, base64 (with prefixes), hex, upper and lower case,
    as dict keys and as numbers. In default mode none of it may reach any output."""
    fake = _fake_module()
    pem = fake_pem()
    secrets = {
        "S_PLAIN": "fake-pass-Alpha7",
        "S_B64": base64.b64encode(b"fake-decoded-Bravo8").decode(),
        "S_PCT": "fake%2Fpct%40Charlie9",
        "S_ESC": "fake-line-one\\nfake-line-two",
        "S_PEM": pem,
        "S_LONG": "fake-long-" + "Lq3" * 140,
        "S_POSTGRES": "postgres",
        "S_MYSQL": "mysql",
        "S_PASS": "PASS",
        "S_TRUE": "true",
    }
    entries = [
        {
            "name": f"c{i}",
            "connection_type": "postgres",
            "credentials": {
                "connect_args": {"host": "db.example.com", "password": {"$env": env}}
            },
        }
        for i, env in enumerate(secrets)
    ]
    entries.append(
        {
            "name": "numeric",
            "connection_type": "postgres",
            "credentials": {"connect_args": {"password": 9876543210}},
        }
    )
    private = tmp_path / "private"
    private.mkdir()
    work = tmp_path / "work"
    work.mkdir()
    connections = write_connections(private / "c.json", entries)
    proc, _ = run_harness(
        work,
        "--image",
        "x",
        "--target",
        "generic",
        "--connections",
        str(connections),
        "--json",
        "r.json",
        env=secrets,
        # word-like ones are also integration names in the harness's own argv
        secrets=[v for v in secrets.values() if v not in ("postgres", "mysql")]
        + ["9876543210"],
        mode="hostile",
        selection="postgres",
    )
    files = {p.name: p.read_text() for p in work.rglob("*") if p.is_file()}
    outputs = {"stdout": proc.stdout, "stderr": proc.stderr, **files}
    words = {"postgres", "mysql", "PASS", "true"}
    for value in [*secrets.values(), "9876543210"]:
        if value in words:
            continue
        for form in fake.echo_forms(value):
            if len(form) < 4:
                continue
            for where, text in outputs.items():
                assert (
                    form not in text
                ), f"{value[:12]!r} leaked as {form[:24]!r} in {where}"
        for line in value.splitlines():
            if len(line) >= 4:
                assert all(line not in text for text in outputs.values())
    # No agent text at all, whatever the secret: the fake's marker never shows.
    for where, text in outputs.items():
        assert "hostile-echo" not in text, where
    result = json.loads(files["r.json"])
    statuses = {c["id"]: c["status"] for c in result["checks"]}
    # Word-like passwords don't change what the harness reads from the agent.
    assert statuses["agent.selection"] == "pass"
    assert statuses["agent.refusal"] == "pass"
    connection_checks = [c for c in result["checks"] if c["kind"] == "connection"]
    assert len(connection_checks) == len(entries), [c["id"] for c in connection_checks]
    assert all(c["status"] == "fail" for c in connection_checks)
    assert all(c.get("category") in harness.CATEGORIES for c in connection_checks)
    assert all(c.get("error_type") == "other" for c in connection_checks)
    assert all("details" not in c for c in connection_checks)
    assert result["counts"]["fail"] == len(entries)
    assert result["result"] == "fail"
    assert proc.returncode == 1


def test_agent_errors_are_shown_only_on_request_and_only_on_stderr(tmp_path):
    work = tmp_path / "w"
    work.mkdir()
    connections = write_connections(
        tmp_path / "c.json", [pg_entry({"$env": "PG_PASSWORD"})]
    )
    args = ["--image", "x", "--target", "generic", "--connections", str(connections)]
    proc, _ = run_harness(work, *args, "--json", "r.json", "--show-agent-errors")
    assert "connection failed: password" in proc.stderr  # the agent's words, redacted
    assert "redaction is best-effort" in proc.stderr
    assert SECRET not in proc.stderr + proc.stdout
    assert "connection failed" not in proc.stdout
    assert "connection failed" not in (work / "r.json").read_text()


@pytest.mark.parametrize(
    "message, category",
    [
        ('FATAL:  password authentication failed for user "x"', "authentication"),
        ("invalid_grant: Invalid grant: account not found", "authentication"),
        ("Login failed for user 'sa'. (18456)", "authentication"),
        ('could not translate host name "db" to address', "network"),
        ("[HYT00] Login timeout expired", "network"),
        ("SSL error: certificate verify failed", "tls"),
        ("[IM002] Data source name not found", "driver"),
        ("No module named 'oracledb'", "driver"),
        ("permission denied for database x", "permission"),
        (
            'could not connect to server "tlsdb.example.com": Connection refused',
            "network",
        ),
        ("[SSL: WRONG_VERSION_NUMBER] wrong version number", "tls"),
        ("something else entirely", "other"),
    ],
)
def test_failure_categories(message, category):
    assert harness.failure_category("Error", message) == category


def test_env_reference_that_is_not_a_variable_name_is_not_echoed(tmp_path):
    entry = pg_entry({"$env": "fake pasted-secret value"})
    path = write_connections(tmp_path / "c.json", [entry])
    with pytest.raises(harness.ConfigError) as exc:
        harness.load_connections(str(path), harness.Redactor(), {})
    assert "pasted-secret" not in str(exc.value)
    assert "not a variable name" in str(exc.value)


def test_opt_in_agent_text_goes_to_stderr_redacted_best_effort(tmp_path):
    fake = _fake_module()
    secret = "fake-pass-Delta4"
    work = tmp_path / "w"
    work.mkdir()
    connections = write_connections(
        tmp_path / "c.json", [pg_entry({"$env": "S_PLAIN"})]
    )
    proc, _ = run_harness(
        work,
        "--image",
        "x",
        "--target",
        "generic",
        "--connections",
        str(connections),
        "--json",
        "r.json",
        "--show-agent-errors",
        env={"S_PLAIN": secret},
        secrets=[secret],
        mode="hostile",
    )
    json_text = (work / "r.json").read_text()
    # Guaranteed: the agent's text is on stderr only, after the warning, never in stdout
    # or the JSON result.
    assert "hostile-echo" in proc.stderr
    assert proc.stderr.index("best-effort") < proc.stderr.index("hostile-echo")
    assert "hostile-echo" not in proc.stdout + json_text
    # Redacted on stderr: every form the doc lists for opt-in mode (the fake also tries
    # others, which are best-effort).
    for form in fake.echo_forms(secret):
        assert form not in proc.stderr, form
    assert proc.returncode == 1


def _run_one(tmp_path, entries, mode, *extra, env=None):
    work = tmp_path / "w"
    work.mkdir()
    connections = write_connections(tmp_path / "c.json", entries)
    proc, _ = run_harness(
        work,
        "--image",
        "x",
        "--target",
        "generic",
        "--skip-image-checks",
        "--connections",
        str(connections),
        "--json",
        "r.json",
        *extra,
        mode=mode,
        env=env,
        secrets=[v for v in (env or {}).values() if v not in ("postgres", "other")],
    )
    path = work / "r.json"
    return proc, (json.loads(path.read_text()) if path.exists() else None)


def test_agent_chosen_error_type_is_never_printed(tmp_path):
    token = "fakeTok" + "3b8a1c62f3e8" * 4
    proc, result = _run_one(
        tmp_path, [pg_entry({"$env": "TOK"})], "error-type-echo", env={"TOK": token}
    )
    [conn] = [c for c in result["checks"] if c["kind"] == "connection"]
    assert conn["error_type"] == "other"
    text = proc.stdout + proc.stderr + json.dumps(result)
    for piece in (token[:30], token[:12], token[-12:]):
        assert piece not in text


def test_error_types_are_the_agents_vocabulary():
    """The allow-list holds exactly what the agent can report, read from its code."""
    import ast

    found: set[str] = set()
    for path in (ROOT / "apollo").rglob("*.py"):
        tree = ast.parse(path.read_text())
        constants = {
            target.id: node.value.value
            for node in tree.body
            if isinstance(node, ast.Assign)
            and isinstance(node.value, ast.Constant)
            and isinstance(node.value.value, str)
            for target in node.targets
            if isinstance(target, ast.Name)
        }
        for name, value in constants.items():
            if name.endswith("_ERROR_TYPE"):
                found.add(value)
        for node in ast.walk(tree):
            if isinstance(node, ast.ClassDef) and node.name == "McpErrorCode":
                found |= {
                    n.value.value
                    for n in node.body
                    if isinstance(n, ast.Assign) and isinstance(n.value, ast.Constant)
                }
            if isinstance(node, ast.FunctionDef) and node.name == "get_error_type":
                for ret in ast.walk(node):
                    if not isinstance(ret, ast.Return) or ret.value is None:
                        continue
                    if isinstance(ret.value, ast.Constant) and isinstance(
                        ret.value.value, str
                    ):
                        found.add(ret.value.value)
                    elif isinstance(ret.value, ast.Name) and ret.value.id in constants:
                        found.add(constants[ret.value.id])
    assert found == harness.AGENT_ERROR_TYPES


def test_password_equal_to_harness_words_changes_no_field(tmp_path):
    proc, result = _run_one(
        tmp_path,
        [pg_entry({"$env": "PW"})],
        "plain-error",
        env={"PW": "postgres"},
    )
    [conn] = [c for c in result["checks"] if c["kind"] == "connection"]
    assert conn["connection_type"] == "postgres"
    assert conn["integration"] == "postgres"
    assert conn["category"] == "other"
    assert "connection.orders: postgres: other error" in proc.stdout
    assert "[REDACTED]" not in proc.stdout + json.dumps(result)


def test_deeply_nested_answer_fails_that_check_only(tmp_path):
    deep = {**pg_entry({"$env": "PG_PASSWORD"}), "name": "deep"}
    deep["credentials"] = {**deep["credentials"], "deep": True}
    after = {**pg_entry({"$env": "PG_PASSWORD"}), "name": "after"}
    proc, result = _run_one(tmp_path, [deep, after], "deep")
    assert result is not None, proc.stderr
    statuses = {c["id"]: c["status"] for c in result["checks"]}
    assert statuses["connection.deep"] == "fail"
    assert "connection.after" in statuses
    assert proc.returncode == 1


def test_unexpected_result_is_not_a_pass(tmp_path):
    proc, result = _run_one(
        tmp_path, [pg_entry({"$env": "PG_PASSWORD"})], "result-not-ok"
    )
    [conn] = [c for c in result["checks"] if c["kind"] == "connection"]
    assert conn["status"] == "fail"
    assert proc.returncode == 1


def test_values_under_setting_keys_that_embed_credentials_are_refused(tmp_path):
    for key, value in (
        ("host", "https://svc:fake-embedded-pw@db.example.com"),
        ("server", "tcp:h,1433;PWD=fake-embedded-pw"),
        ("database", "postgresql://u:fake-embedded-pw@h/db"),
    ):
        entry = pg_entry("fake-password")
        entry["credentials"]["connect_args"][key] = value
        path = write_connections(tmp_path / "c.json", [entry])
        with pytest.raises(harness.ConfigError, match="embeds a credential") as exc:
            harness.load_connections(str(path), harness.Redactor(), {})
        assert "fake-embedded-pw" not in str(exc.value)


def test_ready_made_tokens_are_not_taken_as_authenticated():
    assert not harness.verifies_on_build("mulesoft", {"token": "fake-token"})
    assert not harness.verifies_on_build(
        "mulesoft", {"connect_args": {"token": "fake-token"}}
    )
    assert harness.verifies_on_build("mulesoft", {"client_id": "fake-client"})


def _bq_run(tmp_path, result):
    entry = {
        "name": "bq",
        "connection_type": "bigquery",
        "credentials": {"connect_args": {"private_key": {"$env": "PG_PASSWORD"}}},
    }
    return _run_one(
        tmp_path,
        [entry],
        "",
        env={
            "FAKE_DOCKER_SELECTION": "bigquery",
            "FAKE_DOCKER_BQ_RESULT": json.dumps(result),
        },
    )


@pytest.mark.parametrize(
    "result",
    [{"ok": False}, {}, {"error": {"code": 401}}, [], {"kind": "something#else"}],
)
def test_bigquery_needs_a_project_list_to_pass(tmp_path, result):
    proc, data = _bq_run(tmp_path, result)
    [conn] = [c for c in data["checks"] if c["kind"] == "connection"]
    assert conn["status"] == "fail", proc.stdout
    assert conn["category"] == "other"
    assert proc.returncode == 1


def test_bigquery_project_list_passes(tmp_path):
    proc, data = _bq_run(
        tmp_path, {"kind": "bigquery#projectList", "etag": "x", "totalItems": 0}
    )
    [conn] = [c for c in data["checks"] if c["kind"] == "connection"]
    assert conn["status"] == "pass", proc.stdout
    assert proc.returncode == 0


@pytest.mark.parametrize(
    "version",
    ["1.0\nPASS  connection.forged: postgres: connected", "1.0\ud800x", "v" * 500],
)
def test_health_fields_are_printed_on_one_safe_line(tmp_path, version):
    proc, data = _run_one(
        tmp_path,
        [pg_entry({"$env": "PG_PASSWORD"})],
        "",
        env={"FAKE_DOCKER_HEALTH_VERSION": json.dumps(version)},
    )
    assert data is not None
    assert not any(
        l.startswith("PASS  connection.forged") for l in proc.stdout.splitlines()
    )
    assert "harness" not in {c["id"] for c in data["checks"]}
    assert any(c["id"] == "connection.orders" for c in data["checks"])
    line = next(l for l in proc.stdout.splitlines() if "agent.health" in l)
    assert len(line) < 300


def test_output_never_raises_on_the_streams_encoding():
    raw = io.BytesIO()
    stdout = io.TextIOWrapper(raw, encoding="ascii")
    out = harness.Output(harness.Redactor(), stdout, io.StringIO(), verbose=False)
    out.print("café \ud800")
    stdout.flush()
    assert raw.getvalue().startswith(b"caf\\xe9")


def test_old_python_gets_one_clear_line_before_any_check(monkeypatch):
    stdout, stderr = io.StringIO(), io.StringIO()
    monkeypatch.setattr(sys, "version_info", (3, 9, 6, "final", 0))
    code = harness.main(
        ["--image", "x", "--target", "generic"], stdout=stdout, stderr=stderr
    )
    assert code == 2
    assert stdout.getvalue() == ""
    assert stderr.getvalue() == (
        "error: check_agent_image.py needs Python 3.11 or newer (this is 3.9.6):"
        " run it with a newer python3\n"
    )


def _health_run(tmp_path, health=None, info=None, result=None):
    env = {"FAKE_DOCKER_HEALTH": json.dumps(health or {})}
    if info is not None:
        env["FAKE_DOCKER_INFO"] = json.dumps(info)
    if result is not None:
        env["FAKE_DOCKER_RESULT"] = json.dumps(result)
    return _run_one(tmp_path, [pg_entry({"$env": "PG_PASSWORD"})], "", env=env)


@pytest.mark.parametrize(
    "health, info",
    [
        ({"warnings": 5}, None),
        ({"warnings": [{"a": 1}, None]}, None),
        ({"env": {"MCD_INTEGRATIONS": 5}}, None),
        ({"env": {"MCD_INTEGRATIONS": ["postgres"]}}, None),
        ({"platform_info": "x"}, None),
        (
            {"platform_info": {"custom_build": True, "custom_build_integrations": 5}},
            None,
        ),
        (
            {"platform_info": {"custom_build": True, "custom_build_integrations": [1]}},
            None,
        ),
        ({}, {"integrations": ["postgres"]}),
        ({}, {"integrations": {"postgres": "postgres"}}),
        ({}, {"core": 5}),
    ],
)
def test_unexpected_answer_shapes_fail_one_check_and_the_run_goes_on(
    tmp_path, health, info
):
    proc, data = _health_run(tmp_path, health, info)
    ids = {c["id"]: c for c in data["checks"]}
    assert "harness" not in ids, proc.stdout
    selection = ids["agent.selection"]
    assert selection["status"] == "fail", proc.stdout
    assert selection["category"] == "other"
    assert "TypeError" not in proc.stdout
    assert "connection.orders" in ids
    assert proc.returncode == 1


@pytest.mark.parametrize("value", ["NaN", "Infinity", "-Infinity", "1e999"])
def test_non_finite_numbers_are_written_as_valid_json(tmp_path, value):
    proc, _ = _run_one(
        tmp_path,
        [pg_entry({"$env": "PG_PASSWORD"})],
        "",
        env={
            "FAKE_DOCKER_HEALTH_VERSION": value,
            "FAKE_DOCKER_HEALTH": '{"build": ' + value + "}",
        },
    )
    text = (tmp_path / "w" / "r.json").read_text()

    def strict(constant):
        raise ValueError(constant)

    data = json.loads(text, parse_constant=strict)
    assert data["agent"]["version"] == data["agent"]["build"]
    assert isinstance(data["agent"]["version"], str)


def test_selection_and_warnings_are_shortened_in_both_outputs(tmp_path):
    long_names = ",".join(f"name{i}" + "x" * 1000 for i in range(10))
    proc, data = _health_run(
        tmp_path,
        {
            "env": {"MCD_INTEGRATIONS": long_names},
            "platform_info": {},
            "warnings": ["w\x1b[2K" + "y" * 20_000, "z\nPASS  forged"],
        },
    )
    assert max(len(line) for line in proc.stdout.splitlines()) < 1000
    assert not any(l.startswith("PASS  forged") for l in proc.stdout.splitlines())
    text = (tmp_path / "w" / "r.json").read_text()
    assert len(text) < 15_000
    selection = next(c for c in data["checks"] if c["id"] == "agent.selection")
    for value in [selection["summary"], selection.get("details", "")]:
        assert all(c.isprintable() or c == "\n" for c in value)
    assert all(len(n) <= 80 for n in selection["integrations"])


def test_bigquery_error_next_to_a_project_list_is_not_a_pass(tmp_path):
    proc, data = _bq_run(
        tmp_path, {"kind": "bigquery#projectList", "error": {"code": 403}}
    )
    [conn] = [c for c in data["checks"] if c["kind"] == "connection"]
    assert conn["status"] == "fail", proc.stdout


def test_check_lines_are_one_line_whatever_the_manifest_names(tmp_path):
    name = "evil\nPASS  connection.forged: postgres: connected"
    info = {"integrations": {"postgres": ["postgres"], name: ["evil-type"]}}
    proc, _ = _health_run(tmp_path, info=info)
    assert not any(
        l.startswith("PASS  connection.forged") for l in proc.stdout.splitlines()
    ), proc.stdout


@pytest.mark.parametrize("result", [{"ok": 1}, {"ok": 1.0}, {"ok": "true"}])
def test_ok_must_be_true_itself(tmp_path, result):
    proc, data = _health_run(tmp_path, result=result)
    [conn] = [c for c in data["checks"] if c["kind"] == "connection"]
    assert conn["status"] == "fail", proc.stdout


def test_ok_true_passes(tmp_path):
    proc, data = _health_run(tmp_path, result={"ok": True})
    [conn] = [c for c in data["checks"] if c["kind"] == "connection"]
    assert conn["status"] == "pass", proc.stdout


# -- the egress (Generic) agent image ----------------------------------------------------------

IN_CONTAINER = ROOT / "scripts" / "harness" / "in_container.py"


def _egress_run(tmp_path: Path, *args: str, mode: str = "egress"):
    proc, calls = run_harness(
        tmp_path,
        "--image",
        "my-agent:egress",
        "--target",
        "egress",
        "--json",
        "r.json",
        *args,
        mode=mode,
    )
    data = json.loads((tmp_path / "r.json").read_text())
    return proc, calls, {c["id"]: c for c in data["checks"]}


def test_egress_image_runs_every_check_with_its_own_layout(tmp_path):
    connections = write_connections(
        tmp_path.parent / f"{tmp_path.name}-c.json", [pg_entry({"$env": "PG_PASSWORD"})]
    )
    proc, calls, checks = _egress_run(
        tmp_path, "--integrations", "postgres", "--connections", str(connections)
    )
    assert proc.returncode == 1, proc.stdout + proc.stderr  # the fake agent rejects it
    for check_id in ("image.selection", "image.imports", "image.ldd", "image.health"):
        assert checks[check_id]["status"] == "pass", proc.stdout
    assert checks["agent.health"]["status"] == "pass"
    # read from health's "parameters": the egress service has no MCD_INTEGRATIONS in "env"
    assert checks["agent.selection"]["status"] == "pass", proc.stdout
    assert checks["agent.selection"]["integrations"] == ["postgres"]
    assert checks["agent.refusal"]["status"] == "pass"
    assert checks["connection.orders"]["status"] == "fail"
    assert SECRET not in proc.stdout + proc.stderr

    package_root = "/app/.venv/lib/python3.13/site-packages"
    layout = next(c for c in calls if c[-1] == "layout")
    assert layout[layout.index("--network") + 1] == "none"
    assert layout[layout.index("--entrypoint") + 1] == harness.EGRESS_PYTHON
    # check_image.py's probes read the marker from the installed package, with the selection
    # the egress entry point takes from it at start-up
    probes = [c for c in calls if c[0] == "run" and "-d" not in c and c[-1] != "layout"]
    assert probes
    for probe in probes:
        assert probe[probe.index("-w") + 1] == package_root
        assert "PYTHONPATH=/app" in probe
        assert "MCD_INTEGRATIONS=postgres" in probe
    # the image's own command answers health: nothing follows the image name
    health = next(c for c in calls if c[0] == "run" and "-d" in c and c[-1] != "serve")
    assert health[-1] == "my-agent:egress"
    serve = next(c for c in calls if c[-1] == "serve")
    assert f"{harness.AGENT_ENV}=egress" in serve
    assert serve[serve.index("-w") + 1] == "/app"
    assert serve[serve.index("--entrypoint") + 1] == harness.EGRESS_PYTHON


def test_egress_selection_mismatch_fails(tmp_path):
    proc, _, checks = _egress_run(tmp_path, "--integrations", "mysql")
    assert proc.returncode == 1
    assert checks["agent.selection"]["status"] == "fail"
    assert "expected MCD_INTEGRATIONS=mysql, the image serves postgres" in proc.stdout


def test_egress_image_without_the_agent_package_fails_image_checks_only(tmp_path):
    proc, calls, checks = _egress_run(tmp_path, mode="egress-no-package")
    assert proc.returncode == 1
    assert checks["image"]["status"] == "fail"
    assert "could not find the agent package" in checks["image"]["summary"]
    assert "is it an egress agent image?" in checks["image"]["summary"]
    assert not any(k.startswith("image.") for k in checks)
    assert checks["agent.health"]["status"] == "pass"  # the agent checks still run


def test_skip_image_checks_skips_the_egress_layout_probe(tmp_path):
    proc, calls, checks = _egress_run(tmp_path, "--skip-image-checks")
    assert proc.returncode == 0, proc.stdout
    assert checks["image"]["status"] == "skip"
    assert not any(c[-1] == "layout" for c in calls)


def test_egress_image_checked_as_another_target_says_to_use_egress(tmp_path):
    proc, _ = run_harness(
        tmp_path,
        "--image",
        "x",
        "--target",
        "generic",
        "--skip-image-checks",
        mode="no-entry-point",
    )
    assert proc.returncode == 1
    assert "check it with --target egress" in proc.stdout
    assert (
        "agent log" not in proc.stdout + proc.stderr
    )  # the log is shown on request only


def test_other_targets_do_not_select_the_egress_service(tmp_path):
    proc, calls = run_harness(tmp_path, "--image", "x", "--target", "generic")
    assert proc.returncode == 0, proc.stdout
    serve = next(c for c in calls if c[-1] == "serve")
    assert not any(a.startswith(harness.AGENT_ENV) for a in serve)
    assert not any(c[-1] == "layout" for c in calls)


def _in_container(monkeypatch, tmp_path, drop: tuple = ()):
    """in_container.py loaded on the host, with stand-ins for the egress image's modules
    (``drop``: hooks the stand-in service lacks, as after a rename in the egress agent).
    """
    import types

    calls: dict = {}

    class FakeService:
        def __init__(self, config_manager, logging_utils):
            calls["built"] = True

        def health_information(self, trace_id=None):
            return {"version": "0.0.0-test", "parameters": {}}

        def _internal_execute_agent_operation(self, event):
            calls["event"] = event
            if event["path"].endswith("/boom/x"):
                raise RuntimeError("boom")
            return {"__mcd_result__": {"ok": True}}

        def _result_for_exception(self, exc):
            return {"__mcd_error__": str(exc)}

    for hook in drop:
        delattr(FakeService, hook)

    modules = {
        "apollo.agent.logging_utils": {"LoggingUtils": lambda: None},
        "apollo.common": {},
        "apollo.common.agent": {},
        "apollo.common.agent.serde": {
            "decode_dictionary": lambda d: {**d, "decoded": 1}
        },
        "apollo.egress": {},
        "apollo.egress.agent": {},
        "apollo.egress.agent.config": {},
        "apollo.egress.agent.config.config_manager": {
            "ConfigurationManager": lambda persistence: None
        },
        "apollo.egress.agent.config.local_config": {"LocalConfig": lambda prefix: None},
        "hermes": {},
        "hermes.agent": {},
        "hermes.agent.custom_build": {
            "apply_custom_build_selection": lambda: calls.setdefault("selection", True)
        },
        "hermes.agent.service": {},
        "hermes.agent.service.on_prem_service": {"OnPremService": FakeService},
    }
    for name, attrs in modules.items():
        module = types.ModuleType(name)
        module.__dict__.update(attrs)
        module.__spec__ = importlib.machinery.ModuleSpec(name, None)
        monkeypatch.setitem(sys.modules, name, module)
    monkeypatch.delenv("MCD_IN_PROCESS_LOGS_ENABLED", raising=False)
    spec = importlib.util.spec_from_file_location("harness_in_container", IN_CONTAINER)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module, calls


def _call(app, method: str, path: str, body: dict | None = None):
    data = json.dumps(body).encode() if body is not None else b""
    started = {}

    def start_response(status, headers):
        started["status"] = status

    environ = {
        "REQUEST_METHOD": method,
        "PATH_INFO": path,
        "CONTENT_LENGTH": str(len(data)),
        "wsgi.input": io.BytesIO(data),
    }
    body = json.loads(b"".join(app(environ, start_response)))
    return body, started["status"]


def test_egress_app_answers_as_the_egress_service(monkeypatch, tmp_path):
    module, calls = _in_container(monkeypatch, tmp_path)
    app = module.egress_app()
    assert calls["selection"] and calls["built"]
    # log shipping to Monte Carlo is off: the service is built, never started
    assert os.environ["MCD_IN_PROCESS_LOGS_ENABLED"] == "false"

    body, status = _call(app, "GET", "/api/v1/test/health")
    assert status.startswith("200") and body["version"] == "0.0.0-test"

    request = {
        "credentials": {"connect_args": {"password": "fake"}},
        "operation": {"x": 1},
    }
    body, status = _call(app, "POST", "/api/v1/agent/execute/postgres/x", request)
    assert status.startswith("200") and body == {"__mcd_result__": {"ok": True}}
    assert calls["event"] == {
        "path": "/api/v1/agent/execute/postgres/x",
        "credentials": request["credentials"],
        "operation": request["operation"],
        "decoded": 1,
    }

    body, status = _call(app, "POST", "/api/v1/agent/execute/boom/x", {})
    assert status.startswith("200") and body == {"__mcd_error__": "boom"}

    body, status = _call(app, "GET", "/api/v1/agent/execute/postgres/x")
    assert status.startswith("404")


def test_layout_and_manifest_are_found_in_the_installed_package(monkeypatch, tmp_path):
    module, _ = _in_container(monkeypatch, tmp_path)
    monkeypatch.chdir(tmp_path)  # a workdir without the agent, as in the egress image
    found = module.layout()
    assert found["package_root"] == str(ROOT)
    marker = ROOT / "apollo" / "agent" / "custom_build"  # none, unless built here
    assert found["marker"] == (marker.read_text() if marker.exists() else None)
    assert found["egress"] is True  # the stand-in hermes package
    assert module._installed(module.MANIFEST_PATH) == str(
        ROOT / "apollo" / "integrations" / "integrations.toml"
    )
    assert module.info()["integrations"]


def test_egress_layout_probe_that_fails_to_run_is_a_reason_not_a_crash(monkeypatch):
    def run(self, *args, **kwargs):
        raise harness.DockerError("docker run timed out after 120s")

    monkeypatch.setattr(harness.Docker, "run", run)
    out = harness.Output(harness.Redactor(), io.StringIO(), io.StringIO(), False)
    reason = harness.register_egress_target(harness.Docker(out), "my-agent:egress")
    assert reason and "timed out" in reason


@pytest.mark.parametrize(
    "hook", ["_internal_execute_agent_operation", "_result_for_exception"]
)
def test_egress_service_without_a_hook_fails_to_start_naming_it(
    monkeypatch, tmp_path, hook
):
    """A renamed hook in the egress agent fails agent.health in the harness's words, instead of
    every connection failing with "other error"."""
    module, _ = _in_container(monkeypatch, tmp_path, drop=(hook,))
    with pytest.raises(module.HarnessStartError, match=hook):
        module.egress_app()

    # what the harness reads once serve() has recorded that failure
    failed = tmp_path / "failed"
    failed.write_text(f"the egress agent's service has no {hook}")
    monkeypatch.setattr(module, "FAILED_FILE", str(failed))
    monkeypatch.setattr(module, "PORT", 9)  # nothing listens there
    monkeypatch.setattr(sys, "stdin", io.StringIO(json.dumps({"path": "/x"})))
    error = module.request()["error"]
    assert error.startswith("the agent failed to start: ")
    assert hook in error


def test_egress_target_on_another_image_says_so_before_any_image_check(tmp_path):
    proc, calls = run_harness(
        tmp_path, "--image", "x", "--target", "egress", "--json", "r.json"
    )
    checks = {
        c["id"]: c for c in json.loads((tmp_path / "r.json").read_text())["checks"]
    }
    assert proc.returncode == 1
    assert checks["image"]["status"] == "fail"
    assert "not an egress agent image" in checks["image"]["summary"]
    assert not any(
        k.startswith("image.") for k in checks
    )  # no passing image.health line
