"""Tests for scripts/image_checks/check_image.py and in_image.py (no Docker needed)."""

import importlib.util
import json
import subprocess
import sys
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SCRIPTS = ROOT / "scripts" / "image_checks"
if not SCRIPTS.is_dir():
    # The `tests` Docker stages copy tests/ but not scripts/; run-linter runs these.
    pytest.skip("scripts/image_checks is not in this checkout", allow_module_level=True)


def _load(name):
    spec = importlib.util.spec_from_file_location(
        f"image_checks_{name}", SCRIPTS / f"{name}.py"
    )
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


check_image = _load("check_image")
in_image = _load("in_image")


def _probe(request):
    """Run in_image.py the way check_image does: source via -c, request as argv[1]."""
    proc = subprocess.run(
        [sys.executable, "-c", check_image.PROBE_SOURCE, json.dumps(request)],
        capture_output=True,
        text=True,
        timeout=120,
    )
    return check_image.parse_result(proc.stdout)


# -- output format ---------------------------------------------------------------------


def test_failure_line_names_check_subject_and_image(capsys):
    report = check_image.Report("lambda")
    report.fail(
        "pyodbc import failed",
        "ImportError: libodbc.so.2: cannot open shared object file",
    )
    out = capsys.readouterr().out.splitlines()
    assert out[0] == "IMAGE CHECK FAILED: pyodbc import failed in the lambda image"
    assert out[1] == "    ImportError: libodbc.so.2: cannot open shared object file"


def test_summary(capsys):
    report = check_image.Report("azure")
    assert check_image.summarize(report) == 0
    report.fail("function_app import failed")
    assert check_image.summarize(report) == 1
    assert (
        "  - function_app import failed in the azure image" in capsys.readouterr().out
    )


def test_indent_truncates_long_detail():
    text = "\n".join(str(i) for i in range(100))
    lines = check_image.indent(text, limit=5).splitlines()
    assert lines[:5] == ["    0", "    1", "    2", "    3", "    4"]
    assert lines[5] == "    ... (95 more lines)"


def test_parse_result_ignores_log_noise():
    stdout = (
        f"some log\n{check_image.RESULT_MARKER}" + json.dumps({"a": 1}) + "\nlate log\n"
    )
    assert check_image.parse_result(stdout) == {"a": 1}
    assert check_image.parse_result("nothing here") is None


def test_markers_match():
    assert check_image.RESULT_MARKER == in_image.RESULT_MARKER


# -- arguments -------------------------------------------------------------------------


def test_parse_args_defaults_to_all_checks():
    args = check_image.parse_args(["--target", "generic"])
    assert args.checks == list(check_image.ALL_CHECKS)


def test_parse_args_rejects_unknown_check_and_target():
    with pytest.raises(SystemExit):
        check_image.parse_args(["--target", "generic", "--checks", "imports,bogus"])
    with pytest.raises(SystemExit):
        check_image.parse_args(["--target", "windows"])


def test_branch_targets_have_profiles():
    for target in ("generic", "cloudrun", "lambda", "azure", "aws_proxied"):
        assert target in check_image.TARGETS
    # aws_proxied isn't built on branches, so the generic image covers its entry module
    assert "apollo.interfaces.aws.main" in check_image.TARGETS["generic"].entry_modules


# -- checks against a fake docker ------------------------------------------------------


class FakeChecker(check_image.Checker):
    def __init__(self, target, result, expected_version="1.2.3,45", selection=None):
        super().__init__(target, f"apollo-check:{target}", expected_version)
        self.result = result
        self.selection = selection
        self.requests = []

    def image_selection(self):
        return self.selection

    def probe(self, request, timeout=600):
        self.requests.append(request)
        return self.result, "raw container output"


def test_import_failures_are_reported_per_module(capsys):
    checker = FakeChecker(
        "lambda",
        {
            "imports": [
                {"name": "oracledb", "ok": True},
                {"name": "pyodbc", "ok": False, "error": "ImportError: libodbc.so.2"},
            ],
            "probes": [
                {"name": "oracledb thick mode", "ok": False, "error": "DPI-1047"}
            ],
        },
    )
    checker.check_imports()
    out = capsys.readouterr().out
    assert "IMAGE CHECK FAILED: pyodbc import failed in the lambda image" in out
    assert (
        "IMAGE CHECK FAILED: oracledb thick mode failed to load in the lambda image"
        in out
    )
    assert len(checker.report.failures) == 2
    modules = checker.requests[0]["modules"]
    assert (
        "pyodbc" in modules and "apollo.interfaces.lambda_function.handler" in modules
    )


def test_import_check_that_cannot_run_is_a_failure():
    checker = FakeChecker("azure", None)
    checker.check_imports()
    assert checker.report.failures[0].headline.startswith("import check could not run")
    assert "raw container output" in checker.report.failures[0].detail


def test_ldd_ignores_only_listed_pairs(capsys):
    checker = FakeChecker(
        "generic",
        {
            "scanned": 3,
            "tool": "/usr/bin/ldd",
            "missing": [
                {
                    "file": "/usr/local/lib/python3.13/lib-dynload/_tkinter.cpython-313.so",
                    "libs": ["libtcl8.6.so", "libtk8.6.so"],
                },
                {
                    "file": "/app/.venv/x/pyodbc.so",
                    "libs": ["libodbc.so.2", "libtcl8.6.so"],
                },
            ],
        },
    )
    checker.check_ldd()
    headlines = [f.headline for f in checker.report.failures]
    assert headlines == [
        "libodbc.so.2 not found for /app/.venv/x/pyodbc.so (ldd) in the generic image",
        "libtcl8.6.so not found for /app/.venv/x/pyodbc.so (ldd) in the generic image",
    ]


@pytest.mark.parametrize(
    "result,expected",
    [
        ({"status": 200, "version": "1.2.3", "build": "45"}, None),
        (
            {"status": 200, "version": "1.2.2", "build": "45"},
            "health reported the wrong version",
        ),
        ({"status": None, "error": "no healthy response"}, "health check failed"),
        ({"fatal": "ImportError: x"}, "health check failed"),
        (None, "health check failed"),
    ],
)
def test_health_result(result, expected):
    checker = FakeChecker("generic", None)
    checker._check_health_result("generic entrypoint", result, "logs")
    if expected is None:
        assert checker.report.failures == []
    else:
        assert expected in checker.report.failures[0].headline


def test_cloudrun_gets_placeholder_gcp_credentials():
    checker = check_image.Checker("cloudrun", "img", None)
    mount = checker._mounts[1]
    host_path = mount.split(":")[0]
    assert mount.endswith(f":{check_image.GCP_CREDENTIALS_PATH}:ro")
    assert json.loads(Path(host_path).read_text())["type"] == "authorized_user"
    assert "--network" in checker.run_args() and "none" in checker.run_args()


# -- in_image.py, run with this interpreter --------------------------------------------


def test_probe_imports_reports_errors():
    result = _probe({"mode": "imports", "modules": ["json", "no_such_module_xyz"]})
    assert result["imports"][0] == {"name": "json", "ok": True}
    assert result["imports"][1]["ok"] is False
    assert "ModuleNotFoundError" in result["imports"][1]["error"]


def test_probe_unknown_mode_is_fatal_not_a_crash():
    result = _probe({"mode": "nope"})
    assert "KeyError" in result["fatal"]


@pytest.mark.parametrize(
    "name,expected",
    [
        ("a.so", True),
        ("libx.so.2", True),
        ("libx.so.2.1", True),
        ("x.py", False),
        ("so.txt", False),
    ],
)
def test_is_shared_object(name, expected):
    assert in_image._is_shared_object(name) is expected


def test_http_health_returns_only_version_and_build():
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            body = json.dumps(
                {"version": "1.2.3", "build": "45", "env": {"SECRET": "x"}}
            ).encode()
            self.send_response(200)
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    server = HTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        url = f"http://127.0.0.1:{server.server_port}/api/v1/test/health"
        result = in_image.run_http_health({"url": url, "timeout": 10})
    finally:
        server.shutdown()
    assert result == {"status": 200, "version": "1.2.3", "build": "45"}


def test_http_health_times_out_readably():
    result = in_image.run_http_health(
        {"url": "http://127.0.0.1:9/health", "timeout": 1}
    )
    assert result["status"] is None
    assert "no healthy response within 1s" in result["error"]


def test_unexpected_exception_is_reported_and_later_checks_still_run(
    monkeypatch, capsys
):
    checker = check_image.Checker("generic", "img", None)
    ran = []

    def crash():
        raise KeyError("imports")

    monkeypatch.setattr(checker, "check_imports", crash)
    monkeypatch.setattr(checker, "check_ldd", lambda: ran.append("ldd"))
    report = checker.run(["imports", "ldd"])
    assert [f.headline for f in report.failures] == [
        "imports check crashed in the generic image"
    ]
    assert ran == ["ldd"]


def test_azurite_connection_string_points_at_the_sidecar():
    cs = check_image.azurite_connection_string("azurite-x")
    assert "BlobEndpoint=http://azurite-x:10000/devstoreaccount1;" in cs
    assert "QueueEndpoint=http://azurite-x:10001/devstoreaccount1;" in cs
    assert "TableEndpoint=http://azurite-x:10002/devstoreaccount1;" in cs


def test_azure_host_check_wires_storage_key_and_cleans_up(monkeypatch):
    calls = []

    def fake_docker(*args, timeout=600, check=True):
        calls.append(args)
        stdout = "cid\n"
        if args[0] == "exec":
            body = {"status": 200, "version": "1.2.3", "build": "45"}
            stdout = check_image.RESULT_MARKER + json.dumps(body) + "\n"
        return subprocess.CompletedProcess(args, 0, stdout, "")

    monkeypatch.setattr(check_image, "docker", fake_docker)
    checker = check_image.Checker("azure", "img", "1.2.3,45")
    checker._check_azure_host()
    assert checker.report.failures == []
    network = calls[0][2]
    assert calls[0][:2] == ("network", "create")
    host_run = next(c for c in calls if c[0] == "run" and "img" in c)
    assert (
        f"AzureWebJobsStorage={check_image.azurite_connection_string(calls[1][4])}"
        in host_run
    )
    assert any(
        a.endswith(":/azure-functions-host/Secrets/host.json:ro") for a in host_run
    )
    exec_call = next(c for c in calls if c[0] == "exec")
    request = json.loads(exec_call[-1])
    assert request["headers"] == {"x-functions-key": check_image.AZURE_FUNCTION_KEY}
    assert calls[-1] == ("network", "rm", network)
    assert ("rm", "-f", calls[1][4]) in calls


# -- integration manifest and selections -----------------------------------------------

# The imports the checks made before the manifest existed: `all` must still make exactly these.
PRE_MANIFEST_IMPORTS = {
    "oracledb", "pyodbc", "ibm_db", "ibm_db_dbi", "teradatasql", "psycopg2",
    "snowflake.connector", "hdbcli.dbapi", "duckdb", "pymysql", "clickhouse_connect.dbapi",
    "databricks.sql", "impala.dbapi", "trino.dbapi", "prestodb",
    "salesforcecdpconnector.connection", "pyarrow", "pyarrow.flight", "pandas", "numpy",
    "cryptography.hazmat.bindings._rust", "lxml.etree", "orjson", "grpc", "google_crc32c",
    "lz4.frame", "zstandard", "Crypto.Cipher.AES", "bitarray", "pydantic_core", "git",
}  # fmt: skip


def test_all_selection_checks_what_the_checks_checked_before_the_manifest():
    plan = check_image.import_plan(None, ("entry.module",))
    assert set(plan.modules) == PRE_MANIFEST_IMPORTS | {"entry.module"}
    assert len(plan.modules) == len(PRE_MANIFEST_IMPORTS) + 1
    assert set(plan.probes) == set(in_image.PROBES)
    assert not plan.absent_modules and not plan.absent_probes


def test_manifest_requirements_files_match_requirements_dir():
    manifest = check_image.tomllib.loads(check_image.MANIFEST_PATH.read_text())
    listed = {
        name: entry["requirements"]
        for name, entry in manifest.items()
        if "requirements" in entry
    }
    on_disk = {
        p.stem: f"requirements/{p.name}" for p in (ROOT / "requirements").glob("*.in")
    }
    assert listed == on_disk


def test_manifest_rejects_an_import_with_two_owners(tmp_path):
    path = tmp_path / "integrations.toml"
    path.write_text('[core]\nimports = ["a"]\n[x]\nimports = ["a"]\n')
    with pytest.raises(ValueError, match="'a' is listed under both core and x"):
        check_image.load_manifest(path)


def test_manifest_needs_core(tmp_path):
    path = tmp_path / "integrations.toml"
    path.write_text('[x]\nimports = ["a"]\n')
    with pytest.raises(ValueError, match=r"no \[core\]"):
        check_image.load_manifest(path)


@pytest.mark.parametrize("value", [None, "", "all", " all "])
def test_selection_all(value):
    assert check_image.parse_selection(value) is None


def test_selection_names():
    assert check_image.parse_selection("snowflake, oracle") == ["snowflake", "oracle"]


@pytest.mark.parametrize("value", ["snowflak", "core", "snowflake,nope"])
def test_selection_rejects_unknown_names(value):
    with pytest.raises(ValueError, match="manifest doesn't have"):
        check_image.parse_selection(value)


def test_selection_plan_splits_shipped_and_left_out():
    plan = check_image.import_plan(["snowflake"], ("entry.module",))
    assert plan.modules == [
        "cryptography.hazmat.bindings._rust",
        "pydantic_core",
        "snowflake.connector",
        "entry.module",
    ]
    assert plan.probes == []
    assert plan.absent_modules["oracledb"] == "oracle"
    assert plan.absent_probes == {
        "oracledb thick mode": "oracle",
        "SQL Server ODBC driver": "sql-server",
    }
    assert set(plan.modules[:-1]) | set(plan.absent_modules) == PRE_MANIFEST_IMPORTS


def _imports_result(present_ok, absent_errors):
    return {
        "imports": [{"name": n, "ok": ok, **({} if ok else {"error": "ImportError: x"})}
                    for n, ok in present_ok]
        + [{"name": n, "ok": e is None, **({} if e is None else {"error": e})}
           for n, e in absent_errors],
        "probes": [],
    }  # fmt: skip


def test_selected_image_passes_when_left_out_modules_are_missing(capsys):
    missing = "ModuleNotFoundError: No module named 'x'"
    checker = FakeChecker(
        "lambda",
        _imports_result(
            [("snowflake.connector", True)],
            [("oracledb", missing), ("oracledb thick mode", missing)],
        ),
        selection="snowflake",
    )
    checker.check_imports()
    assert checker.report.failures == []
    request = checker.requests[0]
    assert (
        "oracledb" in request["modules"] and "snowflake.connector" in request["modules"]
    )
    assert request["probes"] == ["oracledb thick mode", "SQL Server ODBC driver"]
    assert "MCD_INTEGRATIONS=snowflake" in capsys.readouterr().out


def test_selected_image_fails_when_a_left_out_module_is_there():
    checker = FakeChecker(
        "lambda",
        _imports_result([], [("pyodbc", None), ("duckdb", "ImportError: libfoo.so")]),
        selection="snowflake",
    )
    checker.check_imports()
    headlines = [f.headline for f in checker.report.failures]
    assert headlines == [
        "pyodbc (sql-server) is not absent although MCD_INTEGRATIONS=snowflake leaves it "
        "out in the lambda image",
        "duckdb (motherduck) is not absent although MCD_INTEGRATIONS=snowflake leaves it "
        "out in the lambda image",
    ]


def test_selected_image_fails_when_a_selected_module_does_not_import():
    checker = FakeChecker(
        "lambda",
        _imports_result([("snowflake.connector", False)], []),
        selection="snowflake",
    )
    checker.check_imports()
    assert [f.headline for f in checker.report.failures] == [
        "snowflake.connector import failed in the lambda image"
    ]


def test_invalid_selection_fails_without_probing():
    checker = FakeChecker("lambda", None, selection="snowflak")
    checker.check_imports()
    assert checker.report.failures[0].headline.startswith(
        "integration selection is not valid"
    )
    assert checker.requests == []


@pytest.mark.parametrize(
    "env,expected",
    [
        ('["PATH=/usr/bin","MCD_INTEGRATIONS=snowflake"]', "snowflake"),
        ('["PATH=/usr/bin"]', None),
        ("null", None),
    ],
)
def test_image_selection_reads_the_image_env(monkeypatch, env, expected):
    calls = []

    def fake_docker(*args, **kwargs):
        calls.append(args)
        return subprocess.CompletedProcess(args, 0, stdout=env + "\n", stderr="")

    monkeypatch.setattr(check_image, "docker", fake_docker)
    checker = check_image.Checker("lambda", "apollo-check:lambda", None)
    assert checker.image_selection() == expected
    assert calls[0][:2] == ("image", "inspect")
