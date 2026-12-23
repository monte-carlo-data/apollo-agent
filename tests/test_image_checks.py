"""Tests for scripts/image_checks/check_image.py and in_image.py (no Docker needed)."""

import importlib.util
import json
import ssl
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
    args = check_image.parse_args(["--target", "proxied"])
    assert args.checks == list(check_image.ALL_CHECKS)


def test_parse_args_rejects_unknown_check_and_target():
    with pytest.raises(SystemExit):
        check_image.parse_args(["--target", "proxied", "--checks", "imports,bogus"])
    with pytest.raises(SystemExit):
        check_image.parse_args(["--target", "windows"])


def test_branch_targets_have_profiles():
    for target in ("proxied", "cloudrun", "lambda", "azure", "aws_proxied"):
        assert target in check_image.TARGETS
    # aws_proxied isn't built on branches, so the proxied image covers its entry module
    assert "apollo.interfaces.aws.main" in check_image.TARGETS["proxied"].entry_modules


def test_generic_is_still_accepted_as_the_old_name_of_proxied():
    # `generic` was the proxied target's name until it was renamed; scripts may still pass it.
    assert "generic" not in check_image.TARGETS
    assert check_image.parse_args(["--target", "generic"]).target == "proxied"
    assert check_image.parse_args(["--target", "proxied"]).target == "proxied"
    assert check_image.canonical_target("generic") == "proxied"
    assert check_image.canonical_target("lambda") == "lambda"
    # The default image name keeps the name given.
    assert check_image.parse_args(["--target", "generic"]).target_name == "generic"


# -- checks against a fake docker ------------------------------------------------------


class FakeChecker(check_image.Checker):
    def __init__(self, target, result, expected_version="1.2.3,45"):
        super().__init__(target, f"apollo-check:{target}", expected_version)
        self.result = result
        self.requests = []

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
    modules = checker.requests[-1]["modules"]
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
        "proxied",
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
        "libodbc.so.2 not found for /app/.venv/x/pyodbc.so (ldd) in the proxied image",
        "libtcl8.6.so not found for /app/.venv/x/pyodbc.so (ldd) in the proxied image",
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
    checker = FakeChecker("proxied", None)
    checker._check_health_result("proxied entrypoint", result, "logs")
    if expected is None:
        assert checker.report.failures == []
    else:
        assert expected in checker.report.failures[0].headline


TLS_OK = {"ssl.create_default_context": "ok", "urllib3 create_urllib3_context": "ok"}
TLS_REFUSED = {
    "ssl.create_default_context": "SSLError: [SSL: SSLV3_ALERT_HANDSHAKE_FAILURE]",
    "urllib3 create_urllib3_context": "SSLError: [SSL: SSLV3_ALERT_HANDSHAKE_FAILURE]",
}
TLS_RETRIED = {
    "ssl.create_default_context": "2 ClientHellos: ... (HelloRetryRequest)",
    "urllib3 create_urllib3_context": "2 ClientHellos: ... (HelloRetryRequest)",
}


def test_tls_checks_default_and_opt_in_configs(capsys):
    result = {
        "openssl": "OpenSSL 3.5.8",
        "control": TLS_REFUSED,
        "retry": TLS_RETRIED,
        "clients": {"": TLS_OK, "/var/task/openssl_tls1.cnf": TLS_OK},
    }
    checker = FakeChecker("lambda", result)
    checker.check_tls()
    assert checker.report.failures == []
    assert checker.requests == [
        {"mode": "tls", "client_confs": ["", "/var/task/openssl_tls1.cnf"]}
    ]
    assert "X25519MLKEM768 handshake ok for 2" in capsys.readouterr().out


def test_tls_reports_each_client_that_fails_the_handshake():
    result = {
        "openssl": "OpenSSL 3.5.8",
        "control": TLS_REFUSED,
        "retry": TLS_RETRIED,
        "clients": {
            "": TLS_REFUSED,
            "/var/task/openssl_tls1.cnf": {
                **TLS_OK,
                "urllib3 create_urllib3_context": "SSLError: ERROR_IN_SYSTEM_DEFAULT_CONFIG",
            },
        },
    }
    checker = FakeChecker("lambda", result)
    checker.check_tls()
    assert [f.headline for f in checker.report.failures] == [
        "ssl.create_default_context with the default OpenSSL config fails the"
        " X25519MLKEM768-only handshake in the lambda image",
        "urllib3 create_urllib3_context with the default OpenSSL config fails the"
        " X25519MLKEM768-only handshake in the lambda image",
        "urllib3 create_urllib3_context with OPENSSL_CONF=/var/task/openssl_tls1.cnf fails"
        " the X25519MLKEM768-only handshake in the lambda image",
    ]


@pytest.mark.parametrize(
    "control",
    [
        TLS_OK,
        {**TLS_REFUSED, "urllib3 create_urllib3_context": "ok"},
        {"client": "Traceback ... ModuleNotFoundError"},
        {
            "ssl.create_default_context": "SSLError: ERROR_IN_SYSTEM_DEFAULT_CONFIG",
            "urllib3 create_urllib3_context": "SSLError: ERROR_IN_SYSTEM_DEFAULT_CONFIG",
        },
        {},
    ],
)
def test_tls_is_not_valid_unless_the_server_refuses_the_control(control):
    result = {
        "openssl": "x",
        "control": control,
        "retry": TLS_RETRIED,
        "clients": {"": TLS_OK},
    }
    checker = FakeChecker("proxied", result)
    checker.check_tls()
    assert checker.report.failures[0].headline.startswith("tls check is not valid")


@pytest.mark.parametrize(
    "retry",
    [
        TLS_OK,
        {**TLS_RETRIED, "urllib3 create_urllib3_context": "ok"},
        {
            "ssl.create_default_context": "no ClientHello seen: ssl._msg_callback did not run"
        },
        {"client": "Traceback ..."},
        {},
        None,
    ],
)
def test_tls_is_not_valid_unless_the_no_key_share_client_is_retried(retry):
    result = {"openssl": "x", "control": TLS_REFUSED, "clients": {"": TLS_OK}}
    if retry is not None:
        result["retry"] = retry
    checker = FakeChecker("lambda", result)
    checker.check_tls()
    assert [f.headline for f in checker.report.failures] == [
        "tls check is not valid: a client with no X25519MLKEM768 key share was not"
        " reported as a HelloRetryRequest in the lambda image"
    ]


@pytest.mark.parametrize(
    "result", [None, {"fatal": "ModuleNotFoundError: cryptography"}]
)
def test_tls_check_that_cannot_run_is_a_failure(result):
    checker = FakeChecker("cloudrun", result)
    checker.check_tls()
    assert checker.report.failures[0].headline.startswith("tls check could not run")


def test_tls_is_skipped_only_where_a_reason_is_given(capsys):
    checker = FakeChecker("azure", None)
    checker.check_tls()
    assert checker.report.failures == [] and checker.requests == []
    assert "skip: tls (" in capsys.readouterr().out
    assert [
        name for name, target in check_image.TARGETS.items() if target.no_post_quantum
    ] == ["azure"]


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


@pytest.mark.skipif(
    ssl.OPENSSL_VERSION_INFO < (3, 5)
    or importlib.util.find_spec("cryptography") is None
    or importlib.util.find_spec("urllib3") is None,
    reason="needs OpenSSL 3.5 (ML-KEM), cryptography and urllib3",
)
def test_probe_tls_handshakes_with_the_mlkem_only_server():
    result = _probe({"mode": "tls", "client_confs": [""]})
    assert result is not None and "fatal" not in result, result
    assert all("HANDSHAKE_FAILURE" in v for v in result["control"].values())
    assert set(result["retry"]) == set(TLS_OK)
    assert all("HelloRetryRequest" in v for v in result["retry"].values()), result
    assert result["clients"][""] == TLS_OK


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
    checker = check_image.Checker("proxied", "img", None)
    ran = []

    def crash():
        raise KeyError("imports")

    monkeypatch.setattr(checker, "check_imports", crash)
    monkeypatch.setattr(checker, "check_ldd", lambda: ran.append("ldd"))
    report = checker.run(["imports", "ldd"])
    assert [f.headline for f in report.failures] == [
        "imports check crashed in the proxied image"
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
