"""scripts/harness/validate_with_monte_carlo.py, the customer test harness (stage 2).

Runs the harness in-process against a fake Monte Carlo API v2 (a local HTTP server) and a fake
docker CLI. Every key, token and password here is obviously fake and built at run time.
"""

import importlib.util
import io
import json
import re
import ssl
import sys
import tarfile
import threading
import urllib.error
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
HARNESS = ROOT / "scripts" / "harness" / "validate_with_monte_carlo.py"
if not HARNESS.exists():
    # The `tests` Docker stages copy tests/ but not scripts/; run-linter runs these.
    pytest.skip("scripts/ is not in this checkout", allow_module_level=True)

spec = importlib.util.spec_from_file_location("validate_with_monte_carlo", HARNESS)
assert spec and spec.loader
harness = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = harness
spec.loader.exec_module(harness)
mc = harness.mc

KEY_ID = "fake-key-id"
API_SECRET = "fake-" + "api-secret-" + "not-real-1"
AGENT_TOKEN = "fake-" + "agent-token-" + "not-real-2"
DB_PASSWORD = "fake-" + "db-password-" + "not-real-3"
SECRETS = (API_SECRET, AGENT_TOKEN, DB_PASSWORD)

DEPLOYMENT = "aaaaaaaa-0000-4000-8000-000000000001"
AGENT = "bbbbbbbb-0000-4000-8000-000000000002"
CREDENTIAL = "cred-1"
CONN_PG = "cccccccc-0000-4000-8000-000000000003"
CONN_SF = "cccccccc-0000-4000-8000-000000000004"
PROD_DEPLOYMENT = "dddddddd-0000-4000-8000-000000000005"
REFUSAL = (
    "This agent image was built without snowflake, so it cannot serve connection type"
    " snowflake."
)


def validation(name, errors=None, warnings=None):
    return {
        "name": name,
        "status": "completed",
        "passed": not errors,
        "errors": errors or [],
        "warnings": warnings or [],
    }


def run_payload(run_id, validations):
    return {"id": run_id, "status": "completed", "validations": validations}


class FakeApi:
    """A fake API v2: scripted answers, every request recorded."""

    def __init__(self):
        self.requests = []
        self.lock = threading.Lock()
        self.deployments = [{"id": PROD_DEPLOYMENT, "type": "COLLECTION_AGENT"}]
        self.create_deployment = (201, {"id": DEPLOYMENT})
        # None: the POST creates the deployment when it answers 2xx; True: also when it
        # answers an error (created, but the answer was lost or broken).
        self.create_creates = None
        self.created = []  # deployments the POSTs created, with their names
        self.token_answer = None  # None: a full token
        self.token_creates = None
        self.tokens = []
        self.redirect = None  # a URL every POST /deployments is redirected to
        self.create_rejections = []  # answered first, creating nothing (429, 503)
        self.late_create = 0  # the deployment shows up only after this many lists
        self.pending = []
        self.ignore_token_filter = False
        self.validate_seen = threading.Event()
        self.rejection_creates = False  # a proxy's 503 after the backend created it
        self.rejection_id = DEPLOYMENT  # the id of what that rejected attempt created
        self.token_rejections = []
        self.token_rejection_creates = False
        # Always listed: an agent of another deployment that teardown must never delete.
        self.other_agents = [
            {
                "id": "ffffffff-0000-4000-8000-0000000000aa",
                "deployment_id": PROD_DEPLOYMENT,
            }
        ]
        self.register_503 = 0
        self.register_answer = (201, {"id": AGENT})
        self.runs = {}  # validate path -> run payload, or an int status
        self.agent = {
            "id": AGENT,
            "deployment_id": DEPLOYMENT,
            "image_version": "1.2.3",
            "image_build": "456",
            "custom_build": True,
            "custom_build_integrations": ["postgres"],
            "enabled": True,
        }
        self.connections = []
        self.health = {"version": "1.2.3", "build": "456"}
        self.delete_deployment_409 = 0
        self.registered = False

    def answer(self, method, path, body):
        if path == "/graphql":
            returned = {**self.health, "platform_info": {"image": "x:1"}}
            return 200, {
                "data": {
                    "testAgentReachability": {
                        "success": True,
                        "additionalData": {"returnedData": returned},
                    }
                }
            }
        path = path.removeprefix("/api/v2/")
        if (method, path) == ("GET", "deployments"):
            listed = self.deployments + self.created
            if self.pending:
                if self.late_create:
                    self.late_create -= 1
                else:
                    self.created += self.pending
                    self.pending = []
            return 200, listed
        if (method, path) == ("POST", "deployments"):
            if self.create_rejections:
                if self.rejection_creates and not self.created:
                    self.created.append(
                        {"id": self.rejection_id, "name": body["name"], "type": "X"}
                    )
                return self.create_rejections.pop(0)
            status, payload = self.create_deployment
            creates = self.create_creates
            if creates if creates is not None else 200 <= status < 300:
                deployment = {
                    "id": DEPLOYMENT,
                    "name": body["name"],
                    "type": "COLLECTION_AGENT",
                }
                (self.pending if self.late_create else self.created).append(deployment)
            return status, payload
        if method == "DELETE" and path.startswith("deployments/"):
            gone = path.partition("/")[2]
            if gone not in {d["id"] for d in self.created} | {DEPLOYMENT}:
                return 404, {"code": "not_found"}
            if self.delete_deployment_409:
                self.delete_deployment_409 -= 1
                return 409, {"code": "deployment_in_use"}
            self.created = [d for d in self.created if d["id"] != gone]
            return 204, None
        if (method, path) == (
            "POST",
            "collection-agents/generic/credentials/token",
        ) and self.token_rejections:
            if self.token_rejection_creates and not self.tokens:
                self.tokens.append(
                    {
                        "id": "cred-0",
                        "type": "TOKEN",
                        "deployment_id": body["deployment_id"],
                    }
                )
            return self.token_rejections.pop(0)
        if (method, path) == ("POST", "collection-agents/generic/credentials/token"):
            status, payload = self.token_answer or (
                201,
                {"id": CREDENTIAL, "mcd_id": "fake-mcd-id", "mcd_token": AGENT_TOKEN},
            )
            creates = self.token_creates
            if creates if creates is not None else 200 <= status < 300:
                self.tokens.append(
                    {
                        "id": CREDENTIAL,
                        "type": "TOKEN",
                        "deployment_id": body["deployment_id"],
                    }
                )
            return status, payload
        if method == "GET" and path.startswith(
            "collection-agents/generic/credentials?"
        ):
            wanted = path.partition("deployment_id=")[2]
            if self.ignore_token_filter:
                return 200, self.tokens
            return 200, [t for t in self.tokens if t["deployment_id"] == wanted]
        if method == "DELETE" and path.startswith(
            "collection-agents/generic/credentials/token/"
        ):
            gone = path.rpartition("/")[2]
            self.tokens = [t for t in self.tokens if t["id"] != gone]
            return 204, None
        if (method, path) == ("POST", "collection-agents/generic"):
            if self.register_503:
                self.register_503 -= 1
                return 503, {"code": "service_unavailable"}
            status, payload = self.register_answer
            self.registered = status == 201
            return status, payload
        if (method, path) == ("GET", "collection-agents"):
            return 200, self.other_agents + ([self.agent] if self.registered else [])
        if (method, path) == ("GET", f"collection-agents/{AGENT}"):
            return 200, self.agent
        if (method, path) == ("DELETE", f"collection-agents/{AGENT}"):
            return 204, None
        if method == "GET" and path.startswith("connections?"):
            return 200, {"items": self.connections, "next_cursor": None}
        if method == "DELETE" and path.startswith("connections/"):
            return 204, None
        if method == "GET" and path.startswith("validations/"):
            return 200, {"id": path.partition("/")[2], "status": "running"}
        if method == "POST" and path in self.runs:
            self.validate_seen.set()
            run = self.runs[path]
            return (run, {"code": "x"}) if isinstance(run, int) else (202, run)
        return 404, {"code": "not_found"}


@pytest.fixture
def api():
    fake = FakeApi()

    class Handler(BaseHTTPRequestHandler):
        def _handle(self):
            length = int(self.headers.get("Content-Length") or 0)
            raw = self.rfile.read(length) if length else b""
            body = json.loads(raw) if raw else None
            with fake.lock:
                fake.requests.append(
                    {
                        "method": self.command,
                        "path": self.path,
                        "headers": dict(self.headers.items()),
                        "body": body,
                    }
                )
                status, payload = fake.answer(self.command, self.path, body)
            if fake.redirect and (self.command, self.path) == (
                "POST",
                "/api/v2/deployments",
            ):
                self.send_response(302)
                self.send_header("Location", fake.redirect)
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            data = b"" if payload is None else json.dumps(payload).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        do_GET = do_POST = do_DELETE = _handle

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(
        target=server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True
    )
    thread.start()
    fake.url = f"http://127.0.0.1:{server.server_address[1]}"
    yield fake
    server.shutdown()


class FakeDocker:
    def __init__(self):
        self.calls = []  # (args, stdin)
        self.fail = {}  # subcommand -> (code, stderr)
        self.running = True
        self.platform = "linux/amd64"

    def __call__(self, args, stdin=None, timeout=300):
        self.calls.append((list(args), stdin))
        if args[0] in self.fail:
            code, message = self.fail[args[0]]
            return code, "", message
        if args[0] == "image":
            return 0, f"{self.platform}\n", ""
        if args[0] == "inspect":
            return 0, "true\n" if self.running else "false\n", ""
        return 0, "", ""

    def subcommands(self):
        return [args[0] for args, _ in self.calls]


@pytest.fixture
def docker(monkeypatch):
    fake = FakeDocker()
    monkeypatch.setattr(harness, "run_docker", fake)
    return fake


@pytest.fixture(autouse=True)
def no_waiting(monkeypatch):
    clock = {"t": 0.0}
    monkeypatch.setattr(mc, "now", lambda: clock["t"])

    def sleep(seconds):
        clock["t"] += seconds

    monkeypatch.setattr(mc, "sleep", sleep)
    monkeypatch.setattr(harness.signal, "signal", lambda *a: None)
    monkeypatch.setattr(harness, "_HOLD", [False])  # no hold carried between tests


def write_validations(tmp_path, entries=None):
    entries = entries or [
        {
            "name": "warehouse",
            "credentials_type": "postgres",
            "body": {
                "host": "db.example.com",
                "port": 5432,
                "user": "readonly",
                "password": {"$env": "WAREHOUSE_PASSWORD"},
            },
        }
    ]
    path = tmp_path / "validations.json"
    path.write_text(json.dumps({"validations": entries}))
    return path


def run_harness(api, argv, stdin=None, extra_env=None):
    stdout, stderr = io.StringIO(), io.StringIO()
    environ = {
        "MCD_API_ID": KEY_ID,
        "MCD_API_TOKEN": API_SECRET,
        "WAREHOUSE_PASSWORD": DB_PASSWORD,
        **(extra_env or {}),
    }
    code = harness.main(
        [*argv, "--api-url", api.url],
        stdout=stdout,
        stderr=stderr,
        environ=environ,
        stdin=stdin or io.StringIO(""),
    )
    return code, stdout.getvalue(), stderr.getvalue()


def agent_args(tmp_path, *extra):
    return [
        "test-agent",
        "--image",
        "my-agent:generic",
        "--validations",
        str(write_validations(tmp_path)),
        "--json",
        str(tmp_path / "result.json"),
        *extra,
    ]


def mutating(api):
    """Every request a dry run must not send, the agent's live check included."""
    return [r for r in api.requests if r["method"] in ("POST", "DELETE")]


def paths(api, method):
    return [
        r["path"].removeprefix("/api/v2/")
        for r in api.requests
        if r["method"] == method
    ]


TEARDOWN_DELETES = [
    f"collection-agents/{AGENT}",
    f"collection-agents/generic/credentials/token/{CREDENTIAL}",
    f"deployments/{DEPLOYMENT}",
]


# -- test before the switch --------------------------------------------------------------------


def test_happy_path_creates_validates_and_tears_down(api, docker, tmp_path):
    api.runs["credentials/postgres/validate"] = run_payload(
        "r1", [validation("connect")]
    )
    code, out, err = run_harness(
        api, agent_args(tmp_path, "--yes", "--expect-integrations", "postgres")
    )
    assert code == 0, err
    assert "warehouse (postgres): PASS" in out
    assert "summary: FAIL=0 PASS=1" in out
    assert paths(api, "POST")[:3] == [
        "deployments",
        "collection-agents/generic/credentials/token",
        "collection-agents/generic",
    ]
    create = next(
        r
        for r in api.requests
        if r["path"] == "/api/v2/deployments" and r["method"] == "POST"
    )
    assert create["body"]["type"] == "COLLECTION_AGENT"
    assert create["body"]["runtime_platform"] == "GENERIC"
    validate = next(
        r for r in api.requests if r["path"].endswith("credentials/postgres/validate")
    )
    assert validate["body"]["deployment_id"] == DEPLOYMENT
    assert validate["body"]["password"] == DB_PASSWORD  # sent to the API, nowhere else
    assert paths(api, "DELETE") == TEARDOWN_DELETES
    assert docker.subcommands() == ["image", "create", "cp", "start", "rm"]
    report = json.loads((tmp_path / "result.json").read_text())
    assert report["result"] == "pass"
    assert report["left_behind"] == []
    assert all(step["ok"] for step in report["teardown"])


def test_every_api_call_uses_the_bearer_key(api, docker, tmp_path):
    api.runs["credentials/postgres/validate"] = run_payload(
        "r1", [validation("connect")]
    )
    run_harness(api, agent_args(tmp_path, "--yes"))
    rest = [r for r in api.requests if r["path"].startswith("/api/v2/")]
    assert rest
    for request in rest:
        assert request["headers"]["Authorization"] == f"Bearer {KEY_ID}:{API_SECRET}"
        assert "x-mcd-token" not in {k.lower() for k in request["headers"]}


def test_deployment_limit_409_explained_and_nothing_left(api, docker, tmp_path):
    api.create_deployment = (409, {"code": "deployment_limit_reached"})
    api.deployments = [{"id": str(i), "type": "COLLECTION_AGENT"} for i in range(4)]
    code, out, err = run_harness(api, agent_args(tmp_path, "--yes"))
    assert code == 1
    assert "at or above the default limit of 4" in out
    assert "deployment limit" in err and "Support" in err
    assert paths(api, "DELETE") == []
    assert "create" not in docker.subcommands()


def test_entitlement_403_explained(api, docker, tmp_path):
    api.create_deployment = (403, {"code": "not_entitled"})
    code, _, err = run_harness(api, agent_args(tmp_path, "--yes"))
    assert code == 1
    assert "Advanced Networking or Advanced Security" in err
    assert "Enterprise" in err


def test_register_retries_503_until_the_agent_connects(api, docker, tmp_path):
    api.register_503 = 2
    api.runs["credentials/postgres/validate"] = run_payload(
        "r1", [validation("connect")]
    )
    code, out, err = run_harness(api, agent_args(tmp_path, "--yes"))
    assert code == 0, err
    assert paths(api, "POST").count("collection-agents/generic") == 3
    assert out.count("agent not connected yet") == 2


def test_register_gives_up_and_tears_down(api, docker, tmp_path):
    api.register_503 = 1000
    code, _, err = run_harness(
        api, agent_args(tmp_path, "--yes", "--register-timeout", "60")
    )
    assert code == 1
    assert "did not connect to Monte Carlo within 60s" in err
    # No agent was registered: token, container and deployment are removed.
    assert paths(api, "DELETE") == TEARDOWN_DELETES[1:]
    assert docker.subcommands()[-1] == "rm"


def test_register_stops_when_the_container_exits(api, docker, tmp_path):
    api.register_503 = 1000
    docker.running = False
    code, _, err = run_harness(api, agent_args(tmp_path, "--yes"))
    assert code == 1
    assert "container stopped" in err
    assert paths(api, "DELETE") == TEARDOWN_DELETES[1:]


def test_refusal_is_an_expected_clearly_worded_fail(api, docker, tmp_path):
    entries = [
        {
            "name": "warehouse",
            "credentials_type": "postgres",
            "body": {"password": {"$env": "WAREHOUSE_PASSWORD"}},
        },
        {"name": "sf", "credentials_type": "snowflake", "body": {"user": "u"}},
    ]
    api.runs["credentials/postgres/validate"] = run_payload(
        "r1", [validation("connect")]
    )
    api.runs["credentials/snowflake/validate"] = run_payload(
        "r2",
        [
            validation(
                "connect",
                errors=[{"friendly_message": "Unable to connect", "cause": REFUSAL}],
            )
        ],
    )
    argv = agent_args(tmp_path, "--yes")
    argv[argv.index("--validations") + 1] = str(write_validations(tmp_path, entries))
    code, out, _ = run_harness(api, argv)
    assert code == 1
    assert "sf (snowflake): FAIL" in out
    assert "refused: this image was built without snowflake" in out
    assert "left snowflake out of MCD_INTEGRATIONS" in out
    assert "Unable to connect" not in out  # messages only with --show-messages
    report = json.loads((tmp_path / "result.json").read_text())
    assert report["results"][1]["refused_integration"] == "snowflake"
    assert paths(api, "DELETE") == TEARDOWN_DELETES


def test_expect_refused_turns_the_refusal_into_expected(api, docker, tmp_path):
    entries = [
        {
            "name": "sf",
            "credentials_type": "snowflake",
            "body": {"user": "u"},
            "expect_refused": True,
        }
    ]
    api.runs["credentials/snowflake/validate"] = run_payload(
        "r2", [validation("connect", errors=[{"friendly_message": REFUSAL}])]
    )
    argv = agent_args(tmp_path, "--yes")
    argv[argv.index("--validations") + 1] = str(write_validations(tmp_path, entries))
    code, out, _ = run_harness(api, argv)
    assert code == 0
    assert "sf (snowflake): EXPECTED" in out
    assert "refused as expected" in out


SELF_HOSTED_ONLY = "400 Client Error: Only self-hosted credentials are supported for url: https://x.test/op"


def test_a_generic_agent_refusing_direct_credentials_says_what_to_use(
    api, docker, tmp_path
):
    entries = [
        {
            "name": "sf",
            "credentials_type": "snowflake",
            "body": {"user": "u"},
            "expect_refused": True,
        }
    ]
    api.runs["credentials/snowflake/validate"] = run_payload(
        "r2", [validation("connect", errors=[{"cause": SELF_HOSTED_ONLY}])]
    )
    argv = agent_args(tmp_path, "--yes")
    argv[argv.index("--validations") + 1] = str(write_validations(tmp_path, entries))
    code, out, _ = run_harness(api, argv)
    assert code == 1
    assert "sf (snowflake): FAIL" in out
    assert "a Generic agent takes only self-hosted credentials" in out
    # Not refused by the image: the note must not claim the integration is in it.
    assert "the integration is in the image" not in out
    assert "it was not refused" in out


def test_show_messages_warning_names_the_harness_option(api, docker, tmp_path):
    api.runs["credentials/postgres/validate"] = run_payload(
        "r1", [validation("connect", errors=[{"friendly_message": "no route"}])]
    )
    code, _, err = run_harness(api, agent_args(tmp_path, "--yes", "--show-messages"))
    assert code == 1
    assert "warning: --show-messages prints" in err
    assert "--show-agent-errors" not in err


def test_expect_refused_that_passes_fails(api, docker, tmp_path):
    entries = [
        {
            "name": "sf",
            "credentials_type": "snowflake",
            "body": {"user": "u"},
            "expect_refused": True,
        }
    ]
    api.runs["credentials/snowflake/validate"] = run_payload(
        "r2", [validation("connect")]
    )
    argv = agent_args(tmp_path, "--yes")
    argv[argv.index("--validations") + 1] = str(write_validations(tmp_path, entries))
    code, out, _ = run_harness(api, argv)
    assert code == 1
    assert "but it did not" in out


def test_teardown_runs_after_a_mid_run_failure(api, docker, tmp_path, monkeypatch):
    def boom(*args, **kwargs):
        raise KeyboardInterrupt  # Ctrl-C while a validation runs

    monkeypatch.setattr(mc, "run_validation", boom)
    code, _, err = run_harness(api, agent_args(tmp_path, "--yes"))
    assert code == 130
    assert "interrupted" in err
    assert paths(api, "DELETE") == TEARDOWN_DELETES
    assert docker.subcommands()[-1] == "rm"


def test_teardown_keeps_going_and_reports_what_is_left(api, docker, tmp_path):
    api.runs["credentials/postgres/validate"] = run_payload(
        "r1", [validation("connect")]
    )
    api.delete_deployment_409 = 1000
    docker.fail["rm"] = (1, "Error: cannot remove")
    code, _, err = run_harness(api, agent_args(tmp_path, "--yes"))
    assert code == 1
    assert f"LEFT BEHIND: deployment {DEPLOYMENT}" in err
    assert "LEFT BEHIND: container" in err
    report = json.loads((tmp_path / "result.json").read_text())
    assert report["result"] == "fail"
    assert len(report["left_behind"]) == 2


def test_deployment_delete_retries_a_short_409(api, docker, tmp_path):
    api.runs["credentials/postgres/validate"] = run_payload(
        "r1", [validation("connect")]
    )
    api.delete_deployment_409 = 2
    code, _, err = run_harness(api, agent_args(tmp_path, "--yes"))
    assert code == 0, err
    assert paths(api, "DELETE").count(f"deployments/{DEPLOYMENT}") == 3


def test_teardown_deletes_connections_on_the_test_deployment_only(
    api, docker, tmp_path
):
    api.runs["credentials/postgres/validate"] = run_payload(
        "r1", [validation("connect")]
    )
    api.connections = [
        {"id": CONN_PG, "deployment_id": DEPLOYMENT, "connection_type": "postgres"},
        {
            "id": CONN_SF,
            "deployment_id": PROD_DEPLOYMENT,
            "connection_type": "snowflake",
        },
    ]
    code, _, err = run_harness(api, agent_args(tmp_path, "--yes"))
    assert code == 0, err
    assert paths(api, "DELETE")[0] == f"connections/{CONN_PG}"
    assert f"connections/{CONN_SF}" not in paths(api, "DELETE")


def test_test_agent_needs_yes(api, docker, tmp_path):
    code, _, err = run_harness(api, agent_args(tmp_path))
    assert code == 2
    assert "--yes" in err and "--dry-run" in err
    assert api.requests == []
    assert docker.calls == []


def test_dry_run_calls_no_mutating_route(api, docker, tmp_path):
    code, out, err = run_harness(api, agent_args(tmp_path, "--dry-run"))
    assert code == 0, err
    assert "plan (dry run" in out
    assert "POST /api/v2/credentials/postgres/validate" in out
    assert mutating(api) == []
    assert docker.subcommands() == ["image"]
    assert json.loads((tmp_path / "result.json").read_text())["dry_run"] is True


def test_missing_image_is_a_usage_error(api, docker, tmp_path):
    docker.fail["image"] = (1, "Error: No such image")
    code, _, err = run_harness(api, agent_args(tmp_path, "--yes"))
    assert code == 2
    assert "not found locally" in err
    assert mutating(api) == []


# -- the token and the credentials never leak --------------------------------------------------


@pytest.mark.parametrize(
    "scenario",
    [
        "pass",
        "refusal",
        "register-fails",
        "show-messages",
        "interrupt",
        "teardown-fails",
        "harness-bug",
        "stdin-key",
        "echoed",
    ],
)
def test_no_secret_in_output_report_or_docker_arguments(
    api, docker, tmp_path, scenario, monkeypatch
):
    errors = [
        {"friendly_message": f"login failed with {DB_PASSWORD}", "cause": REFUSAL}
    ]
    api.runs["credentials/postgres/validate"] = run_payload(
        "r1", [validation("connect", errors=None if scenario == "pass" else errors)]
    )
    if scenario == "register-fails":
        api.register_answer = (
            422,
            {"code": "registration_rejected", "detail": API_SECRET},
        )
    if scenario == "interrupt":

        def interrupt(*args, **kwargs):
            raise KeyboardInterrupt

        monkeypatch.setattr(mc, "run_validation", interrupt)
    if scenario == "teardown-fails":
        api.delete_deployment_409 = 1000
        docker.fail["rm"] = (1, f"Error: cannot remove, env had {API_SECRET}")
    if scenario == "harness-bug":

        def bug(*args, **kwargs):
            raise RuntimeError(f"unexpected {API_SECRET} {DB_PASSWORD}")

        monkeypatch.setattr(mc, "run_validation", bug)
    if scenario == "echoed":
        # Fields the harness prints, echoing a secret back.
        api.agent["image_version"] = API_SECRET
        api.agent["image_build"] = AGENT_TOKEN
        api.health = {"version": DB_PASSWORD, "build": API_SECRET}
    extra = ["--yes", "--verbose"]
    if scenario in ("show-messages", "harness-bug"):
        extra.append("--show-messages")
    stdin = None
    if scenario == "stdin-key":
        extra.append("--api-key-stdin")
        stdin = io.StringIO(f"{KEY_ID}\n{API_SECRET}\n")
    code, out, err = run_harness(api, agent_args(tmp_path, *extra), stdin=stdin)
    report = (tmp_path / "result.json").read_text()
    for secret in SECRETS:
        assert secret not in out
        assert secret not in err
        assert secret not in report
        for args, _ in docker.calls:
            assert not any(secret in arg for arg in args)
    if scenario == "show-messages":
        assert "login failed with [REDACTED]" in err
    # The agent token reaches the container only as the tar on docker cp's stdin.
    cp_stdin = next(stdin for args, stdin in docker.calls if args[0] == "cp")
    with tarfile.open(fileobj=io.BytesIO(cp_stdin)) as archive:
        token_file = archive.extractfile("mcd-harness/token.json")
        assert token_file is not None
        assert json.loads(token_file.read())["mcd_token"] == AGENT_TOKEN
    create = next(args for args, _ in docker.calls if args[0] == "create")
    assert "MCD_TOKEN_FILE_PATH=/tmp/mcd-harness/token.json" in create


def test_api_key_from_stdin(api, docker, tmp_path):
    api.runs["credentials/postgres/validate"] = run_payload(
        "r1", [validation("connect")]
    )
    argv = agent_args(tmp_path, "--yes", "--api-key-stdin")
    stdout, stderr = io.StringIO(), io.StringIO()
    code = harness.main(
        [*argv, "--api-url", api.url],
        stdout=stdout,
        stderr=stderr,
        environ={"WAREHOUSE_PASSWORD": DB_PASSWORD},
        stdin=io.StringIO(f"{KEY_ID}\n{API_SECRET}\n"),
    )
    assert code == 0, stderr.getvalue()
    assert (
        api.requests[0]["headers"]["Authorization"] == f"Bearer {KEY_ID}:{API_SECRET}"
    )
    assert API_SECRET not in stdout.getvalue() + stderr.getvalue()


def test_no_api_key_is_a_usage_error(api, docker, tmp_path):
    stderr = io.StringIO()
    code = harness.main(
        agent_args(tmp_path, "--yes") + ["--api-url", api.url],
        stdout=io.StringIO(),
        stderr=stderr,
        environ={"WAREHOUSE_PASSWORD": DB_PASSWORD},
        stdin=io.StringIO(""),
    )
    assert code == 2
    assert "MCD_API_ID" in stderr.getvalue()


@pytest.mark.parametrize(
    "url",
    [
        "http://api.example.com",
        "ftp://api.example.com",
        "https://api.example.com/graphql",
    ],
)
def test_api_url_must_be_an_https_base(api, docker, tmp_path, url):
    stderr = io.StringIO()
    code = harness.main(
        agent_args(tmp_path, "--yes") + ["--api-url", url],
        stdout=io.StringIO(),
        stderr=stderr,
        environ={
            "MCD_API_ID": KEY_ID,
            "MCD_API_TOKEN": API_SECRET,
            "WAREHOUSE_PASSWORD": DB_PASSWORD,
        },
        stdin=io.StringIO(""),
    )
    assert code == 2
    assert "--api-url" in stderr.getvalue()


def test_body_with_deployment_id_is_refused(api, docker, tmp_path):
    entries = [{"credentials_type": "postgres", "body": {"deployment_id": "x"}}]
    argv = agent_args(tmp_path, "--yes")
    argv[argv.index("--validations") + 1] = str(write_validations(tmp_path, entries))
    code, _, err = run_harness(api, argv)
    assert code == 2
    assert "leave deployment_id out" in err


def test_unset_env_secret_is_reported_by_name_only(api, docker, tmp_path):
    entries = [
        {"credentials_type": "postgres", "body": {"password": {"$env": "NOT_SET_HERE"}}}
    ]
    argv = agent_args(tmp_path, "--yes")
    argv[argv.index("--validations") + 1] = str(write_validations(tmp_path, entries))
    code, _, err = run_harness(api, argv)
    assert code == 2
    assert "NOT_SET_HERE is not set" in err
    assert api.requests == []


# -- the stored agent record -------------------------------------------------------------------


def test_stale_record_warns_and_is_not_proof(api, docker, tmp_path):
    api.agent["custom_build"] = False
    api.agent["image_version"] = "1.0.0"
    api.runs["credentials/postgres/validate"] = run_payload(
        "r1", [validation("connect")]
    )
    code, out, _ = run_harness(
        api,
        agent_args(
            tmp_path,
            "--yes",
            "--expect-version",
            "1.2.3",
            "--expect-integrations",
            "postgres",
        ),
    )
    assert code == 0  # a warning, never a failure
    assert (
        "warning: the stored agent record says version 1.0.0, you expect 1.2.3" in out
    )
    assert "may be stale" in out
    assert "a full image, you expect a custom build of postgres" in out
    assert "agent live check: version=1.2.3 build=456" in out
    report = json.loads((tmp_path / "result.json").read_text())
    assert len(report["agent"]["warnings"]) == 2


def test_live_check_mismatch_warns(api, docker, tmp_path):
    api.health = {"version": "0.9.0", "build": "1"}
    api.runs["credentials/postgres/validate"] = run_payload(
        "r1", [validation("connect")]
    )
    code, out, _ = run_harness(
        api, agent_args(tmp_path, "--yes", "--expect-version", "1.2.3")
    )
    assert code == 0
    assert "the running agent reports another version or build" in out


def test_record_mismatches():
    facts = {
        "image_version": "1.2.3",
        "image_build": "456",
        "custom_build": True,
        "custom_build_integrations": ["postgres", "snowflake"],
    }
    match = harness.Expectation("1.2.3", "456", ["postgres", "snowflake"])
    assert harness.record_mismatches(facts, match) == []
    assert harness.record_mismatches(
        facts, harness.Expectation(integrations=["all"])
    ) == ["a custom build, you expect a full image"]
    assert harness.record_mismatches(
        facts, harness.Expectation(integrations=["postgres"])
    ) == ["integrations postgres,snowflake, you expect postgres"]


# -- switch, then validate ---------------------------------------------------------------------


def connections_args(*extra):
    return ["validate-connections", "--agent-id", AGENT, *extra]


def test_validate_connections_on_the_agents_deployment(api, docker, tmp_path):
    api.connections = [
        {
            "id": CONN_PG,
            "name": "pg",
            "deployment_id": DEPLOYMENT,
            "connection_type": "postgres",
        },
        {
            "id": CONN_SF,
            "name": "sf",
            "deployment_id": PROD_DEPLOYMENT,
            "connection_type": "snowflake",
        },
    ]
    api.runs[f"connections/{CONN_PG}/validate"] = run_payload(
        "r1", [validation("connect")]
    )
    code, out, err = run_harness(api, connections_args())
    assert code == 0, err
    assert "pg (postgres): PASS" in out
    assert paths(api, "POST") == ["/graphql", f"connections/{CONN_PG}/validate"]
    assert paths(api, "DELETE") == []
    assert docker.calls == []


def test_every_validation_is_listed_without_its_messages(api, docker, tmp_path):
    api.connections = [
        {
            "id": CONN_PG,
            "name": "pg",
            "deployment_id": DEPLOYMENT,
            "connection_type": "postgres",
        }
    ]
    secret_text = "could not reach fake-host.example.invalid as fake-user"
    steps = [
        {**validation("validate_connection"), "description": "Connect to database"},
        {
            **validation("validate_storage_access", warnings=[{"cause": secret_text}]),
            "description": "Storage bucket",
        },
        {
            **validation(
                "validate_list_projects",
                errors=[
                    {"cause": secret_text},
                    {"friendly_message": secret_text},
                    {"resolution": "grant fake-role-sentinel to fake-user-sentinel"},
                ],
            ),
            "description": "Projects",
            "is_prerequisite": True,
            "additional_data": {"database": "fake-db-sentinel"},
        },
        {
            "name": "validate_table_metadata",
            "description": "Tables",
            "status": "skipped",
            "passed": None,
            "errors": [],
            "warnings": [],
        },
    ]
    api.runs[f"connections/{CONN_PG}/validate"] = run_payload("r1", steps)
    report_path = tmp_path / "result.json"
    code, out, err = run_harness(api, connections_args("--json", str(report_path)))
    assert code == 1
    lines = out.splitlines()
    first = lines.index("pg (postgres): FAIL")  # the outcome line is unchanged
    assert lines[first + 1 : first + 5] == [
        "    PASS  validate_connection      Connect to database",
        "    WARN  validate_storage_access  Storage bucket  warnings=1",
        "    FAIL  validate_list_projects   Projects  errors=3",
        "    SKIP  validate_table_metadata  Tables",
    ]
    assert "  - validate_list_projects: FAIL" in lines  # the failure list is unchanged
    assert "summary: " in out
    # The validations' messages stay behind --show-messages, in the output and the report.
    text = report_path.read_text()
    for sentinel in ("fake-host", "fake-user", "fake-role", "fake-db"):
        assert sentinel not in out + err
        assert sentinel not in text
    report = json.loads(text)
    assert report["schema_version"] == 1
    assert report["results"][0]["validations"] == [
        {
            "name": "validate_connection",
            "description": "Connect to database",
            "outcome": "PASS",
            "errors": 0,
            "warnings": 0,
        },
        {
            "name": "validate_storage_access",
            "description": "Storage bucket",
            "outcome": "WARN",
            "errors": 0,
            "warnings": 1,
        },
        {
            "name": "validate_list_projects",
            "description": "Projects",
            "outcome": "FAIL",
            "errors": 3,
            "warnings": 0,
        },
        {
            "name": "validate_table_metadata",
            "description": "Tables",
            "outcome": "SKIP",
            "errors": 0,
            "warnings": 0,
        },
    ]


def test_validations_are_listed_for_credentials_too(api, docker, tmp_path):
    api.runs["credentials/postgres/validate"] = run_payload(
        "r1", [{**validation("validate_connection"), "description": "Connect"}]
    )
    code, out, err = run_harness(api, agent_args(tmp_path, "--yes"))
    assert code == 0, err
    lines = out.splitlines()
    first = lines.index("warehouse (postgres): PASS")
    assert lines[first + 1] == "    PASS  validate_connection  Connect"
    report = json.loads((tmp_path / "result.json").read_text())
    assert report["results"][0]["validations"][0]["outcome"] == "PASS"


def test_a_check_that_never_ran_lists_no_validations(api, docker, tmp_path):
    api.connections = [
        {"id": CONN_PG, "deployment_id": DEPLOYMENT, "connection_type": "postgres"}
    ]
    api.runs[f"connections/{CONN_PG}/validate"] = 404
    report_path = tmp_path / "result.json"
    run_harness(
        api, connections_args("--connection-id", CONN_PG, "--json", str(report_path))
    )
    report = json.loads(report_path.read_text())
    assert report["results"][0]["validations"] == []


def test_a_validation_name_cannot_forge_an_output_line(api, docker, tmp_path):
    api.connections = [
        {
            "id": CONN_PG,
            "name": "pg",
            "deployment_id": DEPLOYMENT,
            "connection_type": "postgres",
        }
    ]
    api.runs[f"connections/{CONN_PG}/validate"] = run_payload(
        "r1",
        [{**validation("connect\nsummary: FAIL=0"), "description": "x\ny"}],
    )
    code, out, _ = run_harness(api, connections_args())
    assert code == 0
    assert sum(line.startswith("summary:") for line in out.splitlines()) == 1
    assert "    PASS  connect?summary??FAIL?0  x y" in out


PG_CONNECTION = {
    "id": CONN_PG,
    "name": "pg",
    "deployment_id": DEPLOYMENT,
    "connection_type": "postgres",
}


def test_a_non_text_name_is_shown_the_same_in_the_listing_and_the_failures(
    api, docker, tmp_path
):
    api.connections = [PG_CONNECTION]
    step = {
        **validation("x", errors=[{"cause": "fake"}]),
        "name": {"en": "x"},
        "description": ["Tables"],
    }
    api.runs[f"connections/{CONN_PG}/validate"] = run_payload("r1", [step])
    code, out, _ = run_harness(api, connections_args())
    assert code == 1
    lines = out.splitlines()
    assert "    FAIL  ??en????x??  errors=1" in lines
    assert "  - ??en????x??: FAIL" in lines


def test_a_name_or_description_cannot_fake_the_count_column(api, docker, tmp_path):
    api.connections = [PG_CONNECTION]
    step = {**validation("g  errors=9"), "description": "Tables  warnings=9"}
    api.runs[f"connections/{CONN_PG}/validate"] = run_payload("r1", [step])
    code, out, _ = run_harness(api, connections_args())
    assert code == 0
    assert "    PASS  g??errors?9  Tables warnings=9" in out.splitlines()


def test_a_secret_in_a_description_is_redacted(api, docker, tmp_path):
    api.connections = [PG_CONNECTION]
    step = {**validation("connect"), "description": f"uses {API_SECRET}"}
    api.runs[f"connections/{CONN_PG}/validate"] = run_payload("r1", [step])
    report_path = tmp_path / "result.json"
    code, out, err = run_harness(api, connections_args("--json", str(report_path)))
    assert code == 0
    assert API_SECRET not in out + err + report_path.read_text()
    assert "    PASS  connect  uses " in out


@pytest.mark.parametrize(
    "secret, step, hidden, shown",
    [
        # Past the 120-character cut: redacted before the cut, so no prefix escapes.
        (
            "fake-long-secret-not-real",
            {
                "name": "connect",
                "description": "d" * 105 + " fake-long-secret-not-real",
            },
            "fake-long",
            "    PASS  connect  " + "d" * 105 + " " + harness.stage1.REDACTED,
        ),
        # Two spaces in a row: redacted before the description's spaces are collapsed.
        (
            "fake  spaced  secret",
            {"name": "connect", "description": "uses fake  spaced  secret"},
            "spaced",
            "    PASS  connect  uses " + harness.stage1.REDACTED,
        ),
        # A "/" in a name: redacted whole before the name is made one word.
        (
            "fake/slash/secret",
            {"name": "check-fake/slash/secret", "description": "Tables"},
            "slash",
            "    PASS  check-" + harness.stage1.REDACTED + "  Tables",
        ),
    ],
)
def test_a_secret_is_redacted_before_the_listing_reshapes_it(
    api, docker, tmp_path, secret, step, hidden, shown
):
    # The secret is a credential of the validations file, which may hold any character.
    api.runs["credentials/postgres/validate"] = run_payload(
        "r1", [{**validation("x"), **step}]
    )
    report_path = tmp_path / "result.json"
    argv = [
        "validate-credentials",
        "--deployment-id",
        DEPLOYMENT,
        "--validations",
        str(write_validations(tmp_path)),
        "--json",
        str(report_path),
    ]
    code, out, err = run_harness(api, argv, extra_env={"WAREHOUSE_PASSWORD": secret})
    assert code == 0, err
    assert shown in out.splitlines()
    assert hidden not in out + err
    assert hidden not in report_path.read_text()


@pytest.mark.parametrize(
    "secret, hidden",
    [
        ("fake\tTabbed\tvalue", "Tabbed"),
        ("fake\x01Ctrlx\x01value", "Ctrlx"),
        ("fake\u00a0Nbspx\u00a0value", "Nbspx"),
        ("fakeline1\nzq\nfakeline3", "zq"),
    ],
)
def test_a_secret_with_control_characters_is_redacted_whole(
    api, docker, tmp_path, secret, hidden
):
    # Redacted before anything is made printable: a tab, a control character or a line
    # break turned into "?" or a space first would no longer match the secret.
    step = {
        **validation("c-" + secret, errors=[{"cause": "uses " + secret}]),
        "description": "uses " + secret,
    }
    api.runs["credentials/postgres/validate"] = run_payload("r1", [step])
    report_path = tmp_path / "result.json"
    argv = [
        "validate-credentials",
        "--deployment-id",
        DEPLOYMENT,
        "--validations",
        str(write_validations(tmp_path)),
        "--show-messages",
        "--json",
        str(report_path),
    ]
    code, out, err = run_harness(api, argv, extra_env={"WAREHOUSE_PASSWORD": secret})
    assert code == 1, err
    redacted = harness.stage1.REDACTED
    lines = out.splitlines()
    assert f"    FAIL  c-{redacted}  uses {redacted}  errors=1" in lines
    assert f"  - c-{redacted}: FAIL" in lines
    report = report_path.read_text()
    assert hidden not in out + err + report
    listed = json.loads(report)["results"][0]
    assert listed["validations"][0]["name"] == f"c-{redacted}"
    assert listed["validations"][0]["description"] == f"uses {redacted}"
    assert listed["failed_validations"][0]["name"] == f"c-{redacted}"


def test_a_validation_named_like_the_run_marker_is_shown_as_in_the_listing(
    api, docker, tmp_path
):
    api.connections = [PG_CONNECTION]
    step = validation("(run)", errors=[{"cause": "fake"}])
    api.runs[f"connections/{CONN_PG}/validate"] = run_payload("r1", [step])
    code, out, _ = run_harness(api, connections_args())
    assert code == 1
    lines = out.splitlines()
    assert "    FAIL  ?run?  errors=1" in lines
    assert "  - ?run?: FAIL" in lines


@pytest.mark.parametrize("missing", [{}, {"validations": None}])
def test_a_run_without_validations_lists_none(api, docker, tmp_path, missing):
    api.connections = [PG_CONNECTION]
    api.runs[f"connections/{CONN_PG}/validate"] = {
        "id": "r1",
        "status": "completed",
        **missing,
    }
    report_path = tmp_path / "result.json"
    code, out, _ = run_harness(api, connections_args("--json", str(report_path)))
    assert code == 1
    lines = out.splitlines()
    first = lines.index("pg (postgres): FAIL")
    assert lines[first + 1] == "  - (run): FAIL"
    report = json.loads(report_path.read_text())
    assert report["results"][0]["validations"] == []


def test_validate_connections_fail_prints_rollback(api, docker, tmp_path):
    api.connections = [
        {
            "id": CONN_SF,
            "name": "sf",
            "deployment_id": DEPLOYMENT,
            "connection_type": "snowflake",
        }
    ]
    api.runs[f"connections/{CONN_SF}/validate"] = run_payload(
        "r1", [validation("connect", errors=[{"cause": REFUSAL}])]
    )
    code, out, _ = run_harness(api, connections_args())
    assert code == 1
    assert "refused: this image was built without snowflake" in out
    assert "rollback:" in out


def test_validate_connections_api_error_is_a_fail(api, docker, tmp_path):
    api.connections = [
        {"id": CONN_PG, "deployment_id": DEPLOYMENT, "connection_type": "postgres"}
    ]
    api.runs[f"connections/{CONN_PG}/validate"] = 404
    code, out, _ = run_harness(api, connections_args("--connection-id", CONN_PG))
    assert code == 1
    assert "the API answered HTTP 404 (x)" in out


def test_validate_connections_dry_run_validates_nothing(api, docker, tmp_path):
    api.connections = [
        {
            "id": CONN_PG,
            "name": "pg",
            "deployment_id": DEPLOYMENT,
            "connection_type": "postgres",
        }
    ]
    code, out, _ = run_harness(api, connections_args("--dry-run"))
    assert code == 0
    assert f"POST /api/v2/connections/{CONN_PG}/validate" in out
    assert mutating(api) == []  # no live check either: it reaches the running agent
    assert "dry run: no live check" in out
    # Nothing ran, so no validation is listed.
    assert not re.search(r"^    (PASS|WARN|FAIL|SKIP)  ", out, re.MULTILINE)


def test_upgrade_gate_is_explained(api, docker, tmp_path):
    api.connections = [
        {"id": CONN_PG, "deployment_id": DEPLOYMENT, "connection_type": "postgres"}
    ]
    api.runs[f"connections/{CONN_PG}/validate"] = run_payload(
        "r1",
        [
            validation(
                "connect", errors=[{"friendly_message": "Agent needs to be upgraded"}]
            )
        ],
    )
    code, out, _ = run_harness(api, connections_args())
    assert code == 1
    assert "real version and build number" in out


# -- a test agent you registered yourself ------------------------------------------------------


def test_validate_credentials_on_a_given_deployment(api, docker, tmp_path):
    api.runs["credentials/postgres/validate"] = run_payload(
        "r1", [validation("connect")]
    )
    argv = [
        "validate-credentials",
        "--deployment-id",
        DEPLOYMENT,
        "--validations",
        str(write_validations(tmp_path)),
    ]
    code, out, err = run_harness(api, argv)
    assert code == 0, err
    assert "warehouse (postgres): PASS" in out
    assert paths(api, "DELETE") == []
    validate = next(
        r for r in api.requests if r["path"].endswith("credentials/postgres/validate")
    )
    assert validate["body"]["deployment_id"] == DEPLOYMENT


def test_example_validations_file_loads_and_is_all_self_hosted():
    # test-agent runs a Generic agent, which takes only self-hosted credentials: an entry of
    # the example a user copies must not fail for that.
    checks = harness.load_validations(
        str(ROOT / "scripts" / "harness" / "validations.example.json"),
        harness.stage1.Redactor(),
        {},
    )
    assert len(checks) == 3
    assert all(c.credentials_type.startswith("self-hosted/") for c in checks)
    assert [c.expect_refused for c in checks] == [False, False, True]
    # Monte Carlo refuses an env-var reference whose name lacks the MCD_ prefix.
    env_names = [c.body["env_var_name"] for c in checks if "env_var_name" in c.body]
    assert env_names
    assert all(n.startswith("MCD_") for n in env_names)


# -- review round 1 ----------------------------------------------------------------------------


def test_agent_registered_but_answer_lost_is_still_deleted(
    api, docker, tmp_path, monkeypatch
):
    real = harness.Client.register_generic

    def register_then_interrupt(self, deployment_id, name):
        real(self, deployment_id, name)  # Monte Carlo enabled the agent...
        raise KeyboardInterrupt  # ...but the answer never reached the harness

    monkeypatch.setattr(harness.Client, "register_generic", register_then_interrupt)
    code, _, err = run_harness(api, agent_args(tmp_path, "--yes"))
    assert code == 130
    assert paths(api, "DELETE") == TEARDOWN_DELETES
    assert "LEFT BEHIND" not in err


def test_container_removed_when_create_fails(api, docker, tmp_path):
    docker.fail["create"] = (1, "Error: create failed")
    code, _, err = run_harness(api, agent_args(tmp_path, "--yes"))
    assert code == 1
    assert "docker create failed" in err
    assert docker.subcommands() == ["image", "create", "rm"]
    assert paths(api, "DELETE") == TEARDOWN_DELETES[1:]


def test_non_amd64_image_is_refused(api, docker, tmp_path):
    docker.platform = "linux/arm64"
    code, _, err = run_harness(api, agent_args(tmp_path, "--yes"))
    assert code == 2
    assert "linux/arm64, not linux/amd64" in err
    assert mutating(api) == []
    assert "create" not in docker.subcommands()


def test_nothing_validated_is_not_a_pass(api, docker, tmp_path):
    api.runs["credentials/postgres/validate"] = 503
    code, out, err = run_harness(api, agent_args(tmp_path, "--yes"))
    assert code == 1
    assert "BACKEND=1" in out
    assert "nothing was validated" in err
    assert json.loads((tmp_path / "result.json").read_text())["result"] == "fail"


def test_connection_without_checks_is_skipped_not_failed(api, docker, tmp_path):
    api.connections = [
        {
            "id": CONN_PG,
            "name": "pg",
            "deployment_id": DEPLOYMENT,
            "connection_type": "postgres",
        },
        {
            "id": CONN_SF,
            "name": "lake",
            "deployment_id": DEPLOYMENT,
            "connection_type": "s3",
        },
    ]
    api.runs[f"connections/{CONN_PG}/validate"] = run_payload(
        "r1", [validation("connect")]
    )
    api.runs[f"connections/{CONN_SF}/validate"] = 409
    code, out, _ = run_harness(api, connections_args())
    assert code == 0
    assert "lake (s3): SKIP" in out
    assert "rollback:" not in out


def test_short_setting_values_are_not_taken_as_secrets(api, docker, tmp_path):
    entries = [
        {
            "credentials_type": "self-hosted/aws",
            "body": {
                "connection_type": "db2",
                "aws_secret": "mc/db2",
                "aws_region": "eu",
            },
        }
    ]
    api.runs["credentials/self-hosted/aws/validate"] = run_payload(
        "r1", [validation("connect")]
    )
    argv = agent_args(tmp_path, "--yes")
    argv[argv.index("--validations") + 1] = str(write_validations(tmp_path, entries))
    code, _, err = run_harness(api, argv)
    assert code == 0, err
    validate = next(
        r for r in api.requests if r["path"].endswith("self-hosted/aws/validate")
    )
    assert validate["body"]["connection_type"] == "db2"


def test_409_without_code_is_the_limit_only_when_creating_the_deployment():
    error = harness.ApiError("register agent", 409)
    assert "deployment limit" not in harness.explain_setup_error(error)
    assert "deployment limit" in harness.explain_setup_error(
        error, creating_deployment=True
    )
    coded = harness.ApiError("x", 409, "deployment_limit_reached")
    assert "deployment limit" in harness.explain_setup_error(coded)


# -- review round 2 ----------------------------------------------------------------------------


def test_connection_on_another_deployment_is_refused(api, docker, tmp_path):
    api.connections = [
        {
            "id": CONN_SF,
            "deployment_id": PROD_DEPLOYMENT,
            "connection_type": "snowflake",
        }
    ]
    code, _, err = run_harness(
        api, connections_args("--connection-id", CONN_SF, "--no-live-check")
    )
    assert code == 2
    assert "does not run on agent" in err
    assert mutating(api) == []


def test_refusal_words_in_a_warning_do_not_fail_the_run(api, docker, tmp_path):
    api.connections = [
        {"id": CONN_PG, "deployment_id": DEPLOYMENT, "connection_type": "postgres"}
    ]
    api.runs[f"connections/{CONN_PG}/validate"] = run_payload(
        "r1", [validation("connect", warnings=[{"friendly_message": REFUSAL}])]
    )
    code, out, _ = run_harness(api, connections_args())
    assert code == 0
    assert "(postgres): WARN" in out
    assert "refused" not in out


# -- independent review round 1: nothing orphaned, nothing unreported --------------------------


def _report(tmp_path):
    return json.loads((tmp_path / "result.json").read_text())


def test_deployment_created_but_answer_lost_is_found_by_name(api, docker, tmp_path):
    # The POST created the deployment, then answered 502: one POST only (no blind retry),
    # and teardown finds the deployment by its unique name.
    api.create_deployment = (502, {"code": "bad_gateway"})
    api.create_creates = True
    code, _, err = run_harness(api, agent_args(tmp_path, "--yes"))
    assert code == 1
    assert paths(api, "POST").count("deployments") == 1
    assert paths(api, "DELETE") == [f"deployments/{DEPLOYMENT}"]
    assert api.created == []
    assert "LEFT BEHIND" not in err
    assert _report(tmp_path)["left_behind"] == []


def test_deployment_answer_without_an_id_is_still_deleted(api, docker, tmp_path):
    api.create_deployment = (201, {"id": "not-a-uuid"})
    code, _, err = run_harness(api, agent_args(tmp_path, "--yes"))
    assert code == 1
    assert "no deployment id" in err
    assert paths(api, "DELETE") == [f"deployments/{DEPLOYMENT}"]
    assert api.created == []


def test_interrupt_while_creating_the_deployment_deletes_it(
    api, docker, tmp_path, monkeypatch
):
    original = harness.Client.create_deployment

    def create_then_interrupt(self, name):
        original(self, name)
        raise KeyboardInterrupt  # Ctrl-C before the answer was used

    monkeypatch.setattr(harness.Client, "create_deployment", create_then_interrupt)
    code, _, err = run_harness(api, agent_args(tmp_path, "--yes"))
    assert code == 130
    assert paths(api, "DELETE") == [f"deployments/{DEPLOYMENT}"]
    assert api.created == []
    report = _report(tmp_path)
    assert report["result"] == "interrupted"
    assert report["left_behind"] == []


def test_token_created_but_answer_unusable_is_still_deleted(api, docker, tmp_path):
    api.token_answer = (201, {"id": CREDENTIAL})  # no mcd_id / mcd_token
    api.token_creates = True
    code, _, err = run_harness(api, agent_args(tmp_path, "--yes"))
    assert code == 1
    assert "no token" in err
    assert paths(api, "DELETE") == [
        f"collection-agents/generic/credentials/token/{CREDENTIAL}",
        f"deployments/{DEPLOYMENT}",
    ]
    assert api.tokens == [] and api.created == []


def test_token_created_but_answer_lost_is_found_by_deployment(api, docker, tmp_path):
    api.token_answer = (502, {"code": "bad_gateway"})
    api.token_creates = True
    code, _, _ = run_harness(api, agent_args(tmp_path, "--yes"))
    assert code == 1
    assert paths(api, "POST").count("collection-agents/generic/credentials/token") == 1
    assert api.tokens == [] and api.created == []


def test_interrupt_while_creating_the_token_deletes_it(
    api, docker, tmp_path, monkeypatch
):
    original = harness.Client.create_token

    def create_then_interrupt(self, deployment_id):
        original(self, deployment_id)
        raise KeyboardInterrupt

    monkeypatch.setattr(harness.Client, "create_token", create_then_interrupt)
    code, _, _ = run_harness(api, agent_args(tmp_path, "--yes"))
    assert code == 130
    assert api.tokens == [] and api.created == []
    assert _report(tmp_path)["result"] == "interrupted"


def test_interrupt_during_teardown_bookkeeping_skips_nothing(
    api, docker, tmp_path, monkeypatch
):
    api.runs["credentials/postgres/validate"] = run_payload(
        "r1", [validation("connect")]
    )
    original = harness.Output.print
    fired = []

    def print_then_interrupt(self, text=""):
        original(self, text)
        if text.startswith("teardown:") and text.endswith(": done") and not fired:
            fired.append(text)
            raise KeyboardInterrupt  # a second Ctrl-C between two steps

    monkeypatch.setattr(harness.Output, "print", print_then_interrupt)
    code, _, err = run_harness(api, agent_args(tmp_path, "--yes"))
    assert fired
    assert paths(api, "DELETE") == TEARDOWN_DELETES
    assert docker.subcommands()[-1] == "rm"
    assert "LEFT BEHIND" not in err
    assert _report(tmp_path)["left_behind"] == []
    assert code == 0, err


def test_signals_are_held_between_teardown_steps():
    out = harness.Output(harness.stage1.Redactor(), io.StringIO(), io.StringIO(), False)
    teardown = harness.Teardown(out)
    done = []

    def signal_inside_a_step():
        harness._terminate(15, None)  # a SIGTERM while a step runs interrupts it

    def signal_between_steps():
        done.append("second")
        # Raised by the next print, outside any step: held, not raised.
        out.print = lambda text="": harness._terminate(15, None)

    teardown.add("first", lambda: done.append("first"), "first left")
    teardown.add("second", signal_between_steps, "second left")
    teardown.add("third", signal_inside_a_step, "third left")
    left = teardown.run()
    assert done == ["second", "first"]
    assert left == ["third left"]


def test_hangup_and_interrupt_signals_unwind_through_teardown(
    api, docker, tmp_path, monkeypatch
):
    installed = {}
    monkeypatch.setattr(
        harness.signal,
        "signal",
        lambda sig, handler: installed.setdefault(sig, handler),
    )
    run_harness(api, agent_args(tmp_path, "--dry-run"))
    expected = {harness.signal.SIGTERM, harness.signal.SIGINT}
    if hasattr(harness.signal, "SIGHUP"):
        expected.add(harness.signal.SIGHUP)
    assert expected <= set(installed)
    assert all(handler is harness._terminate for handler in installed.values())


def test_unexpected_error_still_writes_the_report(api, docker, tmp_path, monkeypatch):
    def bug(*args, **kwargs):
        raise RuntimeError("bug")

    monkeypatch.setattr(mc, "run_validation", bug)
    code, _, err = run_harness(api, agent_args(tmp_path, "--yes"))
    assert code == 1
    assert "RuntimeError" in err
    report = _report(tmp_path)
    assert report["result"] == "fail"
    assert report["deployment_id"] == DEPLOYMENT
    assert report["left_behind"] == []
    assert [step["ok"] for step in report["teardown"]] == [True] * 5
    assert paths(api, "DELETE") == TEARDOWN_DELETES


def test_redirect_is_refused_and_the_key_stays_home(api, docker, tmp_path):
    seen = []

    class Elsewhere(BaseHTTPRequestHandler):
        def _handle(self):
            seen.append(dict(self.headers.items()))
            self.send_response(200)
            self.send_header("Content-Length", "2")
            self.end_headers()
            self.wfile.write(b"{}")

        do_GET = do_POST = _handle

        def log_message(self, *args):
            pass

    other = ThreadingHTTPServer(("127.0.0.1", 0), Elsewhere)
    thread = threading.Thread(
        target=other.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True
    )
    thread.start()
    try:
        api.redirect = f"http://127.0.0.1:{other.server_address[1]}/steal"
        code, _, err = run_harness(api, agent_args(tmp_path, "--yes"))
    finally:
        other.shutdown()
    assert seen == []
    assert code == 1
    assert "HTTP 302" in err


def test_a_check_that_never_ran_fails_the_run(api, docker, tmp_path):
    argv = agent_args(tmp_path, "--yes")
    write_validations(
        tmp_path,
        [
            {"name": "pg", "credentials_type": "postgres", "body": {"host": "h"}},
            {"name": "my", "credentials_type": "mysql", "body": {"host": "h"}},
            {
                "name": "sf",
                "credentials_type": "snowflake",
                "body": {"account": "a"},
                "expect_refused": True,
            },
        ],
    )
    api.runs["credentials/postgres/validate"] = run_payload(
        "r1", [validation("connect")]
    )
    api.runs["credentials/mysql/validate"] = 503
    api.runs["credentials/snowflake/validate"] = 503
    code, out, err = run_harness(api, argv)
    assert "PASS=1" in out and "BACKEND=2" in out
    assert code == 1
    assert "2 check(s) did not run" in err
    assert "the refusal is not verified" in out
    assert _report(tmp_path)["result"] == "fail"


def test_connection_id_needs_a_readable_agent_record(api, docker, tmp_path):
    api.connections = [
        {"id": CONN_SF, "deployment_id": PROD_DEPLOYMENT, "connection_type": "x"}
    ]
    original = api.answer

    def answer(method, path, body):
        if path == f"/api/v2/collection-agents/{AGENT}":
            return 500, {"code": "internal"}
        return original(method, path, body)

    api.answer = answer
    code, _, err = run_harness(
        api, connections_args("--connection-id", CONN_SF, "--no-live-check")
    )
    assert code == 2
    assert "cannot tell which deployment" in err
    assert not any(r["path"].endswith("/validate") for r in api.requests)


def test_http_protocol_error_is_a_backend_outcome_not_a_crash(
    api, docker, tmp_path, monkeypatch
):
    import http.client

    def broken(*args, **kwargs):
        raise http.client.IncompleteRead(b"")

    monkeypatch.setattr(mc, "run_validation", broken)
    code, out, _ = run_harness(api, agent_args(tmp_path, "--yes"))
    assert "BACKEND=1" in out
    assert code == 1
    assert paths(api, "DELETE") == TEARDOWN_DELETES


def test_api_key_from_env_is_stripped(api, docker, tmp_path):
    api.runs["credentials/postgres/validate"] = run_payload(
        "r1", [validation("connect")]
    )
    code, _, err = run_harness(
        api,
        agent_args(tmp_path, "--yes"),
        extra_env={"MCD_API_ID": f" {KEY_ID}\r", "MCD_API_TOKEN": f"{API_SECRET}\r\n"},
    )
    assert code == 0, err
    rest = [r for r in api.requests if r["path"].startswith("/api/v2/")]
    assert {r["headers"]["Authorization"] for r in rest} == {
        f"Bearer {KEY_ID}:{API_SECRET}"
    }


@pytest.mark.parametrize(
    "listed, host_port, expected",
    [
        (False, None, "PORT=8080"),  # not passed: the Helm chart's default
        (False, "9000", "PORT=8080"),  # the host's PORT is not passed unless asked
        (True, "9000", "PORT"),  # passed by name: docker copies the host's value
        (True, None, "PORT=8080"),  # passed but unset: docker would leave it unset
        (True, "", "PORT=8080"),  # passed but empty: gunicorn would bind ":"
    ],
)
def test_the_agent_always_gets_a_port(
    api, docker, tmp_path, monkeypatch, listed, host_port, expected
):
    # The Generic image binds gunicorn to :$PORT, which its Helm chart sets (8080):
    # without it, or with it empty, the container exits before it connects.
    if host_port is None:
        monkeypatch.delenv("PORT", raising=False)
    else:
        monkeypatch.setenv("PORT", host_port)
    api.runs["credentials/postgres/validate"] = run_payload(
        "r1", [validation("connect")]
    )
    extra = ["--docker-env", "PORT"] if listed else []
    code, _, err = run_harness(api, agent_args(tmp_path, "--yes", *extra))
    assert code == 0, err
    create = next(args for args, _ in docker.calls if args[0] == "create")
    ports = [a for a in create if a == "PORT" or a.startswith("PORT=")]
    assert ports == [expected]


def test_expect_refused_on_a_run_with_only_warnings_says_it_was_not_refused(
    api, docker, tmp_path
):
    entries = [
        {
            "name": "sf",
            "credentials_type": "snowflake",
            "body": {"user": "u"},
            "expect_refused": True,
        }
    ]
    api.runs["credentials/snowflake/validate"] = run_payload(
        "r2", [validation("connect", warnings=[{"friendly_message": "slow"}])]
    )
    argv = agent_args(tmp_path, "--yes")
    argv[argv.index("--validations") + 1] = str(write_validations(tmp_path, entries))
    code, out, _ = run_harness(api, argv)
    assert code == 1
    assert "sf (snowflake): FAIL" in out
    assert "but it did not: the integration is in the image" in out
    assert "failed for another reason" not in out


def test_the_self_hosted_note_ignores_a_warning_quoting_the_words(
    api, docker, tmp_path
):
    api.runs["credentials/postgres/validate"] = run_payload(
        "r1", [validation("connect", warnings=[{"cause": SELF_HOSTED_ONLY}])]
    )
    code, out, _ = run_harness(api, agent_args(tmp_path, "--yes"))
    assert "takes only self-hosted credentials" not in out


@pytest.mark.parametrize(
    "name", ["MCD_API_TOKEN", "MCD_DEFAULT_API_TOKEN", "MCD_API_ID"]
)
def test_docker_env_cannot_pass_the_api_key(tmp_path, name):
    with pytest.raises(SystemExit):
        harness.parse_args(agent_args(tmp_path, "--yes", "--docker-env", name))


# -- the real docker CLI call ------------------------------------------------------------------


def _fake_docker(tmp_path, script):
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    docker = bin_dir / "docker"
    docker.write_text("#!/bin/sh\n" + script)
    docker.chmod(0o755)
    return bin_dir


@pytest.mark.skipif(sys.platform == "win32", reason="a POSIX shell script stands in")
def test_run_docker_passes_stdin_and_keeps_the_api_key_out_of_its_env(
    tmp_path, monkeypatch
):
    seen = tmp_path / "seen"
    bin_dir = _fake_docker(
        tmp_path,
        f'env > "{seen}.env"\ncat > "{seen}.stdin"\n'
        'echo "$@"\necho first >&2\necho "last line" >&2\nexit 3\n',
    )
    monkeypatch.setenv("PATH", f"{bin_dir}:/usr/bin:/bin")
    monkeypatch.setenv("MCD_API_TOKEN", API_SECRET)
    monkeypatch.setenv("MCD_DEFAULT_API_TOKEN", API_SECRET)
    monkeypatch.setenv("MCD_API_ID", KEY_ID)
    monkeypatch.setenv("SOME_SETTING", "kept")
    code, stdout, last = harness.run_docker(["cp", "-", "x:/tmp"], stdin=b"tar bytes")
    assert (code, stdout.strip(), last) == (3, "cp - x:/tmp", "last line")
    assert Path(f"{seen}.stdin").read_bytes() == b"tar bytes"
    env = Path(f"{seen}.env").read_text()
    assert API_SECRET not in env and "MCD_API_ID" not in env
    assert "SOME_SETTING=kept" in env  # what --docker-env names still reaches docker


@pytest.mark.skipif(sys.platform == "win32", reason="a POSIX shell script stands in")
def test_run_docker_times_out(tmp_path, monkeypatch):
    bin_dir = _fake_docker(tmp_path, "exec sleep 5\n")
    monkeypatch.setenv("PATH", f"{bin_dir}:/usr/bin:/bin")
    code, _, message = harness.run_docker(["rm", "-f", "x"], timeout=0.2)
    assert code == 124
    assert "timed out" in message


def test_run_docker_without_docker(tmp_path, monkeypatch):
    monkeypatch.setenv("PATH", str(tmp_path))
    code, _, message = harness.run_docker(["version"])
    assert code == 127
    assert "not installed" in message


# -- self-review: output errors, structured redaction, dry-run report ---------------------------


def test_a_closed_output_does_not_stop_the_teardown(api, docker, tmp_path, monkeypatch):
    def interrupt(*args, **kwargs):
        raise KeyboardInterrupt  # SIGHUP: the terminal is gone

    monkeypatch.setattr(mc, "run_validation", interrupt)
    original = harness.Output.print
    state = {"closed": False}

    def print_to_a_closed_terminal(self, text=""):
        if state["closed"] or text.startswith("teardown:"):
            state["closed"] = True
            raise BrokenPipeError(32, "Broken pipe")
        original(self, text)

    monkeypatch.setattr(harness.Output, "print", print_to_a_closed_terminal)
    run_harness(api, agent_args(tmp_path, "--yes"))
    assert paths(api, "DELETE") == TEARDOWN_DELETES
    assert docker.subcommands()[-1] == "rm"
    report = _report(tmp_path)
    assert report["left_behind"] == []
    assert all(step["ok"] for step in report["teardown"])


def test_short_secrets_do_not_mangle_ids_outcomes_or_the_json(api, docker, tmp_path):
    api.runs["credentials/postgres/validate"] = run_payload(
        "r1", [validation("connect")]
    )
    argv = agent_args(tmp_path, "--yes")
    write_validations(
        tmp_path,
        [
            {
                "name": "warehouse",
                "credentials_type": "postgres",
                "body": {
                    "host": "h",
                    "password": {"$env": "HEX_PASSWORD"},  # in the deployment's id
                    "api_secret": {"$env": "WORD_SECRET"},  # an outcome's word
                },
            }
        ],
    )
    code, out, err = run_harness(
        api, argv, extra_env={"HEX_PASSWORD": "8000", "WORD_SECRET": "pass"}
    )
    assert code == 0, err
    assert f"created deployment {DEPLOYMENT}" in out
    assert "warehouse (postgres): PASS" in out
    report = _report(tmp_path)  # still valid JSON
    assert report["deployment_id"] == DEPLOYMENT
    assert report["result"] == "pass"
    assert report["results"][0]["outcome"] == "PASS"


def test_an_interrupted_dry_run_is_reported_as_a_dry_run(
    api, docker, tmp_path, monkeypatch
):
    def interrupt(self):
        raise KeyboardInterrupt

    monkeypatch.setattr(harness.Client, "list_connections", interrupt)
    code, _, _ = run_harness(
        api,
        connections_args("--dry-run", "--json", str(tmp_path / "result.json")),
    )
    assert code == 130
    report = _report(tmp_path)
    assert report["dry_run"] is True
    assert report["result"] == "interrupted"


def test_a_secret_containing_an_outcome_word_or_an_id_is_still_redacted():
    redact = harness.stage1.Redactor()
    redact.add("PASS-fake-1234")
    redact.add(f"x{DEPLOYMENT}y")
    redact.add("8000")
    out = harness.redact_text(
        redact, f"a PASS-fake-1234 b x{DEPLOYMENT}y c {DEPLOYMENT} PASS", {DEPLOYMENT}
    )
    assert "fake-1234" not in out and f"x{DEPLOYMENT}y" not in out
    assert out.endswith(f" c {DEPLOYMENT} PASS")


# -- independent review round 2 -----------------------------------------------------------------

OTHER_TEST_DEPLOYMENT = "eeeeeeee-0000-4000-8000-000000000006"
UNRELATED = [
    {"id": OTHER_TEST_DEPLOYMENT, "name": "mc-harness-test-0badc0de"},
    {"id": PROD_DEPLOYMENT, "name": "production", "type": "COLLECTION_AGENT"},
]


def test_a_deployment_that_appears_late_is_still_deleted(api, docker, tmp_path):
    # The create's answer never arrived and the server committed it a moment later.
    api.deployments = list(UNRELATED)
    api.create_deployment = (502, {"code": "bad_gateway"})
    api.create_creates = True
    api.late_create = 2  # the precheck's list does not count: created after it
    code, _, err = run_harness(api, agent_args(tmp_path, "--yes"))
    assert code == 1
    assert paths(api, "DELETE") == [f"deployments/{DEPLOYMENT}"]
    assert api.created == [] and api.pending == []
    assert "LEFT BEHIND" not in err


def test_an_unconfirmed_create_is_left_behind_not_done(api, docker, tmp_path):
    api.deployments = list(UNRELATED)
    api.create_deployment = (502, {"code": "bad_gateway"})
    api.create_creates = False  # nothing shows up, but nothing proves it never will
    code, _, err = run_harness(api, agent_args(tmp_path, "--yes"))
    assert code == 1
    assert paths(api, "DELETE") == []  # never another run's or a real deployment
    assert "LEFT BEHIND: deployment mc-harness-test-" in err
    assert "could not confirm" in err
    report = _report(tmp_path)
    assert len(report["left_behind"]) == 1
    assert report["teardown"][-1]["ok"] is False


def test_a_definite_refusal_needs_no_lookup(api, docker, tmp_path):
    api.create_deployment = (409, {"code": "deployment_limit_reached"})
    code, _, err = run_harness(api, agent_args(tmp_path, "--yes"))
    assert code == 1
    assert paths(api, "GET").count("deployments") == 1  # the pre-check only
    assert "LEFT BEHIND" not in err


@pytest.mark.parametrize("status", [429, 503])
def test_a_rejected_create_is_retried(api, docker, tmp_path, status):
    api.runs["credentials/postgres/validate"] = run_payload(
        "r1", [validation("connect")]
    )
    api.create_rejections = [(status, {"code": "rate_limited"})]
    code, _, err = run_harness(api, agent_args(tmp_path, "--yes"))
    assert code == 0, err
    assert paths(api, "POST").count("deployments") == 2
    assert paths(api, "DELETE") == TEARDOWN_DELETES


def test_an_unconfirmed_token_is_left_behind(api, docker, tmp_path):
    api.token_answer = (502, {"code": "bad_gateway"})
    api.token_creates = False
    code, _, err = run_harness(api, agent_args(tmp_path, "--yes"))
    assert code == 1
    assert "LEFT BEHIND: agent token" in err
    assert paths(api, "DELETE") == [f"deployments/{DEPLOYMENT}"]


def test_token_lookup_deletes_only_this_deployments_tokens(api, docker, tmp_path):
    api.token_answer = (502, {"code": "bad_gateway"})
    api.token_creates = True
    api.ignore_token_filter = True  # the server ignores ?deployment_id=
    api.tokens = [
        {"id": "other-token", "type": "TOKEN", "deployment_id": PROD_DEPLOYMENT},
        {"id": "oauth", "type": "OAUTH_CLIENT", "deployment_id": DEPLOYMENT},
    ]
    run_harness(api, agent_args(tmp_path, "--yes"))
    deleted = paths(api, "DELETE")
    assert f"collection-agents/generic/credentials/token/{CREDENTIAL}" in deleted
    assert not any(p.endswith(("other-token", "oauth")) for p in deleted)


def test_a_signal_between_teardown_steps_is_held():
    out = harness.Output(harness.stage1.Redactor(), io.StringIO(), io.StringIO(), False)
    teardown = harness.Teardown(out)

    class Signalling(list):
        def append(self, item):
            harness._terminate(15, None)  # bookkeeping, outside any step and any print
            super().append(item)

    class SignallingSteps(list):
        def pop(self, *args):
            harness._terminate(15, None)  # before a step starts, the first one included
            return super().pop(*args)

    teardown.report = Signalling()
    teardown.steps = SignallingSteps()
    done = []
    for step in ("first", "second", "third"):
        teardown.add(step, lambda step=step: done.append(step), f"{step} left")
    assert teardown.run() == []
    assert done == ["third", "second", "first"]


def test_the_interrupt_report_is_written_under_a_held_signal(
    api, docker, tmp_path, monkeypatch
):
    def interrupt(*args, **kwargs):
        raise KeyboardInterrupt

    monkeypatch.setattr(mc, "run_validation", interrupt)
    original = harness.write_json

    def signal_then_write(path, data, out):
        harness._terminate(15, None)  # another signal while the report is written
        return original(path, data, out)

    monkeypatch.setattr(harness, "write_json", signal_then_write)
    code, _, _ = run_harness(api, agent_args(tmp_path, "--yes"))
    assert code == 130
    assert _report(tmp_path)["result"] == "interrupted"


def test_an_http_protocol_error_on_an_api_call_is_an_api_error(monkeypatch):
    import http.client

    def broken(*args, **kwargs):
        raise http.client.BadStatusLine("x")

    monkeypatch.setattr(mc, "request_with_retry", broken)
    client = harness.Client(mc.Api("http://127.0.0.1:1", KEY_ID, API_SECRET))
    with pytest.raises(harness.ApiError, match="BadStatusLine"):
        client.list_deployments()


def test_the_key_id_is_redacted(api, docker, tmp_path):
    api.runs["credentials/postgres/validate"] = run_payload(
        "r1", [validation("connect")]
    )
    api.agent["image_version"] = KEY_ID
    _, out, err = run_harness(api, agent_args(tmp_path, "--yes"))
    assert KEY_ID not in out + err


def test_a_control_character_in_the_env_key_is_refused(api, docker, tmp_path):
    code, _, err = run_harness(
        api,
        agent_args(tmp_path, "--yes"),
        extra_env={"MCD_API_TOKEN": "fake-\x01-secret"},
    )
    assert code == 2
    assert "control character" in err
    assert api.requests == []


def test_a_uuid_shaped_secret_is_redacted(api, docker, tmp_path):
    secret = "ffffffff-0000-4000-8000-00000000000f"
    api.runs["credentials/postgres/validate"] = run_payload(
        "r1", [validation("connect")]
    )
    api.agent["image_version"] = secret
    _, out, err = run_harness(
        api, agent_args(tmp_path, "--yes"), extra_env={"WAREHOUSE_PASSWORD": secret}
    )
    assert secret not in out + err
    assert secret not in (tmp_path / "result.json").read_text()
    assert f"created deployment {DEPLOYMENT}" in out  # known ids stay


def test_a_long_message_is_redacted_before_it_is_cut(api, docker, tmp_path):
    long = "x" * 290 + DB_PASSWORD  # the password straddles the 300-character cut
    api.runs["credentials/postgres/validate"] = run_payload(
        "r1", [validation("connect", errors=[{"friendly_message": long}])]
    )
    _, _, err = run_harness(api, agent_args(tmp_path, "--yes", "--show-messages"))
    assert DB_PASSWORD[:8] not in err
    assert "[REDACTED]" in err


@pytest.mark.skipif(sys.platform == "win32", reason="a POSIX shell script stands in")
def test_docker_stderr_is_redacted_before_it_is_cut(tmp_path, monkeypatch):
    # Long enough to straddle a cut at 200 (the old one) and at 300 (stage 1's LINE_LIMIT).
    secret = "fake-" + "long-secret-" + "y" * 133
    bin_dir = _fake_docker(tmp_path, f'echo "{"e" * 180}{secret}" >&2\nexit 1\n')
    monkeypatch.setenv("PATH", f"{bin_dir}:/usr/bin:/bin")
    redact = harness.stage1.Redactor()
    redact.add(secret)
    stderr = io.StringIO()
    out = harness.Output(redact, io.StringIO(), stderr, False)
    _, _, message = harness.run_docker(["create"])
    out.error(f"docker create failed ({message})")
    assert "fake-long" not in stderr.getvalue()


# -- a real signal, in a real process -----------------------------------------------------------


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX signals")
@pytest.mark.parametrize("name", ["SIGINT", "SIGTERM", "SIGHUP"])
def test_a_real_signal_tears_everything_down(api, tmp_path, name):
    import os
    import signal
    import subprocess

    api.runs["credentials/postgres/validate"] = {"id": "r1", "status": "running"}
    bin_dir = _fake_docker(
        tmp_path,
        'case "$1" in\n'
        "  image) echo linux/amd64 ;;\n"
        "  inspect) echo true ;;\n"
        "  cp) cat > /dev/null ;;\n"
        "esac\nexit 0\n",
    )
    env = {
        "PATH": f"{bin_dir}:{os.environ.get('PATH', '/usr/bin:/bin')}",
        "MCD_API_ID": KEY_ID,
        "MCD_API_TOKEN": API_SECRET,
        "WAREHOUSE_PASSWORD": DB_PASSWORD,
    }
    proc = subprocess.Popen(
        [sys.executable, str(HARNESS), *agent_args(tmp_path, "--yes")]
        + ["--api-url", api.url],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    try:
        assert api.validate_seen.wait(30), "the run never reached its validation"
        proc.send_signal(getattr(signal, name))
        _, err = proc.communicate(timeout=60)
    finally:
        if proc.poll() is None:
            proc.kill()
    assert proc.returncode == 130, err
    assert paths(api, "DELETE") == TEARDOWN_DELETES
    report = _report(tmp_path)
    assert report["result"] == "interrupted"
    assert report["left_behind"] == []


def test_the_hold_is_off_again_after_the_teardown(api, docker, tmp_path):
    api.runs["credentials/postgres/validate"] = run_payload(
        "r1", [validation("connect")]
    )
    code, _, err = run_harness(api, agent_args(tmp_path, "--yes"))
    assert code == 0, err
    assert harness._HOLD[0] is False
    with pytest.raises(KeyboardInterrupt):
        harness._terminate(15, None)


def test_only_uuids_are_known():
    out = harness.Output(harness.stage1.Redactor(), io.StringIO(), io.StringIO(), False)
    harness.know(out, "not-an-id-maybe-a-secret", DEPLOYMENT, None)
    assert out.known == {DEPLOYMENT}


@pytest.mark.parametrize(
    "status,never_ran",
    [(400, True), (403, True), (409, True), (429, True), (503, True)]
    + [(408, False), (500, False), (502, False), (None, False)],
)
def test_never_ran(status, never_ran):
    assert harness.ApiError("x", status).never_ran() is never_ran


# -- independent review round 3 -----------------------------------------------------------------


def test_a_pending_signal_at_teardown_entry_skips_nothing(
    api, docker, tmp_path, monkeypatch
):
    def interrupt(*args, **kwargs):
        raise KeyboardInterrupt

    monkeypatch.setattr(mc, "run_validation", interrupt)
    original = harness.Teardown.run

    def signal_then_run(self):
        harness._terminate(15, None)  # pending, delivered as Teardown.run is entered
        return original(self)

    monkeypatch.setattr(harness.Teardown, "run", signal_then_run)
    code, _, _ = run_harness(api, agent_args(tmp_path, "--yes"))
    assert code == 130
    assert paths(api, "DELETE") == TEARDOWN_DELETES


def test_a_retried_create_is_looked_for_even_after_a_refusal(api, docker, tmp_path):
    # A proxy's 503 after the backend created it; the retry then hits the limit.
    api.rejection_creates = True
    api.create_rejections = [(503, {"code": "service_unavailable"})]
    api.create_deployment = (409, {"code": "deployment_limit_reached"})
    code, _, err = run_harness(api, agent_args(tmp_path, "--yes"))
    assert code == 1
    assert paths(api, "DELETE") == [f"deployments/{DEPLOYMENT}"]
    assert api.created == []
    assert "LEFT BEHIND" not in err


def test_the_report_survives_a_signal_after_the_teardown(
    api, docker, tmp_path, monkeypatch
):
    api.runs["credentials/postgres/validate"] = run_payload(
        "r1", [validation("connect")]
    )
    original = harness.summarize

    def signal_then_summarize(outcomes, out):
        harness._terminate(15, None)  # after the teardown, before the report
        return original(outcomes, out)

    monkeypatch.setattr(harness, "summarize", signal_then_summarize)
    code, _, err = run_harness(api, agent_args(tmp_path, "--yes"))
    assert code == 0, err
    assert _report(tmp_path)["result"] == "pass"
    assert harness._HOLD[0] is False


def test_a_listed_entry_monte_carlo_skipped_fails_test_agent(api, docker, tmp_path):
    argv = agent_args(tmp_path, "--yes")
    write_validations(
        tmp_path,
        [
            {"name": "pg", "credentials_type": "postgres", "body": {"host": "h"}},
            {"name": "my", "credentials_type": "mysql", "body": {"host": "h"}},
        ],
    )
    api.runs["credentials/postgres/validate"] = run_payload(
        "r1", [validation("connect")]
    )
    skipped = {**validation("connect"), "status": "skipped"}
    api.runs["credentials/mysql/validate"] = run_payload("r2", [skipped])
    code, out, err = run_harness(api, argv)
    assert "PASS=1" in out and "SKIP=1" in out
    assert code == 1
    assert "not validated" in err
    assert _report(tmp_path)["result"] == "fail"


def test_a_stream_error_during_teardown_skips_nothing(
    api, docker, tmp_path, monkeypatch
):
    api.runs["credentials/postgres/validate"] = run_payload(
        "r1", [validation("connect")]
    )
    original = harness.Output.print

    def closed_stream(self, text=""):
        if text.startswith("teardown:"):
            raise ValueError("I/O operation on closed file")
        original(self, text)

    monkeypatch.setattr(harness.Output, "print", closed_stream)
    run_harness(api, agent_args(tmp_path, "--yes"))
    assert paths(api, "DELETE") == TEARDOWN_DELETES
    assert docker.subcommands()[-1] == "rm"


def test_a_deployment_left_behind_names_the_agent(api, docker, tmp_path):
    api.runs["credentials/postgres/validate"] = run_payload(
        "r1", [validation("connect")]
    )
    api.delete_deployment_409 = 1000
    _, _, err = run_harness(api, agent_args(tmp_path, "--yes"))
    line = next(x for x in err.splitlines() if x.startswith("LEFT BEHIND: deployment"))
    assert "agent" in line


def test_the_report_survives_a_signal_before_it_in_validate_connections(
    api, docker, tmp_path, monkeypatch
):
    api.connections = [
        {
            "id": CONN_PG,
            "name": "pg",
            "deployment_id": DEPLOYMENT,
            "connection_type": "pg",
        }
    ]
    api.runs[f"connections/{CONN_PG}/validate"] = run_payload(
        "r1", [validation("connect")]
    )
    original = harness.summarize

    def signal_then_summarize(outcomes, out):
        harness._terminate(15, None)
        return original(outcomes, out)

    monkeypatch.setattr(harness, "summarize", signal_then_summarize)
    code, _, err = run_harness(
        api,
        connections_args("--no-live-check", "--json", str(tmp_path / "result.json")),
    )
    assert code == 0, err
    assert _report(tmp_path)["result"] == "pass"


# -- independent review, extra round -------------------------------------------------------------

FIRST_DEPLOYMENT = "aaaaaaaa-0000-4000-8000-0000000000f1"


def test_a_retried_create_that_succeeds_deletes_the_first_one_too(
    api, docker, tmp_path
):
    # Attempt 1: a proxy's 503 after the backend created FIRST_DEPLOYMENT; attempt 2: 201.
    api.runs["credentials/postgres/validate"] = run_payload(
        "r1", [validation("connect")]
    )
    api.deployments = list(UNRELATED)
    api.rejection_creates = True
    api.rejection_id = FIRST_DEPLOYMENT
    api.create_rejections = [(503, {"code": "service_unavailable"})]
    code, _, err = run_harness(api, agent_args(tmp_path, "--yes"))
    assert code == 0, err
    deleted = paths(api, "DELETE")
    assert f"deployments/{FIRST_DEPLOYMENT}" in deleted
    assert f"deployments/{DEPLOYMENT}" in deleted
    assert f"deployments/{OTHER_TEST_DEPLOYMENT}" not in deleted
    assert api.created == []


def test_a_retried_token_that_succeeds_deletes_the_first_one_too(api, docker, tmp_path):
    api.runs["credentials/postgres/validate"] = run_payload(
        "r1", [validation("connect")]
    )
    api.token_rejection_creates = True
    api.token_rejections = [(503, {"code": "service_unavailable"})]
    code, _, err = run_harness(api, agent_args(tmp_path, "--yes"))
    assert code == 0, err
    assert api.tokens == []


def test_a_retried_token_then_refused_is_still_looked_for(api, docker, tmp_path):
    api.token_rejection_creates = True
    api.token_rejections = [
        (503, {"code": "service_unavailable"}),
        (403, {"code": "forbidden"}),
    ]
    code, _, _ = run_harness(api, agent_args(tmp_path, "--yes"))
    assert code == 1
    assert api.tokens == []


def test_a_rate_limited_create_then_refused_is_not_looked_for(api, docker, tmp_path):
    # A 429 certainly did not run: nothing to look for, no false LEFT BEHIND.
    api.create_rejections = [(429, {"code": "rate_limited"})]
    api.create_deployment = (409, {"code": "deployment_limit_reached"})
    code, _, err = run_harness(api, agent_args(tmp_path, "--yes"))
    assert code == 1
    assert "LEFT BEHIND" not in err
    assert paths(api, "GET").count("deployments") == 1  # the pre-check only


def test_the_interrupt_report_survives_a_signal_after_the_teardown(
    api, docker, tmp_path, monkeypatch
):
    def interrupt(*args, **kwargs):
        raise KeyboardInterrupt

    monkeypatch.setattr(mc, "run_validation", interrupt)
    original = harness._report

    def signal_then_report(*args, **kwargs):
        harness._terminate(15, None)  # after the teardown, while the report is built
        return original(*args, **kwargs)

    monkeypatch.setattr(harness, "_report", signal_then_report)
    code, _, _ = run_harness(api, agent_args(tmp_path, "--yes"))
    assert code == 130
    assert _report(tmp_path)["result"] == "interrupted"


def test_a_listed_entry_skipped_fails_validate_credentials(api, docker, tmp_path):
    path = write_validations(
        tmp_path,
        [
            {"name": "pg", "credentials_type": "postgres", "body": {"host": "h"}},
            {"name": "my", "credentials_type": "mysql", "body": {"host": "h"}},
        ],
    )
    api.runs["credentials/postgres/validate"] = run_payload(
        "r1", [validation("connect")]
    )
    skipped = {**validation("connect"), "status": "skipped"}
    api.runs["credentials/mysql/validate"] = run_payload("r2", [skipped])
    code, out, err = run_harness(
        api,
        [
            "validate-credentials",
            "--deployment-id",
            DEPLOYMENT,
            "--validations",
            str(path),
        ],
    )
    assert "PASS=1" in out and "SKIP=1" in out
    assert code == 1
    assert "not validated" in err


# -- certificate verification failures ------------------------------------------------------------

NO_CA = "unable to get local issuer certificate"


def _verification_error(reason: str = NO_CA) -> ssl.SSLCertVerificationError:
    error = ssl.SSLCertVerificationError(1, f"certificate verify failed: {reason}")
    error.verify_message = reason  # set by the ssl module on a real failure
    return error


def _says_how_to_fix_certificates(err, reason=NO_CA):
    assert "could not verify the TLS certificate" in err
    assert f"({reason})" in err
    assert "Install Certificates.command" in err
    assert "SSL_CERT_FILE" in err
    assert "--api-url" in err and "clock" in err
    assert "after 3 retries" not in err


@pytest.mark.parametrize(
    "argv",
    [
        lambda tmp_path: connections_args(
            "--connection-id", CONN_SF, "--no-live-check"
        ),
        lambda tmp_path: agent_args(tmp_path, "--yes"),
    ],
    ids=["validate-connections", "test-agent"],
)
def test_certificate_failure_says_so_and_is_not_retried(
    api, docker, tmp_path, monkeypatch, argv
):
    calls = []

    def failing(*args, **kwargs):
        calls.append(args)
        raise urllib.error.URLError(_verification_error())

    monkeypatch.setattr(mc, "http", failing)
    monkeypatch.setattr(mc, "sleep", lambda seconds: pytest.fail("retried"))
    code, _, err = run_harness(api, argv(tmp_path))
    # Exit 1, as documented: the error can also come after something was created.
    assert code == 1
    _says_how_to_fix_certificates(err)
    assert (
        len(calls) == 1
    )  # stops at the first call: every other one would fail the same


def test_certificate_failure_names_its_reason(api, docker, tmp_path, monkeypatch):
    # Not every verification failure is a missing CA bundle: the reason is shown as is.
    reason = "Hostname mismatch, certificate is not valid for 'api.example.test'."

    def failing(*args, **kwargs):
        raise urllib.error.URLError(_verification_error(reason))

    monkeypatch.setattr(mc, "http", failing)
    code, _, err = run_harness(
        api, connections_args("--connection-id", CONN_SF, "--no-live-check")
    )
    assert code == 1
    _says_how_to_fix_certificates(err, reason)


@pytest.mark.parametrize("wrapped", [True, False], ids=["URLError", "raw"])
def test_certificate_failure_on_a_create_says_so(
    api, docker, tmp_path, monkeypatch, wrapped
):
    # The creates are sent once, without mc_check's retries (Client._call, retry=False).
    real_http = mc.http
    creates = []

    def http(method, url, *args, **kwargs):
        if method == "POST" and url.endswith("/api/v2/deployments"):
            creates.append(url)
            error = _verification_error()
            raise urllib.error.URLError(error) if wrapped else error
        return real_http(method, url, *args, **kwargs)

    monkeypatch.setattr(mc, "http", http)
    monkeypatch.setattr(mc, "sleep", lambda seconds: None)  # the harness's own waits
    code, _, err = run_harness(api, agent_args(tmp_path, "--yes"))
    assert code == 1
    _says_how_to_fix_certificates(err)
    assert len(creates) == 1  # not retried
    assert "create deployment:" in err


def test_certificate_failure_during_a_validation_says_so(
    api, docker, tmp_path, monkeypatch
):
    def failing(*args, **kwargs):
        raise mc.CertificateError(NO_CA)

    monkeypatch.setattr(mc, "run_validation", failing)
    code, _, err = run_harness(api, agent_args(tmp_path, "--yes"))
    assert code == 1
    _says_how_to_fix_certificates(err)
    assert paths(api, "DELETE") == TEARDOWN_DELETES
