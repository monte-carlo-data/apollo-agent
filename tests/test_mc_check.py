"""Tests for scripts/layer3/mc_check.py (recorded-shape fixtures, no network)."""

import importlib.util
import json
import ssl
import sys
import threading
import urllib.error
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts" / "layer3" / "mc_check.py"
if not SCRIPT.is_file():
    # The `tests` Docker stages copy tests/ but not scripts/; run-linter runs these.
    pytest.skip("scripts/layer3 is not in this checkout", allow_module_level=True)

spec = importlib.util.spec_from_file_location("layer3_mc_check", SCRIPT)
mc = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = mc
spec.loader.exec_module(mc)

AGENT = "11111111-2222-3333-4444-555555555555"
BASE = "https://api.example.test"
SECRET = "do-not-log-this-value"

# Shapes follow monolith's TestCredentialsV2Response / ValidationRunOut and the agent's
# health_information(); values are made up.
HEALTH_RESPONSE = {
    "data": {
        "testAgentReachability": {
            "success": True,
            "additionalData": {
                "returnedData": {
                    "version": "1.2.3rc456",
                    "build": "456",
                    "platform": "AWS",
                    "env": {"MCD_SOME_SECRET": SECRET},
                    "platform_info": {
                        "image": "123.dkr.ecr.region.amazonaws.com/apollo-agent-ci:1.2.3rc456"
                    },
                    "trace_id": "abc",
                }
            },
        }
    }
}


def run_payload(status="completed", validations=None, run_id="run-1"):
    return {
        "id": run_id,
        "status": status,
        "revision": 3,
        "target_type": "connection",
        "target_id": "c",
        "validations_passed": 0,
        "validations_total": len(validations or []),
        "validations": validations or [],
    }


def validation(name, status="completed", passed=True, errors=None, warnings=None):
    return {
        "name": name,
        "description": "d",
        "status": status,
        "is_prerequisite": False,
        "passed": passed,
        "errors": errors or [],
        "warnings": warnings or [],
        "additional_data": {"secret": SECRET},
        "truncated": False,
    }


def issue(message):
    return {
        "friendly_message": message,
        "resolution": "r",
        "cause": "c",
        "stack_trace": f"Traceback ... {SECRET}",
    }


class FakeHttp:
    """Routes requests to queued responses per (method, path); records calls."""

    def __init__(self):
        self.routes: dict[tuple[str, str], list] = {}
        self.calls: list[tuple[str, str, dict, bytes | None]] = []
        self.lock = threading.Lock()

    def add(self, method, path, *responses):
        self.routes.setdefault((method, path), []).extend(responses)

    def __call__(self, method, url, headers, body=None, timeout=None):
        path = url[len(BASE) :]
        with self.lock:
            self.calls.append((method, path, headers, body))
            queue = self.routes[(method, path)]
            item = queue.pop(0) if len(queue) > 1 else queue[0]
        if isinstance(item, Exception):
            raise item
        status, payload, *rest = item
        headers_out = rest[0] if rest else {}
        return mc.Response(status, headers_out, json.dumps(payload).encode())


class Clock:
    def __init__(self):
        self.t = 0.0
        self.sleeps: list[float] = []
        self.lock = threading.Lock()

    def now(self):
        return self.t

    def sleep(self, seconds):
        with self.lock:
            self.sleeps.append(seconds)
            self.t += seconds


@pytest.fixture
def fake(monkeypatch):
    f = FakeHttp()
    monkeypatch.setattr(mc, "http", f)
    return f


@pytest.fixture
def clock(monkeypatch):
    c = Clock()
    monkeypatch.setattr(mc, "now", c.now)
    monkeypatch.setattr(mc, "sleep", c.sleep)
    return c


@pytest.fixture(autouse=True)
def env(monkeypatch):
    monkeypatch.setenv("MCD_API_ID", "key-id")
    monkeypatch.setenv("MCD_API_TOKEN", "key-token")
    monkeypatch.setenv("MCD_API_BASE", BASE + "/")


# --------------------------------------------------------------------------- health


def health_args(*extra):
    return [
        "health",
        "--agent-id",
        AGENT,
        "--expect-version",
        "1.2.3rc456",
        "--expect-build",
        "456",
        *extra,
    ]


@pytest.mark.parametrize(
    "image, tag",
    [
        ("montecarlodata/agent:1.2.3-cloudrun", "1.2.3-cloudrun"),
        ("DOCKER|myacr.azurecr.io/agent:1.2.3rc4-azure", "1.2.3rc4-azure"),
        ("localhost:5000/agent:1.0", "1.0"),
        ("localhost:5000/agent", ""),
        ("repo/agent:1.0@sha256:abc", "1.0"),
    ],
)
def test_image_tag(image, tag):
    assert mc.image_tag(image) == tag


DIGEST = "sha256:" + "c" * 64
OTHER_DIGEST = "sha256:" + "d" * 64
REGISTRY_IMAGE = "123.dkr.ecr.region.amazonaws.com/apollo-agent-ci"


@pytest.mark.parametrize(
    "image, digest",
    [
        (f"{REGISTRY_IMAGE}@{DIGEST}", DIGEST),
        (f"{REGISTRY_IMAGE}:1.0@{DIGEST}", DIGEST),
        (f"DOCKER|myacr.azurecr.io/agent@{DIGEST}", DIGEST),
        (f"localhost:5000/agent@{DIGEST}", DIGEST),
        (f"{REGISTRY_IMAGE}:1.2.3rc456", ""),
        ("repo/agent:1.0@sha256:abc", ""),
        (f"repo/agent@{DIGEST}0", ""),
        (f"repo/agent@{DIGEST.upper()}", ""),
        ("", ""),
    ],
)
def test_image_digest(image, digest):
    assert mc.image_digest(image) == digest


def with_image(image):
    payload = json.loads(json.dumps(HEALTH_RESPONSE))
    returned = payload["data"]["testAgentReachability"]["additionalData"][
        "returnedData"
    ]
    returned["platform_info"]["image"] = image
    return payload


def test_health_match_prints_only_kept_fields(fake, clock, capsys):
    fake.add("POST", "/graphql", (200, HEALTH_RESPONSE))

    assert mc.main(health_args()) == 0

    out = capsys.readouterr()
    assert "version=1.2.3rc456 build=456 image_tag=1.2.3rc456 image_digest=\n" in (
        out.out
    )
    assert SECRET not in out.out + out.err
    assert "ecr" not in out.out + out.err
    method, path, headers, body = fake.calls[0]
    assert headers["x-mcd-id"] == "key-id" and headers["x-mcd-token"] == "key-token"
    assert "Authorization" not in headers
    sent = json.loads(body)
    assert sent["variables"] == {"id": AGENT}
    assert 'validationName:"validate_agent_reachability"' in sent["query"]


def test_health_returned_data_as_json_string(fake, clock):
    payload = json.loads(json.dumps(HEALTH_RESPONSE))
    result = payload["data"]["testAgentReachability"]["additionalData"]
    result["returnedData"] = json.dumps(result["returnedData"])
    fake.add("POST", "/graphql", (200, payload))
    assert mc.main(health_args()) == 0


def old_version():
    payload = json.loads(json.dumps(HEALTH_RESPONSE))
    returned = payload["data"]["testAgentReachability"]["additionalData"][
        "returnedData"
    ]
    returned["version"], returned["build"] = "1.2.2", "400"
    return payload


def test_health_polls_until_upgraded(fake, clock, capsys):
    fake.add(
        "POST",
        "/graphql",
        (200, old_version()),
        mc.HttpError(502),
        (
            200,
            {
                "data": {
                    "testAgentReachability": {"success": False, "additionalData": None}
                }
            },
        ),
        (200, {"errors": [{"message": SECRET}]}),
        (200, HEALTH_RESPONSE),
    )
    assert mc.main(health_args("--poll", "15")) == 0
    out = capsys.readouterr().out
    assert "version=1.2.2 build=400" in out
    assert "health check: HTTP 502" in out
    assert "health check: agent not reachable" in out
    assert "health check: GraphQL errors: 1" in out
    assert SECRET not in out
    assert clock.sleeps == [15, 15, 15, 15]


def test_health_initial_wait(fake, clock):
    fake.add("POST", "/graphql", (200, HEALTH_RESPONSE))
    assert mc.main(health_args("--initial-wait", "45")) == 0
    assert clock.sleeps == [45]


def test_health_expects_the_image_digest(fake, clock, capsys):
    # The function is updated by digest, so platform_info.image has no tag.
    fake.add("POST", "/graphql", (200, with_image(f"{REGISTRY_IMAGE}@{DIGEST}")))
    assert mc.main(health_args("--expect-image-digest", DIGEST)) == 0
    out = capsys.readouterr()
    assert f"version=1.2.3rc456 build=456 image_tag= image_digest={DIGEST}" in out.out
    assert "agent reports the expected version, build and image digest" in out.out
    assert "ecr" not in out.out + out.err and "amazonaws" not in out.out + out.err


@pytest.mark.parametrize(
    "image",
    [
        f"{REGISTRY_IMAGE}@{OTHER_DIGEST}",  # another image
        f"{REGISTRY_IMAGE}:1.2.3rc456",  # the right tag, but a tag proves nothing
        f"{REGISTRY_IMAGE}@{DIGEST}0",
    ],
)
def test_health_image_digest_mismatch_times_out_with_6(fake, clock, capsys, image):
    # Version and build already match: only the digest keeps it waiting.
    fake.add("POST", "/graphql", (200, with_image(image)))
    rc = mc.main(health_args("--expect-image-digest", DIGEST, "--timeout", "60"))
    assert rc == 6
    err = capsys.readouterr().err
    assert "timed out after 60s" in err and f"image_digest={DIGEST}" in err


def test_health_waits_for_the_digest_after_the_version(fake, clock):
    fake.add(
        "POST",
        "/graphql",
        (200, with_image(f"{REGISTRY_IMAGE}@{OTHER_DIGEST}")),
        (200, with_image(f"{REGISTRY_IMAGE}@{DIGEST}")),
    )
    assert mc.main(health_args("--expect-image-digest", DIGEST, "--poll", "15")) == 0
    assert clock.sleeps == [15]


def test_health_version_must_still_match_with_the_right_digest(fake, clock):
    payload = old_version()
    returned = payload["data"]["testAgentReachability"]["additionalData"][
        "returnedData"
    ]
    returned["platform_info"]["image"] = f"{REGISTRY_IMAGE}@{DIGEST}"
    fake.add("POST", "/graphql", (200, payload))
    rc = mc.main(health_args("--expect-image-digest", DIGEST, "--timeout", "60"))
    assert rc == 6


@pytest.mark.parametrize(
    "value", ["1.2.3rc456", "", "sha256:abc", "c" * 64, DIGEST.upper(), DIGEST + "0"]
)
def test_health_rejects_a_malformed_expected_digest(fake, clock, capsys, value):
    assert mc.main(health_args("--expect-image-digest", value)) == 2
    assert fake.calls == []
    assert "sha256:<64 hex" in capsys.readouterr().err


def test_health_has_no_expect_image_tag_option(fake, clock, capsys):
    # Layer 3 was its only user; a tag can be repointed, so it is not evidence.
    with pytest.raises(SystemExit) as exc:
        mc.main(health_args("--expect-image-tag", "1.2.3rc456"))
    assert exc.value.code == 2
    capsys.readouterr()


def test_health_network_error_keeps_polling(fake, clock):
    fake.add("POST", "/graphql", urllib.error.URLError("down"), (200, HEALTH_RESPONSE))
    assert mc.main(health_args()) == 0


def test_health_rejected_credentials_exit_2(fake, clock):
    fake.add("POST", "/graphql", mc.HttpError(401))
    assert mc.main(health_args()) == 2


def test_missing_credentials_exit_2(monkeypatch, fake):
    monkeypatch.delenv("MCD_API_TOKEN")
    assert mc.main(health_args()) == 2
    assert fake.calls == []


def test_default_base(monkeypatch):
    monkeypatch.delenv("MCD_API_BASE")
    assert mc.Api.from_env().base == "https://api.dev.getmontecarlo.com"


# --------------------------------------------------------------------------- validate


@pytest.fixture
def outputs(tmp_path):
    path = tmp_path / "out.json"
    path.write_text(
        json.dumps(
            {
                "run_id": "run-x",
                "status": "applied",
                "outputs": {
                    "platform": "aws",
                    "connection_ids": {
                        "postgres": "conn-pg",
                        "athena": "conn-at",
                        "glue": "conn-gl",
                        "sql-server": "conn-ss",
                    },
                },
            }
        )
    )
    return path


def validate_args(outputs, tmp_path, types, *extra):
    return [
        "validate",
        "--connection-ids",
        f"{outputs}:outputs.connection_ids",
        "--types",
        types,
        "--report",
        str(tmp_path / "report.json"),
        *extra,
    ]


def report(tmp_path):
    return json.loads((tmp_path / "report.json").read_text())


NO_EXPECTED = {"expected_warnings": [], "stale_expected_warnings": []}


def accepted(run_id):
    return (202, run_payload("running", run_id=run_id), {"Retry-After": "3"})


def test_validate_classifies_and_writes_report(fake, clock, tmp_path, outputs, capsys):
    fake.add("POST", "/api/v2/connections/conn-pg/validate", accepted("r-pg"))
    fake.add(
        "GET",
        "/api/v2/validations/r-pg",
        (200, run_payload("running", [validation("a", status="running", passed=None)])),
        (200, run_payload("completed", [validation("a"), validation("b")])),
    )
    fake.add("POST", "/api/v2/connections/conn-at/validate", accepted("r-at"))
    fake.add(
        "GET",
        "/api/v2/validations/r-at",
        (
            200,
            run_payload(
                "completed",
                [
                    validation(
                        "query", passed=False, status="failed", errors=[issue("denied")]
                    ),
                    validation("later", status="skipped", passed=None),
                ],
            ),
        ),
    )
    fake.add("POST", "/api/v2/connections/conn-gl/validate", accepted("r-gl"))
    fake.add(
        "GET",
        "/api/v2/validations/r-gl",
        (200, run_payload("completed", [validation("perm", warnings=[issue("slow")])])),
    )
    fake.add("POST", "/api/v2/connections/conn-ss/validate", accepted("r-ss"))
    fake.add(
        "GET",
        "/api/v2/validations/r-ss",
        (
            200,
            run_payload("completed", [validation("x", status="skipped", passed=None)]),
        ),
    )

    rc = mc.main(
        validate_args(outputs, tmp_path, "postgres,athena,glue,sql-server,snowflake")
    )

    assert rc == 1
    data = report(tmp_path)
    assert data["platform"] == "aws"
    assert data["results"] == [
        {
            "connection_type": "postgres",
            "connection_id": "conn-pg",
            "outcome": "PASS",
            "failed_validations": [],
            **NO_EXPECTED,
        },
        {
            "connection_type": "athena",
            "connection_id": "conn-at",
            "outcome": "FAIL",
            "failed_validations": [{"name": "query"}],
            **NO_EXPECTED,
        },
        {
            "connection_type": "glue",
            "connection_id": "conn-gl",
            "outcome": "WARN",
            "failed_validations": [{"name": "perm"}],
            **NO_EXPECTED,
        },
        {
            "connection_type": "sql-server",
            "connection_id": "conn-ss",
            "outcome": "SKIP",
            "failed_validations": [],
            **NO_EXPECTED,
        },
        {
            "connection_type": "snowflake",
            "connection_id": None,
            "outcome": "NOT_COVERED",
            "failed_validations": [],
            **NO_EXPECTED,
        },
    ]
    out = capsys.readouterr()
    everything = out.out + out.err + (tmp_path / "report.json").read_text()
    assert SECRET not in everything
    assert "stack_trace" not in everything and "additional_data" not in everything
    assert "conn-pg" not in out.out
    # Friendly messages can carry hosts and users: never on stdout, not in the report
    # unless asked for.
    assert "denied" not in everything and "slow" not in everything
    assert "athena: FAIL\n  - query: FAIL\n" in out.out
    assert "glue: WARN\n  - perm: WARN\n" in out.out
    assert (
        "summary: FAIL=1 PASS=1 EXPECTED=0 WARN=1 SKIP=1 BACKEND=0 NOT_COVERED=1"
        in out.out
    )
    post = next(c for c in fake.calls if c[0] == "POST")
    assert post[2]["Authorization"] == "Bearer key-id:key-token"
    assert "x-mcd-id" not in post[2]
    assert 3 in clock.sleeps  # Retry-After from the 202


def test_validate_include_messages_puts_them_in_the_report_only(
    fake, clock, tmp_path, outputs, capsys
):
    fake.add("POST", "/api/v2/connections/conn-at/validate", accepted("r-at"))
    failed = validation(
        "query", passed=False, status="failed", errors=[issue("denied")]
    )
    fake.add(
        "GET", "/api/v2/validations/r-at", (200, run_payload("completed", [failed]))
    )
    args = validate_args(outputs, tmp_path, "athena", "--include-messages")
    assert mc.main(args) == 1
    (result,) = report(tmp_path)["results"]
    assert result["failed_validations"] == [
        {"name": "query", "friendly_message": "denied"}
    ]
    out = capsys.readouterr()
    assert "denied" not in out.out + out.err


def test_include_messages_help_warns_not_to_publish(capsys):
    with pytest.raises(SystemExit):
        mc.main(["validate", "--help"])
    help_text = " ".join(capsys.readouterr().out.split())
    assert "--include-messages" in help_text
    assert "must not be published" in help_text


def test_validate_only_warnings_exit_0(fake, clock, tmp_path, outputs):
    fake.add("POST", "/api/v2/connections/conn-gl/validate", accepted("r-gl"))
    fake.add(
        "GET",
        "/api/v2/validations/r-gl",
        (200, run_payload("completed", [validation("perm", warnings=[issue("slow")])])),
    )
    assert mc.main(validate_args(outputs, tmp_path, "glue,mysql")) == 0
    assert [r["outcome"] for r in report(tmp_path)["results"]] == [
        "WARN",
        "NOT_COVERED",
    ]


def test_validate_rate_limited_then_backend(fake, clock, tmp_path, outputs):
    fake.add(
        "POST",
        "/api/v2/connections/conn-pg/validate",
        mc.HttpError(429, retry_after=30),
    )
    args = validate_args(outputs, tmp_path, "postgres", "--include-messages")
    assert mc.main(args) == 7
    (result,) = report(tmp_path)["results"]
    assert result["outcome"] == "BACKEND"
    assert (
        result["failed_validations"][0]["friendly_message"]
        == "HTTP 429 after 3 retries"
    )
    assert clock.sleeps == [30, 30, 30]
    assert len(fake.calls) == 4


def test_validate_transient_errors_recover(fake, clock, tmp_path, outputs):
    fake.add(
        "POST",
        "/api/v2/connections/conn-pg/validate",
        mc.HttpError(503),
        urllib.error.URLError("reset"),
        accepted("r-pg"),
    )
    fake.add(
        "GET",
        "/api/v2/validations/r-pg",
        mc.HttpError(500),
        (200, run_payload("completed", [validation("a")])),
    )
    assert mc.main(validate_args(outputs, tmp_path, "postgres")) == 0
    assert report(tmp_path)["results"][0]["outcome"] == "PASS"
    assert clock.sleeps == [5, 15, 3, 5]


def test_validate_run_past_deadline_is_backend(fake, clock, tmp_path, outputs):
    fake.add("POST", "/api/v2/connections/conn-pg/validate", accepted("r-pg"))
    fake.add("GET", "/api/v2/validations/r-pg", (200, run_payload("running")))
    args = validate_args(
        outputs, tmp_path, "postgres", "--timeout", "10", "--include-messages"
    )
    assert mc.main(args) == 7
    (result,) = report(tmp_path)["results"]
    assert result["outcome"] == "BACKEND"
    assert "deadline" in result["failed_validations"][0]["friendly_message"]


def test_validate_conflict_is_fail(fake, clock, tmp_path, outputs):
    fake.add("POST", "/api/v2/connections/conn-pg/validate", mc.HttpError(409))
    assert mc.main(validate_args(outputs, tmp_path, "postgres")) == 1
    (result,) = report(tmp_path)["results"]
    assert result["outcome"] == "FAIL"
    assert result["failed_validations"] == [{"name": "(validate)"}]
    args = validate_args(outputs, tmp_path, "postgres", "--include-messages")
    assert mc.main(args) == 1
    assert report(tmp_path)["results"][0]["failed_validations"] == [
        {"name": "(validate)", "friendly_message": "API answered HTTP 409"}
    ]


def test_validate_empty_run_is_fail(fake, clock, tmp_path, outputs):
    fake.add(
        "POST", "/api/v2/connections/conn-pg/validate", (202, run_payload("completed"))
    )
    assert mc.main(validate_args(outputs, tmp_path, "postgres")) == 1


def test_validate_respects_concurrency(fake, clock, tmp_path, outputs, monkeypatch):
    active = {"now": 0, "max": 0}
    lock = threading.Lock()
    barrier_release = threading.Event()

    def tracked(api, connection_type, connection_id, timeout):
        with lock:
            active["now"] += 1
            active["max"] = max(active["max"], active["now"])
        barrier_release.wait(0.05)
        with lock:
            active["now"] -= 1
        return mc.Result(connection_type, connection_id, "PASS")

    monkeypatch.setattr(mc, "validate_one", tracked)
    types = "postgres,athena,glue,sql-server"
    assert mc.main(validate_args(outputs, tmp_path, types, "--concurrency", "2")) == 0
    assert active["max"] <= 2


def test_validate_no_types_writes_empty_report_and_exits_7(fake, tmp_path, outputs):
    assert mc.main(validate_args(outputs, tmp_path, "")) == 7
    assert report(tmp_path) == {"platform": "aws", "results": []}


@pytest.mark.parametrize("suffix", [":outputs.missing", ":outputs.platform"])
def test_validate_bad_connection_ids_path_exit_2(fake, tmp_path, outputs, suffix):
    args = validate_args(outputs, tmp_path, "postgres")
    args[2] = f"{outputs}{suffix}"
    assert mc.main(args) == 2


def test_validate_plain_map_file(fake, clock, tmp_path):
    path = tmp_path / "ids.json"
    path.write_text(json.dumps({"postgres": "conn-pg"}))
    args = ["validate", "--connection-ids", str(path), "--types", "mysql"]
    assert mc.main(args + ["--report", str(tmp_path / "report.json")]) == 7
    assert report(tmp_path) == {
        "platform": None,
        "results": [
            {
                "connection_type": "mysql",
                "connection_id": None,
                "outcome": "NOT_COVERED",
                "failed_validations": [],
                **NO_EXPECTED,
            }
        ],
    }


def test_usage_error_exits_2():
    with pytest.raises(SystemExit) as exc:
        mc.main(["validate", "--types", "x"])
    assert exc.value.code == 2


def completed_with(*validations):
    return (200, run_payload("completed", list(validations)))


@pytest.mark.parametrize(
    "routes, rc",
    [
        # nothing validated: only BACKEND / NOT_COVERED / SKIP
        ({"conn-pg": mc.HttpError(503)}, 7),
        (
            {"conn-pg": completed_with(validation("x", status="skipped", passed=None))},
            7,
        ),
        # something validated: PASS or WARN wins over BACKEND
        ({"conn-pg": completed_with(validation("a")), "conn-at": mc.HttpError(503)}, 0),
        # FAIL always wins
        ({"conn-pg": mc.HttpError(409), "conn-at": mc.HttpError(503)}, 1),
    ],
)
def test_validate_nothing_validated_exits_7(
    fake, clock, tmp_path, outputs, capsys, routes, rc
):
    for conn, response in routes.items():
        if isinstance(response, Exception):
            fake.add("POST", f"/api/v2/connections/{conn}/validate", response)
        else:
            fake.add(
                "POST", f"/api/v2/connections/{conn}/validate", accepted(f"r-{conn}")
            )
            fake.add("GET", f"/api/v2/validations/r-{conn}", response)
    types = ",".join({"conn-pg": "postgres", "conn-at": "athena"}[c] for c in routes)
    assert mc.main(validate_args(outputs, tmp_path, types + ",snowflake")) == rc
    err = capsys.readouterr().err
    if rc == 7:
        (line,) = [l for l in err.splitlines() if l.startswith("nothing validated")]
        assert "NOT_COVERED=1" in line
    else:
        assert "nothing validated" not in err


@pytest.fixture
def terraform_outputs(tmp_path):
    """`terraform output -json` of a Layer 3 stack (made-up values)."""
    path = tmp_path / "out.json"
    path.write_text(
        json.dumps(
            {
                "agent_id": {
                    "sensitive": False,
                    "type": "string",
                    "value": "agent-uuid",
                },
                "platform": {"sensitive": False, "type": "string", "value": "aws"},
                "image_variant": {
                    "sensitive": False,
                    "type": "string",
                    "value": "lambda",
                },
                "health_timeout_seconds": {
                    "sensitive": False,
                    "type": "number",
                    "value": 600,
                },
                "connection_ids": {
                    "sensitive": False,
                    "type": ["map", "string"],
                    "value": {"postgres": "conn-pg", "athena": "conn-at"},
                },
            }
        )
    )
    return path


def test_validate_reads_terraform_output_json(fake, clock, tmp_path, terraform_outputs):
    fake.add("POST", "/api/v2/connections/conn-pg/validate", accepted("r-pg"))
    fake.add("GET", "/api/v2/validations/r-pg", completed_with(validation("a")))
    args = [
        "validate",
        "--connection-ids",
        f"{terraform_outputs}:connection_ids.value",
        "--types",
        "postgres,snowflake",
        "--report",
        str(tmp_path / "report.json"),
    ]
    assert mc.main(args) == 0
    data = report(tmp_path)
    assert data["platform"] == "aws"
    assert [
        (r["connection_type"], r["connection_id"], r["outcome"])
        for r in data["results"]
    ] == [
        ("postgres", "conn-pg", "PASS"),
        ("snowflake", None, "NOT_COVERED"),
    ]


def test_validate_terraform_output_without_value_is_usage_error(
    fake, tmp_path, terraform_outputs
):
    # The output object itself (value/type/sensitive) is not a type -> id map.
    args = validate_args(terraform_outputs, tmp_path, "postgres")
    args[2] = f"{terraform_outputs}:connection_ids"
    assert mc.main(args) == 2


# ------------------------------------------------------------------ expected warnings

EXPECTED_LIST = """
[[expected]]
connection_type = "glue"
reason = "the test identity has no access to these tables"
validations = ["listed_a", "listed_b"]
"""


def warned(name):
    return validation(name, warnings=[issue("no access")])


def run_glue(
    fake, tmp_path, outputs, *validations, types="glue", expected=EXPECTED_LIST
):
    """Validate the glue connection against a run with these validations."""
    listed = tmp_path / "expected.toml"
    listed.write_text(expected)
    fake.add("POST", "/api/v2/connections/conn-gl/validate", accepted("r-gl"))
    fake.add("GET", "/api/v2/validations/r-gl", completed_with(*validations))
    args = validate_args(outputs, tmp_path, types, "--expected-warnings", str(listed))
    return mc.main(args)


def test_only_expected_warnings_is_expected(fake, clock, tmp_path, outputs, capsys):
    rc = run_glue(
        fake,
        tmp_path,
        outputs,
        validation("ok"),
        warned("listed_a"),
        warned("listed_b"),
    )
    assert rc == 0
    out = capsys.readouterr().out
    assert "glue: EXPECTED\n  - listed_a: EXPECTED\n  - listed_b: EXPECTED\n" in out
    assert "WARN\n" not in out and "stale" not in out
    assert (
        "summary: FAIL=0 PASS=0 EXPECTED=1 WARN=0 SKIP=0 BACKEND=0 NOT_COVERED=0" in out
    )
    assert report(tmp_path)["results"] == [
        {
            "connection_type": "glue",
            "connection_id": "conn-gl",
            "outcome": "EXPECTED",
            "failed_validations": [{"name": "listed_a"}, {"name": "listed_b"}],
            "expected_warnings": ["listed_a", "listed_b"],
            "stale_expected_warnings": [],
        }
    ]


def test_an_unexpected_warning_keeps_the_connection_warn(
    fake, clock, tmp_path, outputs, capsys
):
    rc = run_glue(
        fake, tmp_path, outputs, warned("listed_a"), warned("new"), warned("listed_b")
    )
    assert rc == 0
    out = capsys.readouterr().out
    # The new warning is printed first.
    assert (
        "glue: WARN\n  - new: WARN\n  - listed_a: EXPECTED\n  - listed_b: EXPECTED\n"
        in out
    )
    assert (
        "summary: FAIL=0 PASS=0 EXPECTED=0 WARN=1 SKIP=0 BACKEND=0 NOT_COVERED=0" in out
    )
    (result,) = report(tmp_path)["results"]
    assert result["outcome"] == "WARN"
    assert result["failed_validations"] == [
        {"name": "new"},
        {"name": "listed_a"},
        {"name": "listed_b"},
    ]
    assert result["expected_warnings"] == ["listed_a", "listed_b"]


def test_a_listed_validation_that_fails_is_a_fail(
    fake, clock, tmp_path, outputs, capsys
):
    failed = validation(
        "listed_a", passed=False, status="failed", errors=[issue("denied")]
    )
    assert run_glue(fake, tmp_path, outputs, failed, warned("listed_b")) == 1
    out = capsys.readouterr().out
    assert "glue: FAIL\n  - listed_a: FAIL\n" in out
    assert "EXPECTED=0" in out and "stale" not in out
    (result,) = report(tmp_path)["results"]
    assert result["outcome"] == "FAIL"
    assert result["expected_warnings"] == []


def test_a_listed_validation_that_passes_gets_a_stale_notice(
    fake, clock, tmp_path, outputs, capsys
):
    rc = run_glue(fake, tmp_path, outputs, validation("listed_a"), warned("listed_b"))
    assert rc == 0
    out = capsys.readouterr().out
    assert "glue: EXPECTED\n  - listed_b: EXPECTED\n" in out
    (notice,) = [l for l in out.splitlines() if l.startswith("stale expected warning")]
    assert notice == (
        "stale expected warning: glue listed_a passed; remove it from expected.toml"
    )
    (result,) = report(tmp_path)["results"]
    assert result["expected_warnings"] == ["listed_b"]
    assert result["stale_expected_warnings"] == ["listed_a"]


def test_stale_notice_when_every_listed_validation_passes(
    fake, clock, tmp_path, outputs, capsys
):
    rc = run_glue(fake, tmp_path, outputs, validation("listed_a"), validation("other"))
    assert rc == 0
    out = capsys.readouterr().out
    assert "glue: PASS\n" in out
    # listed_b is not in the run: only a validation that passed is called stale.
    assert out.count("stale expected warning") == 1 and "listed_a passed" in out
    assert report(tmp_path)["results"][0]["outcome"] == "PASS"


@pytest.mark.parametrize(
    "response, outcome",
    [
        (mc.HttpError(503), "BACKEND"),
        (completed_with(validation("listed_a", status="skipped", passed=None)), "SKIP"),
    ],
)
def test_no_stale_notice_for_backend_skip_or_types_not_validated(
    fake, clock, tmp_path, outputs, capsys, response, outcome
):
    listed = tmp_path / "expected.toml"
    listed.write_text(EXPECTED_LIST + EXPECTED_LIST.replace("glue", "snowflake"))
    if isinstance(response, Exception):
        fake.add("POST", "/api/v2/connections/conn-gl/validate", response)
    else:
        fake.add("POST", "/api/v2/connections/conn-gl/validate", accepted("r-gl"))
        fake.add("GET", "/api/v2/validations/r-gl", response)
    # snowflake has no test connection (NOT_COVERED); athena is listed nowhere and is
    # not requested.
    args = validate_args(outputs, tmp_path, "glue,snowflake")
    assert mc.main([*args, "--expected-warnings", str(listed)]) == 7
    assert "stale" not in capsys.readouterr().out
    results = report(tmp_path)["results"]
    assert [r["outcome"] for r in results] == [outcome, "NOT_COVERED"]
    assert all(r["stale_expected_warnings"] == [] for r in results)


def test_gate_fallback_counts_and_expected_warnings(
    fake, clock, tmp_path, outputs, capsys
):
    # ci_steps.py validate with a request the agent covers nothing of: mc_check.py gets
    # every mapped type, so all of them count as validated and none as NOT_COVERED.
    steps_spec = importlib.util.spec_from_file_location(
        "layer3_ci_steps_for_mc_check", SCRIPT.with_name("ci_steps.py")
    )
    steps = importlib.util.module_from_spec(steps_spec)
    sys.modules[steps_spec.name] = steps
    steps_spec.loader.exec_module(steps)

    connections = tmp_path / "connections.json"
    ids = {"glue": "conn-gl", "athena": "conn-at"}
    connections.write_text(json.dumps({"platform": "aws", "connection_ids": ids}))
    listed = tmp_path / "expected.toml"
    listed.write_text(EXPECTED_LIST + EXPECTED_LIST.replace("glue", "snowflake"))
    fake.add("POST", "/api/v2/connections/conn-gl/validate", accepted("r-gl"))
    fake.add(
        "GET",
        "/api/v2/validations/r-gl",
        completed_with(validation("listed_a"), warned("listed_b")),
    )
    fake.add("POST", "/api/v2/connections/conn-at/validate", accepted("r-at"))
    fake.add("GET", "/api/v2/validations/r-at", completed_with(validation("ok")))
    codes = []

    def runner(command):
        codes.append(mc.main([*command[2:], "--expected-warnings", str(listed)]))
        return codes[-1]

    args = steps.parse_args(
        [
            "validate",
            "--connections",
            str(connections),
            "--requested",
            "snowflake,postgres",
            "--report",
            str(tmp_path / "report.json"),
            "--fail-on-warn",
        ]
    )
    assert steps.validate(args, runner, clock.sleep) == 0
    assert codes == [0]
    assert capsys.readouterr().out.splitlines() == [
        "no test connection on this agent (manual checklist): snowflake, postgres",
        "none of the requested connection types has a test connection here; "
        "validating every test connection instead: athena, glue",
        "athena: PASS",
        "glue: EXPECTED",
        "  - listed_b: EXPECTED",
        # Stale notices are for validated connections only: none for snowflake.
        "stale expected warning: glue listed_a passed; remove it from expected.toml",
        "summary: FAIL=0 PASS=1 EXPECTED=1 WARN=0 SKIP=0 BACKEND=0 NOT_COVERED=0",
        "gate: PASS",
    ]
    results = report(tmp_path)["results"]
    assert [(r["connection_type"], r["outcome"]) for r in results] == [
        ("athena", "PASS"),
        ("glue", "EXPECTED"),
    ]


def test_a_connection_type_with_no_entries_is_unchanged(
    fake, clock, tmp_path, outputs, capsys
):
    # The names are listed, but for another connection type.
    rc = run_glue(
        fake,
        tmp_path,
        outputs,
        warned("listed_a"),
        validation("listed_b"),
        expected=EXPECTED_LIST.replace("glue", "athena"),
    )
    assert rc == 0
    out = capsys.readouterr().out
    assert "glue: WARN\n  - listed_a: WARN\n" in out
    assert "EXPECTED=0 WARN=1" in out and "stale" not in out
    assert report(tmp_path)["results"][0]["expected_warnings"] == []


def test_expected_counts_as_validated(fake, clock, tmp_path, outputs, capsys):
    # Exit 7 is "nothing validated"; an EXPECTED connection was validated.
    rc = run_glue(fake, tmp_path, outputs, warned("listed_a"), types="glue,snowflake")
    assert rc == 0
    assert "nothing validated" not in capsys.readouterr().err


@pytest.mark.parametrize(
    "text",
    [
        "not toml [",
        "expected = 1",
        'expected = ["glue"]',
        '[[expected]]\nconnection_type = "glue"\nvalidations = ["a"]',
        '[[expected]]\nconnection_type = "glue"\nreason = "r"\nvalidations = []',
        '[[expected]]\nconnection_type = "glue"\nreason = "r"\nvalidations = "a"',
        '[[expected]]\nconnection_type = "glue"\nreason = " "\nvalidations = ["a"]',
        '[[expected]]\nconnection_type = 1\nreason = "r"\nvalidations = ["a"]',
    ],
)
def test_malformed_expected_warnings_exit_2(fake, tmp_path, outputs, capsys, text):
    assert run_glue(fake, tmp_path, outputs, expected=text) == 2
    assert "expected.toml" in capsys.readouterr().err
    assert [c for c in fake.calls if c[0] == "POST"] == []


def test_missing_expected_warnings_file_exit_2(fake, tmp_path, outputs):
    args = validate_args(outputs, tmp_path, "glue")
    assert mc.main([*args, "--expected-warnings", str(tmp_path / "none.toml")]) == 2


def test_blocks_of_one_connection_type_are_merged(tmp_path):
    listed = tmp_path / "expected.toml"
    listed.write_text(
        EXPECTED_LIST
        + '[[expected]]\nconnection_type = "glue"\nreason = "r2"\nvalidations = ["c"]'
    )
    assert mc.load_expected_warnings(listed) == {
        "glue": {
            "listed_a": "the test identity has no access to these tables",
            "listed_b": "the test identity has no access to these tables",
            "c": "r2",
        }
    }


def test_checked_in_expected_warnings_are_well_formed():
    assert mc.DEFAULT_EXPECTED_WARNINGS.parent == SCRIPT.parent
    expected = mc.load_expected_warnings(mc.DEFAULT_EXPECTED_WARNINGS)
    assert expected, "the list is empty: remove the feature or add an entry"
    kebab = mc.re.compile(r"[a-z0-9]+(-[a-z0-9]+)*")
    for connection_type, validations in expected.items():
        assert kebab.fullmatch(connection_type), connection_type
        for name, reason in validations.items():
            assert mc.re.fullmatch(r"validate_[a-z0-9_]+", name), name
            assert reason == reason.strip() and len(reason) >= 10, name
    # No validation is listed twice for a connection type.
    blocks = mc.tomllib.loads(mc.DEFAULT_EXPECTED_WARNINGS.read_text())["expected"]
    listed = [(b["connection_type"], name) for b in blocks for name in b["validations"]]
    assert len(listed) == len(set(listed))


def test_checked_in_expected_warnings_content():
    expected = mc.load_expected_warnings(mc.DEFAULT_EXPECTED_WARNINGS)
    assert set(expected) == {"databricks-metastore-sql-warehouse", "bigquery"}
    assert (
        set(expected["databricks-metastore-sql-warehouse"])
        == DATABRICKS_SYSTEM_TABLE_CHECKS
    )
    assert list(expected["bigquery"]) == ["validate_external_table_access"]


# The Databricks validations that read system tables: the test identity has no access to
# them on purpose, so each warns on every run.
DATABRICKS_SYSTEM_TABLE_CHECKS = {
    "validate_query_log_table_access",
    "validate_query_log_table_statement_text",
    "validate_uc_direct_lineage_table_access",
    "validate_uc_direct_lineage_column_access",
    "validate_lakeflow_job_table_access",
    "validate_lakeflow_job_task_table_access",
    "validate_lakeflow_job_run_table_access",
    "validate_lakeflow_job_task_run_table_access",
    "validate_billing_usage_table_access",
    "validate_billing_list_prices_table_access",
    "validate_compute_warehouses_table_access",
    "validate_compute_warehouse_events_table_access",
    "validate_compute_clusters_table_access",
    "validate_compute_node_timeline_table_access",
    "validate_storage_table_metrics_history_table_access",
    "validate_storage_predictive_optimization_operations_history_table_access",
    "validate_lakeflow_pipelines_table_access",
    "validate_lakeflow_pipeline_update_timeline_table_access",
    "validate_lakeflow_pipeline_events_preview_table_access",
}


def databricks_warn_result(names):
    failed = [{"name": name, "outcome": mc.WARN} for name in names]
    return mc.Result("databricks-metastore-sql-warehouse", "conn-db", mc.WARN, failed)


def test_checked_in_list_makes_databricks_system_table_warnings_expected():
    expected = mc.load_expected_warnings(mc.DEFAULT_EXPECTED_WARNINGS)
    result = databricks_warn_result(sorted(DATABRICKS_SYSTEM_TABLE_CHECKS))
    mc.mark_expected(result, expected["databricks-metastore-sql-warehouse"])
    assert result.outcome == mc.EXPECTED
    assert all(f["outcome"] == mc.EXPECTED for f in result.failed_validations)


@pytest.mark.parametrize(
    "new_warning",
    [
        "validate_list_tables",
        # Close to a listed name, but not listed: matching is by exact name.
        "validate_billing_usage_table_access_v2",
        "validate_compute_table_access",
    ],
)
def test_checked_in_list_keeps_other_databricks_warnings_warn(new_warning):
    expected = mc.load_expected_warnings(mc.DEFAULT_EXPECTED_WARNINGS)
    result = databricks_warn_result(
        [*sorted(DATABRICKS_SYSTEM_TABLE_CHECKS), new_warning]
    )
    mc.mark_expected(result, expected["databricks-metastore-sql-warehouse"])
    assert result.outcome == mc.WARN
    assert result.failed_validations[0] == {"name": new_warning, "outcome": mc.WARN}


def test_run_validation_default_posts_no_body(fake, clock):
    fake.add("POST", "/api/v2/connections/conn-pg/validate", (202, run_payload()))
    api = mc.Api(BASE, "key-id", SECRET)
    assert mc.run_validation(api, "conn-pg", 100)["status"] == "completed"
    (call,) = fake.calls
    assert call[3] is None
    assert "Content-Type" not in call[2]


def test_run_validation_with_path_and_payload(fake, clock):
    # Shared with the customer harness (scripts/harness/validate_with_monte_carlo.py).
    fake.add("POST", "/api/v2/credentials/postgres/validate", (202, run_payload()))
    api = mc.Api(BASE, "key-id", SECRET)
    run = mc.run_validation(
        api, "", 100, "credentials/postgres/validate", {"deployment_id": "d"}
    )
    assert run["status"] == "completed"
    (call,) = fake.calls
    assert json.loads(call[3]) == {"deployment_id": "d"}
    assert call[2]["Content-Type"] == "application/json"


class _ProblemError(urllib.error.HTTPError):
    def __init__(self, body):
        super().__init__("https://x", 409, "Conflict", {}, None)
        self._body = body

    def read(self, *args):
        return self._body


@pytest.mark.parametrize(
    "body, code",
    [
        (
            b'{"code": "deployment_limit_reached", "detail": "x"}',
            "deployment_limit_reached",
        ),
        (b'{"code": "Not A Code"}', None),
        (b"<html>", None),
        (b"", None),
        (b"[]", None),
    ],
)
def test_problem_code(body, code):
    assert mc.problem_code(_ProblemError(body)) == code


def test_problem_code_without_a_body():
    error = urllib.error.HTTPError("https://x", 500, "Server Error", {}, None)
    error.fp = None
    assert mc.problem_code(error) is None


@pytest.mark.parametrize("method", ["GET", "POST"])
def test_http_refuses_redirects_so_the_key_stays_home(method):
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

    seen = []

    class Elsewhere(BaseHTTPRequestHandler):
        def _handle(self):
            seen.append(self.headers.get("Authorization"))
            self.send_response(200)
            self.send_header("Content-Length", "2")
            self.end_headers()
            self.wfile.write(b"{}")

        do_GET = do_POST = _handle

        def log_message(self, *args):
            pass

    other = ThreadingHTTPServer(("127.0.0.1", 0), Elsewhere)

    class Redirect(BaseHTTPRequestHandler):
        def _handle(self):
            self.send_response(302)
            self.send_header(
                "Location", f"http://127.0.0.1:{other.server_address[1]}/elsewhere"
            )
            self.send_header("Content-Length", "0")
            self.end_headers()

        do_GET = do_POST = _handle

        def log_message(self, *args):
            pass

    first = ThreadingHTTPServer(("127.0.0.1", 0), Redirect)
    for server in (first, other):
        threading.Thread(
            target=server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True
        ).start()
    try:
        with pytest.raises(mc.HttpError) as raised:
            mc.http(
                method,
                f"http://127.0.0.1:{first.server_address[1]}/api/v2/x",
                {"Authorization": "Bearer fake-id:fake-secret"},
                b"{}" if method == "POST" else None,
            )
    finally:
        first.shutdown()
        other.shutdown()
    assert raised.value.status == 302
    assert seen == []


def _verification_error(reason: str) -> ssl.SSLCertVerificationError:
    error = ssl.SSLCertVerificationError(1, f"certificate verify failed: {reason}")
    error.verify_message = reason  # set by the ssl module on a real failure
    return error


@pytest.mark.parametrize("wrapped", [True, False], ids=["URLError", "raw"])
def test_certificate_failure_is_not_retried(fake, clock, wrapped):
    error = _verification_error("unable to get local issuer certificate")
    fake.add(
        "GET",
        "/api/v2/deployments",
        urllib.error.URLError(error) if wrapped else error,
    )
    with pytest.raises(mc.CertificateError) as raised:
        mc.request_with_retry("GET", f"{BASE}/api/v2/deployments", {})
    assert isinstance(
        raised.value, mc.BackendError
    )  # callers that know BackendError only
    assert str(raised.value) == (
        "TLS certificate verification failed (unable to get local issuer certificate)"
    )
    assert raised.value.reason == "unable to get local issuer certificate"
    assert len(fake.calls) == 1
    assert clock.sleeps == []


def test_certificate_failure_without_a_reason(fake, clock):
    fake.add(
        "GET",
        "/api/v2/deployments",
        urllib.error.URLError(ssl.SSLCertVerificationError(1, "fake")),
    )
    with pytest.raises(mc.CertificateError) as raised:
        mc.request_with_retry("GET", f"{BASE}/api/v2/deployments", {})
    assert str(raised.value) == "TLS certificate verification failed"
    assert raised.value.reason == ""


def test_other_network_errors_are_still_retried(fake, clock):
    fake.add("GET", "/api/v2/deployments", urllib.error.URLError("reset"))
    with pytest.raises(mc.BackendError) as raised:
        mc.request_with_retry("GET", f"{BASE}/api/v2/deployments", {})
    assert not isinstance(raised.value, mc.CertificateError)
    assert len(fake.calls) == 4
