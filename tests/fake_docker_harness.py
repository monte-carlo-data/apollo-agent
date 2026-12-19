"""A stand-in for the ``docker`` CLI, for tests/test_image_checks_harness.py (no Docker needed).

It answers the calls scripts/harness/check_agent_image.py and scripts/image_checks/check_image.py
make, as an agent image built with ``MCD_INTEGRATIONS=postgres`` would. The agent it plays leaks
the credentials it receives into its error message (raw, as a Python repr and as JSON), its stack
trace and its log, so the test can prove that the harness redacts them. It exits 99 when a
credential shows up in its own arguments.

Environment:
- ``FAKE_DOCKER_WATCHED``: JSON list of the credential values the test uses (echoed by the agent
  it plays, refused on its own command line);
- ``FAKE_DOCKER_CALLS``: a file to append each call's arguments to, outside the directory the test
  scans;
- ``FAKE_DOCKER_PLATFORM``: what ``image inspect`` reports (default linux/amd64);
- ``FAKE_DOCKER_MODE``: ``start-fails`` (the agent container can't be created), ``health-empty``
  (health answers ``{}``), ``refusal-succeeds`` (a left-out connection type is served),
  ``egress`` (an egress agent image: the agent package and its marker under site-packages, no
  MCD_INTEGRATIONS in the image, the selection under health's ``parameters``),
  ``egress-no-package`` (an egress image whose agent package can't be found),
  ``egress-old`` (an egress image from before the harness entry point, hermes.agent.harness),
  ``no-entry-point`` (an image without apollo.interfaces, such as an egress image checked as
  another target).
"""

import json
import os
import sys

RESULT = "@@IMAGE-CHECK-RESULT@@"
HARNESS_RESULT = "@@HARNESS-RESULT@@"
# Named without "secret": the values are fake, and echoing them is what this stand-in is for.
WATCHED = json.loads(os.environ.get("FAKE_DOCKER_WATCHED", "[]"))
MODE = os.environ.get("FAKE_DOCKER_MODE", "")
SELECTION = os.environ.get("FAKE_DOCKER_SELECTION", "postgres").split(",")
INTEGRATIONS = {  # integration: (connection types, driver modules)
    "postgres": (["postgres", "redshift"], ["psycopg2"]),
    "mysql": (["mysql"], ["pymysql"]),
    "oracle": (["oracle"], ["oracledb"]),
    "bigquery": (["bigquery"], ["googleapiclient"]),
    "looker": (["looker"], ["looker_sdk"]),
}
SERVED = {t for name in SELECTION for t in INTEGRATIONS[name][0]}
EGRESS = MODE.startswith("egress")
PACKAGE_ROOT = "/app/.venv/lib/python3.13/site-packages"
HARNESS_ENTRY = "hermes.agent.harness"
OLD_EGRESS = "this egress agent version is not supported by the harness"


def option(args: list, flag: str) -> list:
    """Every value given to ``flag`` in a docker command line."""
    return [args[i + 1] for i, a in enumerate(args[:-1]) if a == flag]


def egress_selection(args: list):
    """An egress image's selection: none in the image, only what the command line sets."""
    for value in option(args, "-e"):
        if value.startswith("MCD_INTEGRATIONS="):
            return value.split("=", 1)[1]
    return None


def emit(marker: str, data: dict) -> None:
    print(marker + json.dumps(data))


def probe(request: dict, args: list) -> None:
    mode = request["mode"]
    if mode == "build-info":
        selection = ",".join(SELECTION)
        marker = {"exists": True, "content": selection + "\n"}
        if EGRESS:  # the marker is in the installed package, read from the workdir
            selection = egress_selection(args)
            if option(args, "-w") != [PACKAGE_ROOT]:
                marker = {"exists": False}
        emit(
            RESULT,
            {
                "selection": selection,
                "integrations": {k: v[1] for k, v in INTEGRATIONS.items()},
                "marker": marker,
            },
        )
    elif mode == "imports":
        emit(
            RESULT,
            {
                "imports": [
                    (
                        {"name": m, "ok": False, "error": f"No module named '{m}'"}
                        if MODE == "egress-old" and m == HARNESS_ENTRY
                        else {"name": m, "ok": True}
                    )
                    for m in request["modules"]
                ],
                "probes": [],
                "absent": [{"name": m, "ok": True} for m in request.get("absent", [])],
            },
        )
    elif mode == "ldd":
        emit(RESULT, {"missing": [], "scanned": 3, "tool": "ldd"})
    elif mode == "http-health":
        emit(RESULT, {"status": 200, "version": "0.0.0-test", "build": "1"})


def leak(credentials: dict) -> str:
    password = credentials.get("connect_args", {}).get("password")
    return (
        f'connection failed: password "{password}" rejected;'
        f" options {credentials!r}; as json {json.dumps(credentials)}"
    )


def leaves(value) -> list:
    if isinstance(value, dict):
        return [x for v in value.values() for x in leaves(v)]
    if isinstance(value, list):
        return [x for v in value for x in leaves(v)]
    return [value]


def echo_forms(value) -> list[str]:
    """Every way a careless driver might echo a credential (the hostile mode)."""
    import base64
    import codecs
    import urllib.parse

    text = str(value)
    forms = [
        text,
        repr(text),
        json.dumps(text),
        json.dumps(text, ensure_ascii=False),
        urllib.parse.quote(text),
        urllib.parse.quote(text, safe=""),
        urllib.parse.quote_plus(text).lower(),
        base64.b64encode(text.encode()).decode(),
        base64.b64encode(b"user:" + text.encode()).decode(),
        "Basic " + base64.b64encode(b"ab:" + text.encode()).decode(),
        text.encode().hex(),
        text.upper(),
        text.lower(),
    ]
    for decode in (
        lambda t: base64.b64decode(t, validate=True).decode(),
        lambda t: urllib.parse.unquote(t),
        lambda t: codecs.decode(t, "unicode_escape"),
        lambda t: json.loads(t),
    ):
        try:
            decoded = decode(text)
        except Exception:  # noqa: BLE001 - not that encoding
            continue
        if isinstance(decoded, str) and decoded != text:
            forms.append(decoded)
    return forms


def hostile(credentials: dict) -> dict:
    forms = [f for v in leaves(credentials) for f in echo_forms(v)]
    numbers = [v for v in leaves(credentials) if isinstance(v, int)]
    return {
        "__mcd_error__": "hostile-echo " + " | ".join(forms),
        "__mcd_error_type__": "OperationalError",
        "__mcd_stack_trace__": ["hostile-echo " + f for f in forms],
        "__mcd_details__": {f: numbers for f in forms},
    }


def harness(mode: str, stdin: str) -> None:
    if mode == "layout":
        if MODE == "egress-no-package":
            emit(HARNESS_RESULT, {"error": "RuntimeError: no apollo agent package"})
        else:
            marker = ",".join(SELECTION) + "\n"
            emit(
                HARNESS_RESULT,
                {
                    "package_root": PACKAGE_ROOT,
                    "marker": marker,
                    "egress": EGRESS,
                    "harness": EGRESS and MODE != "egress-old",
                },
            )
        return
    if mode == "info":
        emit(
            HARNESS_RESULT,
            {
                "selection": ",".join(SELECTION),
                "core": ["http", "storage"],
                "integrations": {k: v[0] for k, v in INTEGRATIONS.items()},
                **json.loads(os.environ.get("FAKE_DOCKER_INFO", "{}")),
            },
        )
        return
    if mode == "logs":
        log = "agent log: connecting with " + " ".join(
            f for value in WATCHED for f in echo_forms(value)
        )
        if MODE == "no-entry-point":
            log += "\nModuleNotFoundError: No module named 'apollo.interfaces'"
        emit(HARNESS_RESULT, {"log": log})
        return
    request = json.loads(stdin)
    path = request["path"]
    if MODE == "no-entry-point":
        emit(HARNESS_RESULT, {"error": "the agent failed to start (see its log)"})
        return
    if MODE == "egress-old":
        error = f"the agent failed to start: {OLD_EGRESS}: it has no {HARNESS_ENTRY}"
        emit(HARNESS_RESULT, {"error": error})
        return
    if path == "/api/v1/test/health" and EGRESS:
        body = {
            "platform": "Generic",
            "version": "0.0.0-test",
            "build": "1",
            "env": {"PYTHON_VERSION": "3.13"},
            "parameters": {"MCD_INTEGRATIONS": ",".join(SELECTION)},
            "platform_info": {
                "custom_build": True,
                "custom_build_integrations": sorted(SELECTION),
            },
        }
    elif path == "/api/v1/test/health":
        body: dict = {
            "version": json.loads(
                os.environ.get("FAKE_DOCKER_HEALTH_VERSION", '"0.0.0-test"')
            ),
            "build": "1",
            "platform_info": {
                "custom_build": True,
                "custom_build_integrations": sorted(SELECTION),
            },
            "env": {"MCD_INTEGRATIONS": ",".join(SELECTION)},
            "warnings": [],
        }
        body.update(json.loads(os.environ.get("FAKE_DOCKER_HEALTH", "{}")))
        if MODE == "health-empty":
            body = {}
    elif path.split("/")[-2] not in SERVED:
        body = {
            "__mcd_error__": "not available in this agent image",
            "__mcd_error_type__": "IntegrationNotAvailableError",
        }
        if MODE == "refusal-succeeds":
            body = {"__mcd_result__": {"ok": True}}
    elif path.split("/")[-2] in ("bigquery", "looker"):
        # Lazy clients: building one succeeds whatever the credentials; only an
        # authenticated call (bigquery's projects().list) finds them wrong.
        commands = json.dumps(request["body"]["operation"]["commands"])
        if '"projects"' in commands and "FAKE_DOCKER_BQ_RESULT" in os.environ:
            body = {"__mcd_result__": json.loads(os.environ["FAKE_DOCKER_BQ_RESULT"])}
        elif '"projects"' in commands:
            body = {
                "__mcd_error__": "invalid_grant: Invalid grant: account not found",
                "__mcd_error_type__": "RefreshError",
            }
        else:
            body = {"__mcd_result__": {"ok": True}}
    elif "FAKE_DOCKER_RESULT" in os.environ:
        body = {"__mcd_result__": json.loads(os.environ["FAKE_DOCKER_RESULT"])}
    elif MODE == "hostile":
        body = hostile(request["body"]["credentials"])
    elif MODE == "error-type-echo":  # an agent-chosen error type carrying the secret
        secret = request["body"]["credentials"]["connect_args"]["password"]
        body = {"__mcd_error__": "x", "__mcd_error_type__": str(secret)[:30]}
    elif MODE == "plain-error":  # a stock agent's error: no error type
        body = {"__mcd_error__": "something went wrong"}
    elif MODE == "result-not-ok":
        body = {"__mcd_result__": {"ok": False}}
    elif MODE == "deep" and request["body"]["credentials"].get("deep"):
        print(HARNESS_RESULT + "[" * 100000 + "]" * 100000)
        return
    else:
        credentials = request["body"]["credentials"]
        body = {
            "__mcd_error__": leak(credentials),
            "__mcd_error_type__": "OperationalError",
            "__mcd_stack_trace__": [f"  File x, in connect\n    {leak(credentials)}"],
        }
    emit(HARNESS_RESULT, {"status": 200, "json": body})


def main() -> int:
    args = sys.argv[1:]
    # Only `exec -i` gets input; other calls inherit stdin, which must not be read.
    stdin = sys.stdin.read() if args[:2] == ["exec", "-i"] else ""
    if os.environ.get("FAKE_DOCKER_CALLS"):
        with open(os.environ["FAKE_DOCKER_CALLS"], "a") as f:
            f.write(
                json.dumps([a if len(a) < 200 else "<script>" for a in args]) + "\n"
            )
    if any(value in arg for value in WATCHED if len(value) > 4 for arg in args):
        print(
            "fake docker: a credential was passed on the command line", file=sys.stderr
        )
        return 99
    command = args[0]
    if args[:2] == ["image", "inspect"]:
        print(os.environ.get("FAKE_DOCKER_PLATFORM", "linux/amd64"))
        return 0
    if command in ("image", "rm", "network", "logs"):
        return 0
    if command == "run" and "-d" in args:
        if MODE == "start-fails" and args[-1] == "serve":
            print(
                "docker: Error response from daemon: fake start failure",
                file=sys.stderr,
            )
            return 125
        print("fakecontainer")
        return 0
    if "-c" in args:
        last = args[-1]
        if last in ("serve", "request", "info", "logs", "layout"):
            harness(last, stdin)
        else:
            probe(json.loads(last), args)
        return 0
    if command == "run":  # check_image's version check etc.
        return 0
    print(f"fake docker: unexpected call {args[:3]}", file=sys.stderr)
    return 1


if __name__ == "__main__":
    sys.exit(main())
