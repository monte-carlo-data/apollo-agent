"""A stand-in for the ``docker`` CLI, for tests/test_image_checks_harness.py (no Docker needed).

It answers the calls scripts/harness/check_agent_image.py and scripts/image_checks/check_image.py
make, as an agent image built with ``MCD_INTEGRATIONS=postgres`` would. The agent it plays leaks
the credentials it receives into its error message, stack trace and log, so the test can prove
that the harness redacts them. It exits 99 when a credential shows up in its own arguments.

Environment: ``FAKE_DOCKER_SECRET`` (the credential the test uses), ``FAKE_DOCKER_CALLS`` (a file
to append each call's arguments to, outside the directory the test scans).
"""

import json
import os
import sys

RESULT = "@@IMAGE-CHECK-RESULT@@"
HARNESS_RESULT = "@@HARNESS-RESULT@@"


def emit(marker: str, data: dict) -> None:
    print(marker + json.dumps(data))


def probe(request: dict) -> None:
    mode = request["mode"]
    if mode == "build-info":
        emit(
            RESULT,
            {
                "selection": "postgres",
                "integrations": {"postgres": ["psycopg2"], "mysql": ["pymysql"]},
                "marker": {"exists": True, "content": "postgres\n"},
            },
        )
    elif mode == "imports":
        emit(
            RESULT,
            {
                "imports": [{"name": m, "ok": True} for m in request["modules"]],
                "probes": [],
                "absent": [{"name": m, "ok": True} for m in request.get("absent", [])],
            },
        )
    elif mode == "ldd":
        emit(RESULT, {"missing": [], "scanned": 3, "tool": "ldd"})
    elif mode == "http-health":
        emit(RESULT, {"status": 200, "version": "0.0.0-test", "build": "1"})


def harness(mode: str, stdin: str) -> None:
    if mode == "info":
        emit(
            HARNESS_RESULT,
            {
                "selection": "postgres",
                "core": ["http", "storage"],
                "integrations": {
                    "postgres": ["postgres", "redshift"],
                    "mysql": ["mysql"],
                },
            },
        )
        return
    if mode == "logs":
        emit(HARNESS_RESULT, {"log": f"agent log: connecting with {SECRET}\n"})
        return
    request = json.loads(stdin)
    path = request["path"]
    if path == "/api/v1/test/health":
        body = {
            "version": "0.0.0-test",
            "build": "1",
            "platform_info": {
                "custom_build": True,
                "custom_build_integrations": ["postgres"],
            },
            "env": {"MCD_INTEGRATIONS": "postgres"},
            "warnings": [],
        }
    elif "/mysql/" in path:
        body = {
            "__mcd_error__": "mysql is not available in this agent image",
            "__mcd_error_type__": "IntegrationNotAvailableError",
        }
    else:
        credentials = request["body"]["credentials"]
        password = credentials["connect_args"]["password"]
        body = {
            "__mcd_error__": f'connection failed: password "{password}" rejected',
            "__mcd_error_type__": "OperationalError",
            "__mcd_stack_trace__": [
                f"  File x, in connect\n    dsn={json.dumps(credentials)}"
            ],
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
    if SECRET and any(SECRET in a for a in args):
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
        print("fakecontainer")
        return 0
    if "-c" in args:
        last = args[-1]
        if last in ("serve", "request", "info", "logs"):
            harness(last, stdin)
        else:
            probe(json.loads(last))
        return 0
    if command == "run":  # check_image's version check etc.
        return 0
    print(f"fake docker: unexpected call {args[:3]}", file=sys.stderr)
    return 1


SECRET = os.environ.get("FAKE_DOCKER_SECRET", "")

if __name__ == "__main__":
    sys.exit(main())
