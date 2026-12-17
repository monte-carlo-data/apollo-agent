"""Runs inside the agent image, with the image's own Python, for scripts/harness/check_agent_image.py.

Passed as ``python -c <this source> <mode>``; never imported on the host. Stdlib only, plus the
agent itself in ``serve`` mode. Modes:

- ``serve``: serve the agent's HTTP entry point (``apollo.interfaces.generic.main:app``, the same
  Flask app the generic image runs) on 127.0.0.1 inside the container, with the stdlib WSGI
  server. Nothing is published outside the container: the execute endpoint has no
  authentication. Agent output goes to a log file on a tmpfs (memory only). With
  ``MCD_HARNESS_AGENT=egress`` (the egress agent's image, which has no HTTP execute endpoint)
  it serves the egress agent's own service instead, see ``egress_app``.
- ``request``: one HTTP call to that server. The request (which may carry the customer's
  credentials) is read from stdin, never from the command line, and the response is printed.
- ``info``: the image's integration manifest (connection types per integration) and selection.
- ``logs``: the end of the server's log.
- ``layout``: where the image keeps the installed ``apollo`` package and its custom build
  marker (the egress image installs apollo-agent as a package, not in its workdir).

Every mode except ``serve`` prints one result line: ``RESULT_MARKER`` followed by JSON.
"""

from __future__ import annotations

import json
import os
import sys
import time
import traceback
import urllib.error
import urllib.request
from typing import Any

RESULT_MARKER = "@@HARNESS-RESULT@@"
HOST = "127.0.0.1"
PORT = int(os.environ.get("MCD_HARNESS_PORT", "8080"))
LOG_DIR = "/tmp/mcd-harness"  # /tmp is a tmpfs mount, see check_agent_image.py
LOG_FILE = LOG_DIR + "/server.log"
FAILED_FILE = LOG_DIR + "/failed"  # written when the agent can't start
MANIFEST_PATH = "apollo/integrations/integrations.toml"
MARKER_PATH = "apollo/agent/custom_build"
SELECTION_ENV = "MCD_INTEGRATIONS"
AGENT_ENV = "MCD_HARNESS_AGENT"
EGRESS = "egress"
HEALTH_PATH = "/api/v1/test/health"
EXECUTE_PREFIX = "/api/v1/agent/execute/"
# The egress service's hooks egress_app calls: the one it runs for each execute operation from
# Monte Carlo, and the one that turns a failure into its answer.
EGRESS_HOOKS = ("_internal_execute_agent_operation", "_result_for_exception")


class HarnessStartError(Exception):
    """The agent can't be served, in the harness's own words (they carry no agent data)."""


def _stop_after(seconds: float) -> None:
    """End the container (``--rm`` removes it) even if the harness never does."""
    time.sleep(seconds)
    os._exit(0)


def serve() -> None:
    import threading

    max_seconds = float(os.environ.get("MCD_HARNESS_MAX_SECONDS", "3600"))
    threading.Thread(target=_stop_after, args=(max_seconds,), daemon=True).start()
    os.makedirs(LOG_DIR, exist_ok=True)
    log = open(LOG_FILE, "a", buffering=1, encoding="utf-8")
    # The agent's output (including native drivers writing to fd 1/2) goes to the log file.
    os.dup2(log.fileno(), 1)
    os.dup2(log.fileno(), 2)
    sys.stdout = sys.stderr = log
    from socketserver import ThreadingMixIn
    from wsgiref.simple_server import WSGIRequestHandler, WSGIServer, make_server

    class ThreadingServer(ThreadingMixIn, WSGIServer):
        # One thread per request: a connection check stuck in a driver's connect must not
        # hold up the next ones.
        daemon_threads = True

    class QuietHandler(WSGIRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            pass  # request lines carry no credentials, but they add nothing either

    try:
        if os.environ.get(AGENT_ENV) == EGRESS:
            app = egress_app()
        else:
            from apollo.interfaces.generic.main import app

        server = make_server(
            HOST, PORT, app, server_class=ThreadingServer, handler_class=QuietHandler
        )
    except BaseException as exc:
        # Stay up, so the harness can still read the log; requests see the failure at once.
        traceback.print_exc()
        with open(FAILED_FILE, "w", encoding="utf-8") as failed:
            if isinstance(exc, HarnessStartError):
                failed.write(str(exc))
        while True:
            time.sleep(3600)
    print(f"harness: serving the agent on {HOST}:{PORT}", flush=True)
    server.serve_forever()


def egress_app() -> Any:
    """The egress agent's service, built as its entry point (hermes/agent/main.py) builds it,
    behind the two HTTP calls the harness makes.

    Its entry point can't be served: importing it starts the service, which polls Monte Carlo
    for operations. Here the service is never started and its log shipping is off, so nothing
    reaches Monte Carlo. Execute calls go through the hook the service runs for each execute
    operation Monte Carlo sends (credentials resolved, then the agent), and a failure is
    answered as the service answers Monte Carlo.
    """
    os.environ["MCD_IN_PROCESS_LOGS_ENABLED"] = "false"
    # In the egress image only: hermes and the egress service are not in this repository.
    from apollo.agent.logging_utils import LoggingUtils
    from apollo.common.agent.serde import decode_dictionary  # type: ignore
    from apollo.egress.agent.config.config_manager import ConfigurationManager  # type: ignore
    from apollo.egress.agent.config.local_config import LocalConfig  # type: ignore
    from hermes.agent.custom_build import apply_custom_build_selection  # type: ignore
    from hermes.agent.service.on_prem_service import OnPremService  # type: ignore

    apply_custom_build_selection()
    service = OnPremService(
        config_manager=ConfigurationManager(persistence=LocalConfig(prefix="MCD")),
        logging_utils=LoggingUtils(),
    )
    missing = [
        hook for hook in EGRESS_HOOKS if not callable(getattr(service, hook, None))
    ]
    if missing:
        raise HarnessStartError(
            f"the egress agent's service has no {', '.join(missing)}: this harness does not"
            " support this version of the egress agent"
        )

    def app(environ: dict[str, Any], start_response: Any) -> list[bytes]:
        method, path = environ["REQUEST_METHOD"], environ.get("PATH_INFO", "")
        status = "200 OK"
        if method == "GET" and path == HEALTH_PATH:
            body = service.health_information(trace_id=None)
        elif method == "POST" and path.startswith(EXECUTE_PREFIX):
            length = int(environ.get("CONTENT_LENGTH") or 0)
            spec = json.loads(environ["wsgi.input"].read(length) or b"{}")
            event = {
                "path": path,
                "credentials": spec.get("credentials") or {},
                "operation": spec.get("operation"),
            }
            try:
                body = service._internal_execute_agent_operation(
                    decode_dictionary(event)
                )
            except Exception as exc:
                body = service._result_for_exception(exc)
        else:
            status, body = "404 Not Found", {"error": f"no route {method} {path}"}
        data = json.dumps(body, default=str).encode()
        start_response(
            status,
            [("Content-Type", "application/json"), ("Content-Length", str(len(data)))],
        )
        return [data]

    return app


def request() -> dict[str, Any]:
    spec = json.loads(sys.stdin.read())
    body = spec.get("body")
    data = None if body is None else json.dumps(body).encode()
    deadline = time.monotonic() + float(spec.get("wait", 0))
    while True:
        req = urllib.request.Request(
            f"http://{HOST}:{PORT}{spec['path']}",
            data=data,
            method=spec.get("method", "GET"),
            headers={"Content-Type": "application/json"},
        )
        try:
            with urllib.request.urlopen(
                req, timeout=float(spec.get("timeout", 60))
            ) as resp:
                return _response(resp.status, resp.read())
        except urllib.error.HTTPError as exc:
            return _response(exc.code, exc.read())
        except TimeoutError:
            return {"error": f"no answer within {spec.get('timeout', 60)}s (--timeout)"}
        except (urllib.error.URLError, ConnectionError) as exc:
            if os.path.exists(FAILED_FILE):
                with open(FAILED_FILE, encoding="utf-8", errors="replace") as failed:
                    reason = failed.read().strip()
                return {
                    "error": (
                        f"the agent failed to start: {reason}"
                        if reason
                        else "the agent failed to start (see its log)"
                    )
                }
            if time.monotonic() >= deadline:
                return {"error": f"agent not reachable: {exc}"}
            time.sleep(1)


def _response(status: int, raw: bytes) -> dict[str, Any]:
    text = raw.decode("utf-8", errors="replace")
    try:
        return {"status": status, "json": json.loads(text)}
    except ValueError:
        # Whole: the host redacts it before cutting anything (a cut secret can't be matched).
        return {"status": status, "text": text}


def info() -> dict[str, Any]:
    import tomllib  # the image's Python (3.13+)

    with open(_installed(MANIFEST_PATH), "rb") as f:
        manifest = tomllib.load(f)
    return {
        "selection": os.environ.get(SELECTION_ENV),
        "core": list(manifest.get("core", {}).get("connection_types", [])),
        "integrations": {
            name: list(entry.get("connection_types", []))
            for name, entry in manifest.get("integrations", {}).items()
        },
    }


def _package_root() -> str:
    """The directory holding the ``apollo`` package the image's Python imports."""
    import importlib.util

    spec = importlib.util.find_spec("apollo.agent")  # imports the apollo namespace only
    if spec is None or not spec.submodule_search_locations:
        raise RuntimeError("the apollo agent package is not installed in this image")
    return os.path.dirname(os.path.dirname(list(spec.submodule_search_locations)[0]))


def _installed(path: str) -> str:
    """``path`` under the workdir (apollo-agent's own images), else in the installed package."""
    return path if os.path.exists(path) else os.path.join(_package_root(), path)


def layout() -> dict[str, Any]:
    root = _package_root()
    marker = os.path.join(root, MARKER_PATH)
    try:
        with open(marker, encoding="utf-8") as f:
            content: str | None = f.read()
    except FileNotFoundError:
        content = None
    import importlib.util

    # The egress agent's own package, next to the workdir: absent from apollo-agent's images.
    egress = (
        importlib.util.find_spec("hermes") is not None
        and importlib.util.find_spec("hermes.agent") is not None
    )
    return {"package_root": root, "marker": content, "egress": egress}


def logs() -> dict[str, Any]:
    try:
        with open(LOG_FILE, encoding="utf-8", errors="replace") as f:
            return {"log": f.read()}  # whole, for the same reason
    except OSError as exc:
        return {"log": f"(no server log: {exc})"}


def main() -> None:
    mode = sys.argv[1]
    if mode == "serve":
        serve()
        return
    try:
        result = {"request": request, "info": info, "logs": logs, "layout": layout}[
            mode
        ]()
    except Exception as exc:
        result = {"error": f"{type(exc).__name__}: {exc}"}
    print(RESULT_MARKER + json.dumps(result), flush=True)


if __name__ == "__main__":
    main()
