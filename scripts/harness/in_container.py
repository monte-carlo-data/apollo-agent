"""Runs inside the agent image, with the image's own Python, for scripts/harness/check_agent_image.py.

Passed as ``python -c <this source> <mode>``; never imported on the host. Stdlib only, plus the
agent itself in ``serve`` mode. Modes:

- ``serve``: serve the agent's HTTP entry point (``apollo.interfaces.generic.main:app``, the same
  Flask app the proxied image runs) on 127.0.0.1 inside the container, with the stdlib WSGI
  server. Nothing is published outside the container: the execute endpoint has no
  authentication. Agent output goes to a log file on a tmpfs (memory only). With
  ``MCD_HARNESS_AGENT=egress`` (the egress agent's image, which has no HTTP execute endpoint)
  it serves the egress agent's own entry point for this harness instead, see ``egress_app``.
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
# The egress agent's entry point for this harness, and the first egress agent release with it.
EGRESS_ENTRY_POINT = "hermes.agent.harness"
EGRESS_MIN_VERSION = "0.6.9"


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
    """The egress agent's own harness entry point (``hermes.agent.harness.build_app``).

    The egress image's command can't be served: it starts the service, which polls Monte Carlo
    for operations. The egress agent ships an entry point for this harness instead, which
    builds the service without starting it and answers the harness's health and execute calls
    the way the service handles Monte Carlo's operations, so nothing reaches Monte Carlo.
    """
    try:
        # In the egress image only: hermes is not in this repository.
        from hermes.agent.harness import build_app  # type: ignore
    except ModuleNotFoundError as exc:
        if exc.name not in ("hermes.agent.harness", "hermes.agent", "hermes"):
            raise
        raise HarnessStartError(
            f"this egress agent version is not supported by the harness: it has no"
            f" {EGRESS_ENTRY_POINT} (egress agent {EGRESS_MIN_VERSION} or later)"
        ) from None
    return build_app()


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
    # Its harness entry point: absent from egress agents older than EGRESS_MIN_VERSION.
    harness = egress and importlib.util.find_spec(EGRESS_ENTRY_POINT) is not None
    return {
        "package_root": root,
        "marker": content,
        "egress": egress,
        "harness": harness,
    }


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
