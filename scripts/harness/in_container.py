"""Runs inside the agent image, with the image's own Python, for scripts/harness/check_agent_image.py.

Passed as ``python -c <this source> <mode>``; never imported on the host. Stdlib only, plus the
agent itself in ``serve`` mode. Modes:

- ``serve``: serve the agent's HTTP entry point (``apollo.interfaces.generic.main:app``, the same
  Flask app the generic image runs) on 127.0.0.1 inside the container, with the stdlib WSGI
  server. Nothing is published outside the container: the execute endpoint has no
  authentication. Agent output goes to a log file on a tmpfs (memory only).
- ``request``: one HTTP call to that server. The request (which may carry the customer's
  credentials) is read from stdin, never from the command line, and the response is printed.
- ``info``: the image's integration manifest (connection types per integration) and selection.
- ``logs``: the end of the server's log.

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
SELECTION_ENV = "MCD_INTEGRATIONS"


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
        from apollo.interfaces.generic.main import app

        server = make_server(
            HOST, PORT, app, server_class=ThreadingServer, handler_class=QuietHandler
        )
    except BaseException:
        # Stay up, so the harness can still read the log; requests see the failure at once.
        traceback.print_exc()
        open(FAILED_FILE, "w").close()
        while True:
            time.sleep(3600)
    print(f"harness: serving the agent on {HOST}:{PORT}", flush=True)
    server.serve_forever()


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
                return {"error": "the agent failed to start (see its log)"}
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

    with open(MANIFEST_PATH, "rb") as f:
        manifest = tomllib.load(f)
    return {
        "selection": os.environ.get(SELECTION_ENV),
        "core": list(manifest.get("core", {}).get("connection_types", [])),
        "integrations": {
            name: list(entry.get("connection_types", []))
            for name, entry in manifest.get("integrations", {}).items()
        },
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
        result = {"request": request, "info": info, "logs": logs}[mode]()
    except Exception as exc:
        result = {"error": f"{type(exc).__name__}: {exc}"}
    print(RESULT_MARKER + json.dumps(result), flush=True)


if __name__ == "__main__":
    main()
