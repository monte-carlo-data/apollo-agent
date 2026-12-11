#!/usr/bin/env python3
"""Check an agent image you built before you deploy it (test harness, stage 1).

Usage:
    python3 scripts/harness/check_agent_image.py --image my-agent:generic --target generic \\
        [--integrations snowflake,postgres] [--connections connections.json] \\
        [--network NAME] [--json result.json] [--verbose]

Runs on your machine or CI with Docker and Python 3.9+ (stdlib only). Needs no Monte Carlo
account and sends nothing to Monte Carlo. See docs/image-harness.md.

Static checks (no credentials): the image contract checks of scripts/image_checks/check_image.py
(the selected integrations' drivers import and their native libraries load, the others are
absent, the custom build marker matches, the image's own entry point answers health); then the
agent's HTTP entry point is started inside the image and must answer health, report the
selection it was built with (``--integrations``, when given, must match it) and refuse a
connection type it was built without.

Connection checks (optional, ``--connections``): for each connection in the file, the agent
running in the image opens a connection to your data source with your credentials, the same
first step Monte Carlo's connection validation runs, and the result is reported with the
agent's error. Credentials are read from the environment or files the connections file points
to, sent only to the local container over its loopback interface, never written to disk, and
redacted from every output.

Exit status: 0 when nothing failed (warnings allowed), 1 when a check failed, 2 for a usage or
configuration error.
"""

from __future__ import annotations

import argparse
import base64
import contextlib
import io
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import time
import traceback
import urllib.parse
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, TextIO

HERE = Path(__file__).resolve().parent
IMAGE_CHECKS_DIR = HERE.parent / "image_checks"
IN_CONTAINER_SOURCE = (HERE / "in_container.py").read_text()
RESULT_MARKER = "@@HARNESS-RESULT@@"
SCHEMA_VERSION = 1
TARGETS = ("generic", "aws_proxied", "cloudrun", "lambda", "azure")
IMAGE_CHECKS = ("selection", "imports", "ldd", "health")
SELECTION_ENV = "MCD_INTEGRATIONS"
PLATFORM = "linux/amd64"
ALL_INTEGRATIONS = "all"
# The agent container's /tmp, where the agent writes its own temporary credential files (CA
# certificates, keys) and the harness keeps the agent's log: memory only.
TMPFS = "/tmp"
INTEGRATION_NOT_AVAILABLE = "IntegrationNotAvailableError"
CONNECTION_TYPE_RE = re.compile(r"^[a-z0-9][a-z0-9_-]*$")
# The agent's own no-op: Monte Carlo's connection validation sends it to force the agent to
# create the client, which opens the connection (and authenticates) for database drivers.
VALIDATE_COMMANDS = [
    {"target": "__utils", "method": "build_dict", "kwargs": {"ok": True}}
]
VALIDATE_RESULT = {"ok": True}
# Connection types whose client authenticates when it is built (a driver's connect, or a login
# in the agent's credential transforms): the no-op above fails on wrong credentials.
AUTHENTICATED_ON_BUILD = frozenset(
    {
        "snowflake",
        "databricks",
        "postgres",
        "redshift",
        "sql-server",
        "azure-sql-database",
        "azure-dedicated-sql-pool",
        "microsoft-fabric",
        "oracle",
        "db2",
        "teradata",
        "sap-hana",
        "motherduck",
        "mysql",
        "clickhouse",
        "salesforce-crm",
        "informatica",
        "informatica-v2",
        "mulesoft",
    }
)
# ... except with a ready-made session, which these clients use without logging in.
SESSION_KEYS = ("session_id",)


def verifies_on_build(connection_type: str, credentials: dict[str, Any]) -> bool:
    """Whether building the client for these credentials proves they are right."""
    if connection_type not in AUTHENTICATED_ON_BUILD:
        return False
    args = credentials.get("connect_args")
    fields = {**credentials, **(args if isinstance(args, dict) else {})}
    return not any(fields.get(key) for key in SESSION_KEYS)


# Types whose client authenticates lazily, with a cheap call that needs no permission beyond
# being authenticated; it runs after the no-op. BigQuery: list at most one project the
# credentials can see (an empty list is fine).
AUTHENTICATED_CALLS: dict[str, list[dict[str, Any]]] = {
    "bigquery": [
        {
            "method": "projects",
            "next": {
                "method": "list",
                "kwargs": {"maxResults": 1},
                "next": {"method": "execute"},
            },
        }
    ],
}
# An upper bound on the integrations in an image's manifest, for the container's time limit.
MAX_INTEGRATIONS = 64
# Secrecy is decided by key. Credential values under these keys are connection settings, shown
# in output whatever their length; every other value is a secret: redacted from the output, and
# refused when too short to redact reliably. Keys are compared without case, "_", "-" or ".", so
# "trust_server_certificate" and "TrustServerCertificate" are the same key. Values read with
# {"$env": ...} or {"$file": ...} are secrets whatever their key. Listed in docs/image-harness.md.
NON_SECRET_KEYS = frozenset(
    {
        # where
        "host",
        "hostname",
        "server",
        "port",
        "account",
        "region",
        "location",
        "projectid",
        "project",
        "httppath",
        "catalog",
        "db",
        "dbname",
        "database",
        "schema",
        "warehouse",
        # who (an identity, not a secret)
        "user",
        "username",
        "uid",
        "role",
        # how
        "driver",
        "protocol",
        "authenticator",
        "sslmode",
        "ssl",
        "usessl",
        "tls",
        "encrypt",
        "trustservercertificate",
        "verify",
        "verifyssl",
        "autocommit",
        "keepalives",
        "keepalivescount",
        "applicationname",
        "type",
    }
)
# ... and keys ending with one of these (timeouts, retries, intervals).
NON_SECRET_KEY_SUFFIXES = ("timeout", "seconds", "retries", "interval", "idle")


def is_secret_key(key: str | None) -> bool:
    name = re.sub(r"[_\-.\s]", "", (key or "").lower())
    return not (name in NON_SECRET_KEYS or name.endswith(NON_SECRET_KEY_SUFFIXES))


# Key/value pairs inside a secret string (ODBC or JDBC connection strings, query strings).
SECRET_PART_RE = re.compile(r"(?:^|[;&?\s])([A-Za-z_][\w.-]*)=([^;&\s]+)")
URL_PASSWORD_RE = re.compile(r"://[^/:@\s]+:([^@/\s]+)@")
MIN_SECRET_LENGTH = 4
REDACTED = "[REDACTED]"

PASS, WARN, FAIL, SKIP = "pass", "warn", "fail", "skip"
# Check fields the harness sets from its own vocabulary (ids embed connection names that are
# redacted when the check is made).
STRUCTURAL_FIELDS = frozenset({"id", "kind", "status"})


class ConfigError(Exception):
    """A usage or configuration problem: exit status 2. Messages never carry secret values."""


# -- redaction ---------------------------------------------------------------------------------


class Redactor:
    """Replaces every known secret in a text, in every form the harness knows of.

    A secret is expanded into pieces that may be echoed on their own: each line of a multi-line
    value (a private key), the values of ``key=value`` pairs (connection strings), a URL's
    password, and the leaves of a JSON value. Each piece is matched raw, JSON-escaped (once and
    twice), as a Python repr, URL-encoded and base64-encoded. A secret transformed any other way
    by a driver (hashed, re-encoded, partly echoed) can't be recognised.
    """

    def __init__(self) -> None:
        self._forms: list[str] = []

    def add(self, secret: str) -> None:
        pieces = self._pieces(secret)
        forms = {form for piece in pieces for form in self._forms_of(piece)}
        forms = {form for form in forms if len(form) >= MIN_SECRET_LENGTH}
        self._forms = sorted(set(self._forms) | forms, key=len, reverse=True)

    @staticmethod
    def _pieces(secret: str) -> set[str]:
        pieces = {secret, secret.strip()}
        pieces |= {line.strip() for line in secret.splitlines()}
        for key, value in SECRET_PART_RE.findall(secret):
            if is_secret_key(key):
                pieces.add(value.strip("{}'\""))
        pieces |= set(URL_PASSWORD_RE.findall(secret))
        try:
            parsed = json.loads(secret)
        except ValueError:
            parsed = None
        if isinstance(parsed, (dict, list)):
            for leaf in _leaves(parsed):
                pieces |= Redactor._pieces(leaf)
        return {piece for piece in pieces if len(piece) >= MIN_SECRET_LENGTH}

    @staticmethod
    def _forms_of(piece: str) -> set[str]:
        raw = piece.encode("utf-8")
        return {
            piece,
            json.dumps(piece)[1:-1],
            json.dumps(json.dumps(piece))[1:-1],
            repr(piece)[1:-1],
            urllib.parse.quote(piece, safe=""),
            urllib.parse.quote_plus(piece),
            base64.b64encode(raw).decode().rstrip("="),
            base64.urlsafe_b64encode(raw).decode().rstrip("="),
        }

    def __call__(self, text: str) -> str:
        for form in self._forms:
            text = text.replace(form, REDACTED)
        return text

    def deep(self, value: Any) -> Any:
        """``value`` with every string value in it redacted; keys and structure unchanged.

        Keys are the agent's field names (``__mcd_error__``), never credentials.
        """
        if isinstance(value, str):
            return self(value)
        if isinstance(value, dict):
            return {k: self.deep(v) for k, v in value.items()}
        if isinstance(value, list):
            return [self.deep(v) for v in value]
        return value


def _leaves(value: Any) -> list[str]:
    if isinstance(value, dict):
        return [leaf for v in value.values() for leaf in _leaves(v)]
    if isinstance(value, list):
        return [leaf for v in value for leaf in _leaves(v)]
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return [str(value)]
    return [value] if isinstance(value, str) else []


class Output:
    """The only way the harness writes text: every line goes through the redactor."""

    def __init__(
        self, redact: Redactor, stdout: TextIO, stderr: TextIO, verbose: bool
    ) -> None:
        self.redact = redact
        self._stdout = stdout
        self._stderr = stderr
        self.verbose = verbose

    # Text is redacted where it enters the harness (agent responses, docker output, errors);
    # these redact the whole text again, before any line is split off or cut.
    def print(self, text: str = "") -> None:
        self._stdout.write(self.redact(text) + "\n")
        self._stdout.flush()

    def error(self, text: str) -> None:
        self._stderr.write(self.redact(text) + "\n")
        self._stderr.flush()

    def debug(self, text: str) -> None:
        if self.verbose:
            lines = self.redact(text).splitlines()
            self.error("\n".join(f"debug: {line}" for line in lines))


# -- connections file --------------------------------------------------------------------------


@dataclass
class Connection:
    name: str
    connection_type: str
    credentials: dict[str, Any]


def load_connections(
    path: str, redact: Redactor, environ: dict[str, str]
) -> list[Connection]:
    """Read the connections file; resolve ``{"$env": NAME}`` and ``{"$file": PATH}`` values
    and register every secret with ``redact``. Raises ConfigError (without values)."""
    try:
        raw = json.loads(Path(path).read_text(encoding="utf-8"))
    except OSError as exc:
        raise ConfigError(
            f"cannot read the connections file {path}: {exc.strerror}"
        ) from None
    except ValueError as exc:
        # The decoder's message names a position, never the text around it.
        raise ConfigError(
            f"the connections file {path} is not valid JSON: {exc}"
        ) from None
    entries = raw.get("connections") if isinstance(raw, dict) else None
    if not isinstance(entries, list) or not entries:
        raise ConfigError(
            f'{path}: expected {{"connections": [...]}} with at least one entry'
        )
    base = Path(path).resolve().parent
    connections: list[Connection] = []
    names: set[str] = set()
    for index, entry in enumerate(entries):
        where = f"{path}: connections[{index}]"
        if not isinstance(entry, dict):
            raise ConfigError(f"{where} is not an object")
        connection_type = entry.get("connection_type")
        if not isinstance(connection_type, str) or not CONNECTION_TYPE_RE.match(
            connection_type
        ):
            raise ConfigError(
                f"{where}: connection_type must be a connection type name"
            )
        name = entry.get("name", f"{connection_type}-{index + 1}")
        if not isinstance(name, str) or not name.strip():
            raise ConfigError(f"{where}: name must be a non-empty string")
        if name in names:
            raise ConfigError(f"{where}: duplicate name {name!r}")
        names.add(name)
        credentials = entry.get("credentials")
        if not isinstance(credentials, dict):
            raise ConfigError(f"{where} ({name}): credentials must be an object")
        resolved = _resolve(
            credentials, f"{where} ({name}).credentials", base, environ, redact
        )
        unknown = set(entry) - {"name", "connection_type", "credentials"}
        if unknown:
            raise ConfigError(f"{where} ({name}): unknown keys {sorted(unknown)}")
        connections.append(Connection(name, connection_type, resolved))
    return connections


def _resolve(
    value: Any,
    where: str,
    base: Path,
    environ: dict[str, str],
    redact: Redactor,
    key: str | None = None,
) -> Any:
    if isinstance(value, dict):
        if set(value) == {"$env"}:
            name = value["$env"]
            if not isinstance(name, str) or name not in environ:
                raise ConfigError(f"{where}: environment variable {name!r} is not set")
            return _secret(environ[name], where, redact)
        if set(value) == {"$file"}:
            file = value["$file"]
            if not isinstance(file, str):
                raise ConfigError(f"{where}: $file must be a path")
            file_path = Path(file).expanduser()
            file_path = file_path if file_path.is_absolute() else base / file_path
            try:
                content = file_path.read_text(encoding="utf-8")
            except OSError as exc:
                raise ConfigError(
                    f"{where}: cannot read {file}: {exc.strerror}"
                ) from None
            except UnicodeDecodeError:
                # The codec's message quotes the offending byte: don't show it.
                raise ConfigError(
                    f"{where}: {file} is not UTF-8 text (base64-encode binary keys)"
                ) from None
            return _secret(content, where, redact)
        return {
            k: _resolve(v, f"{where}.{k}", base, environ, redact, k)
            for k, v in value.items()
        }
    if isinstance(value, list):
        return [
            _resolve(v, f"{where}[{i}]", base, environ, redact, key)
            for i, v in enumerate(value)
        ]
    if not is_secret_key(key) or value is None or isinstance(value, bool):
        return value
    if isinstance(value, str):
        return _secret(value, where, redact)
    if isinstance(value, (int, float)):
        # A numeric secret keeps its type for the driver.
        _secret(str(value), where, redact)
    return value


def _secret(value: str, where: str, redact: Redactor) -> str:
    if 0 < len(value) < MIN_SECRET_LENGTH:
        raise ConfigError(
            f"{where}: a value shorter than {MIN_SECRET_LENGTH} characters can't be redacted"
            " reliably from the output; the harness won't send it. Its key is not a listed"
            " connection setting, so the value is taken as a secret (see 'How your credentials"
            " are handled' in docs/image-harness.md); for a flag, a JSON true or false works"
        )
    redact.add(value)
    return value


# -- results -----------------------------------------------------------------------------------


@dataclass
class Check:
    id: str
    kind: str  # "static" or "connection"
    status: str
    summary: str
    details: str = ""
    extra: dict[str, Any] = field(default_factory=dict)

    def to_json(self) -> dict[str, Any]:
        data: dict[str, Any] = {
            "id": self.id,
            "kind": self.kind,
            "status": self.status,
            "summary": self.summary,
        }
        if self.details:
            data["details"] = self.details
        data.update(self.extra)
        return data


@dataclass
class Results:
    image: str
    target: str
    checks: list[Check] = field(default_factory=list)
    agent: dict[str, Any] = field(default_factory=dict)

    def add(self, check: Check, out: Output) -> None:
        self.checks.append(check)
        out.print(f"{check.status.upper():4}  {check.id}: {check.summary}")
        if check.details and (check.status in (FAIL, WARN) or out.verbose):
            for line in check.details.splitlines()[:40]:
                out.print(f"        {line}")

    @property
    def failed(self) -> bool:
        return any(c.status == FAIL for c in self.checks)

    def to_json(self, redact: Redactor) -> dict[str, Any]:
        """The result; text that came from outside is redacted field by field, never in the
        serialised JSON, so a secret such as "true" or "fail" can't change its structure.
        """
        counts = {
            s: sum(c.status == s for c in self.checks) for s in (PASS, WARN, FAIL, SKIP)
        }
        return {
            "schema_version": SCHEMA_VERSION,
            "image": self.image,
            "target": self.target,
            "result": FAIL if self.failed else PASS,
            "counts": counts,
            "agent": redact.deep(self.agent),
            "checks": [
                {
                    k: v if k in STRUCTURAL_FIELDS else redact.deep(v)
                    for k, v in c.to_json().items()
                }
                for c in self.checks
            ],
        }


# -- docker ------------------------------------------------------------------------------------


class DockerError(Exception):
    pass


def tail(text: str, lines: int = 30) -> str:
    return "\n".join(text.strip().splitlines()[-lines:])


class Docker:
    """Runs the docker CLI. Its output is returned as is, for parsing; every text taken from
    it for a message goes through the redactor first, before it is cut."""

    def __init__(self, out: Output) -> None:
        self.out = out

    def run(
        self,
        *args: str,
        stdin: str | None = None,
        timeout: float = 600,
        check: bool = True,
    ) -> subprocess.CompletedProcess:
        # Arguments never carry credentials: those only travel on stdin.
        self.out.debug(
            "docker " + " ".join(a if len(a) < 200 else "<script>" for a in args)
        )
        try:
            proc = subprocess.run(
                ["docker", *args],
                input=stdin,
                capture_output=True,
                text=True,
                timeout=timeout,
            )
        except subprocess.TimeoutExpired:
            raise DockerError(
                f"docker {args[0]} timed out after {timeout:.0f}s"
            ) from None
        if check and proc.returncode != 0:
            stderr = tail(self.out.redact(proc.stderr))
            raise DockerError(f"docker {args[0]} exited {proc.returncode}: {stderr}")
        return proc


def parse_result(stdout: str) -> dict[str, Any] | None:
    for line in reversed(stdout.splitlines()):
        if line.startswith(RESULT_MARKER):
            return json.loads(line[len(RESULT_MARKER) :])
    return None


# -- image contract checks (scripts/image_checks/check_image.py) ------------------------------


def load_check_image() -> Any:
    sys.path.insert(0, str(IMAGE_CHECKS_DIR))
    try:
        import check_image  # type: ignore[import-not-found]
    finally:
        sys.path.remove(str(IMAGE_CHECKS_DIR))
    return check_image


def run_image_checks(
    image: str, target: str, checks: list[str], results: Results, out: Output
) -> None:
    """Run check_image.py's checks and report each as one harness check."""
    check_image = load_check_image()
    report_class = check_image.Report

    class RecordingReport(report_class):  # type: ignore[misc, valid-type]
        def __init__(self, name: str) -> None:
            super().__init__(name)
            self.current = ""
            self.oks: dict[str, list[str]] = {}
            self.fails: dict[str, list[str]] = {}

        def fail(self, what: str, detail: str = "") -> None:
            super().fail(what, detail)
            failure = self.failures[-1]
            text = failure.headline + (f"\n{failure.detail}" if failure.detail else "")
            self.fails.setdefault(self.current, []).append(out.redact(text))

        def ok(self, message: str) -> None:
            super().ok(message)
            self.oks.setdefault(self.current, []).append(out.redact(message))

    checker = check_image.Checker(target, image, None)
    report = RecordingReport(target)
    checker.report = report
    for name in checks:
        method = getattr(checker, f"check_{name}")

        def wrapped(name: str = name, method: Callable[[], None] = method) -> None:
            report.current = name
            method()

        setattr(checker, f"check_{name}", wrapped)
    captured = io.StringIO()
    with contextlib.redirect_stdout(captured):
        checker.run(checks)
    out.debug(captured.getvalue())
    for name in checks:
        fails = report.fails.get(name, [])
        oks = report.oks.get(name, [])
        if fails:
            summary = fails[0].splitlines()[0]
            if len(fails) > 1:
                summary += f" (+{len(fails) - 1} more)"
            check = Check(f"image.{name}", "static", FAIL, summary, "\n".join(fails))
        elif oks:
            check = Check(f"image.{name}", "static", PASS, "; ".join(oks))
        else:
            check = Check(
                f"image.{name}", "static", SKIP, "nothing to check for this target"
            )
        results.add(check, out)


# -- the agent running in the image ------------------------------------------------------------


class AgentContainer:
    """The image running the agent's HTTP entry point, reachable only from inside itself."""

    def __init__(
        self, docker: Docker, image: str, target: str, network: str, max_seconds: int
    ) -> None:
        check_image = load_check_image()
        spec = check_image.TARGETS[target]
        self.docker = docker
        self.image = image
        self.python: str = spec.python
        self.workdir: str = spec.workdir
        self.network = network
        self.max_seconds = max_seconds
        self.name = f"mcd-harness-{os.getpid()}-{uuid.uuid4().hex[:8]}"
        self.container: str | None = None

    def start(self) -> None:
        args = [
            "run",
            "-d",
            "--rm",
            "--name",
            self.name,
            "--platform",
            "linux/amd64",
            "--network",
            self.network,
            # The agent's output and temporary files stay in memory (tmpfs), and docker keeps
            # no log file of it.
            "--log-driver",
            "none",
            "--tmpfs",
            f"{TMPFS}:rw,mode=1777",
            # The agent stops by itself after this, should the harness be killed outright.
            "-e",
            f"MCD_HARNESS_MAX_SECONDS={self.max_seconds}",
            "-w",
            self.workdir,
            "--entrypoint",
            self.python,
            self.image,
            "-c",
            IN_CONTAINER_SOURCE,
            "serve",
        ]
        # The name, not the returned id, identifies it: stop() works even if this call fails.
        self.container = self.name
        self.docker.run(*args, timeout=120)

    def call(
        self, mode: str, stdin: dict[str, Any] | None = None, timeout: float = 120
    ) -> dict:
        assert self.container
        try:
            proc = self._exec(self.container, mode, stdin, timeout)
        except DockerError as exc:  # a hung exec fails this check, not the whole run
            return {"error": str(exc)}
        try:
            result = parse_result(proc.stdout)
        except ValueError:
            result = None
        if result is None:
            text = self.docker.out.redact(proc.stdout + proc.stderr)
            return {"error": tail(text, 10) or "the container exited"}
        # The one place agent responses enter the harness: redacted here, as data, before
        # anything is read, cut or printed from them.
        return self.docker.out.redact.deep(result)

    def _exec(
        self, container: str, mode: str, stdin: dict[str, Any] | None, timeout: float
    ) -> subprocess.CompletedProcess:
        return self.docker.run(
            "exec",
            "-i",
            "-w",
            self.workdir,
            container,
            self.python,
            "-c",
            IN_CONTAINER_SOURCE,
            mode,
            stdin=json.dumps(stdin or {}),
            timeout=timeout + 30,
            check=False,
        )

    def http(
        self,
        method: str,
        path: str,
        body: dict[str, Any] | None = None,
        timeout: float = 120,
        wait: float = 0,
    ) -> dict:
        request = {"method": method, "path": path, "body": body, "timeout": timeout}
        request["wait"] = wait
        return self.call("request", request, timeout=timeout + wait)

    def logs(self) -> str:
        return self.call("logs", timeout=30).get("log", "")

    def stop(self) -> None:
        if self.container:
            try:
                self.docker.run("rm", "-f", self.container, check=False, timeout=60)
            except DockerError as exc:
                self.docker.out.error(
                    f"warning: could not remove container {self.container}: {exc}"
                )
            self.container = None


def execute_body(
    credentials: dict[str, Any], commands: list[dict[str, Any]] | None = None
) -> dict[str, Any]:
    return {
        "credentials": credentials,
        "operation": {
            "trace_id": str(uuid.uuid4()),
            "skip_cache": True,
            "commands": commands or VALIDATE_COMMANDS,
        },
    }


def agent_error(response: dict[str, Any]) -> tuple[str | None, str]:
    """(error type, message) from an agent response; (None, "") when it succeeded."""
    if "error" in response:
        return "HarnessError", str(response["error"])
    body = response.get("json")
    if response.get("status") != 200 or not isinstance(body, dict):
        text = response.get("text") or json.dumps(body)
        return "HTTPError", f"HTTP {response.get('status')}: {tail(str(text), 10)}"
    if "__mcd_error__" in body:
        return str(body.get("__mcd_error_type__") or "Error"), str(
            body["__mcd_error__"]
        )
    if body.get("__mcd_result__") != VALIDATE_RESULT:
        return "UnexpectedResult", f"unexpected response: {json.dumps(body)[:500]}"
    return None, ""


def parse_names(value: str) -> list[str] | None:
    """Sorted canonical names of an MCD_INTEGRATIONS value; None means every integration."""
    names = sorted({n.strip().lower() for n in value.split(",") if n.strip()})
    if not names or ALL_INTEGRATIONS in names:
        return None
    return names


class AgentChecks:
    def __init__(
        self,
        agent: AgentContainer,
        results: Results,
        out: Output,
        expected: list[str] | None,
        expected_given: bool,
        timeout: float,
    ) -> None:
        self.agent = agent
        self.results = results
        self.out = out
        self.expected = expected
        self.expected_given = expected_given
        self.timeout = timeout
        self.selection: list[str] | None = None
        self.integrations: dict[str, list[str]] = {}
        self.core: list[str] = []
        self.manifest_read = False
        self.connection_ids: set[str] = set()

    def server(self, startup_timeout: float) -> bool:
        started = time.monotonic()
        response = self.agent.http(
            "GET", "/api/v1/test/health", timeout=10, wait=startup_timeout
        )
        health = response.get("json") if response.get("status") == 200 else None
        if isinstance(health, dict) and not (
            health.get("version") and isinstance(health.get("env"), dict)
        ):
            self.results.add(
                Check(
                    "agent.health",
                    "static",
                    FAIL,
                    "the health response is not the agent's (no version or env):"
                    f" {json.dumps(health)[:200]}",
                ),
                self.out,
            )
            return False
        if not isinstance(health, dict):
            reason = response.get("error") or f"HTTP {response.get('status')}"
            self.results.add(
                Check(
                    "agent.health",
                    "static",
                    FAIL,
                    f"the agent's HTTP entry point did not answer health: {reason}",
                    "--- agent log ---\n" + tail(self.agent.logs(), 40),
                ),
                self.out,
            )
            return False
        platform_info = health.get("platform_info") or {}
        env = health.get("env") or {}
        self.results.agent.update(
            {
                "version": health.get("version"),
                "build": health.get("build"),
                "mcd_integrations": env.get(SELECTION_ENV),
                "custom_build": platform_info.get("custom_build"),
                "custom_build_integrations": platform_info.get(
                    "custom_build_integrations"
                ),
                "warnings": health.get("warnings") or [],
            }
        )
        self.results.add(
            Check(
                "agent.health",
                "static",
                PASS,
                f"agent {health.get('version')} (build {health.get('build')}) answered health"
                f" in {time.monotonic() - started:.0f}s",
            ),
            self.out,
        )
        error = self._load_info()
        if error:
            self.results.add(Check("agent.selection", "static", FAIL, error), self.out)
            return True
        self._check_selection(env.get(SELECTION_ENV), platform_info, health)
        return True

    def _load_info(self) -> str | None:
        """Read the image's manifest; the error, if it can't."""
        info = self.agent.call("info", timeout=60)
        if "error" in info:
            return f"could not read the image's integration manifest: {info['error']}"
        self.integrations = info.get("integrations") or {}
        self.core = info.get("core") or []
        self.manifest_read = True
        return None

    def _check_selection(
        self, raw: str | None, platform_info: dict[str, Any], health: dict[str, Any]
    ) -> None:
        self.selection = None if raw is None else parse_names(raw)
        label = (
            "every integration" if self.selection is None else ", ".join(self.selection)
        )
        problems: list[str] = []
        warnings: list[str] = []
        unknown_expected = [
            n for n in self.expected or [] if n not in self.integrations
        ]
        if unknown_expected:
            problems.append(
                f"--integrations: unknown integration {', '.join(unknown_expected)}"
                f" (known: {', '.join(sorted(self.integrations))})"
            )
        elif self.expected_given and self.expected != self.selection:
            wanted = "all" if self.expected is None else ",".join(self.expected)
            difference = ""
            if self.expected is not None and self.selection is not None:
                missing = sorted(set(self.expected) - set(self.selection))
                extra = sorted(set(self.selection) - set(self.expected))
                parts = []
                if missing:
                    parts.append(f"missing: {', '.join(missing)}")
                if extra:
                    parts.append(f"not expected: {', '.join(extra)}")
                difference = f" ({'; '.join(parts)})"
            problems.append(
                f"expected {SELECTION_ENV}={wanted}, the image serves {label}{difference}"
            )
        unknown = [n for n in self.selection or [] if n not in self.integrations]
        if unknown:
            problems.append(
                f"{SELECTION_ENV} names unknown integrations: {', '.join(unknown)}"
            )
        if "custom_build" in platform_info:
            reported = sorted(platform_info.get("custom_build_integrations") or [])
            if self.selection is None:
                problems.append("a full image reports custom_build")
            elif reported != self.selection:
                problems.append(
                    f"custom_build_integrations {reported} does not match {self.selection}"
                )
        elif self.selection is not None:
            warnings.append(
                "this agent version does not report custom_build in health; the selection"
                f" comes from {SELECTION_ENV} only"
            )
        warnings += [str(w) for w in health.get("warnings") or []]
        summary = f"the image serves {label}"
        if problems:
            details = "\n".join(problems) if len(problems) > 1 else ""
            check = Check("agent.selection", "static", FAIL, problems[0], details)
        elif warnings:
            check = Check(
                "agent.selection", "static", WARN, summary, "\n".join(warnings)
            )
        else:
            check = Check("agent.selection", "static", PASS, summary)
        check.extra["integrations"] = (
            ALL_INTEGRATIONS if self.selection is None else self.selection
        )
        self.results.add(check, self.out)

    def owner(self, connection_type: str) -> str | None:
        for name, types in self.integrations.items():
            if connection_type in types:
                return name
        return None

    def refusal(self) -> None:
        if not self.manifest_read:
            self.results.add(
                Check(
                    "agent.refusal",
                    "static",
                    SKIP,
                    "the image's integration manifest could not be read",
                ),
                self.out,
            )
            return
        if self.selection is None:
            self.results.add(
                Check(
                    "agent.refusal",
                    "static",
                    SKIP,
                    "full image: every integration is served",
                ),
                self.out,
            )
            return
        left_out = [
            (name, types[0])
            for name, types in sorted(self.integrations.items())
            if name not in self.selection and types
        ]
        if not left_out:
            self.results.add(
                Check("agent.refusal", "static", SKIP, "no integration was left out"),
                self.out,
            )
            return
        # One type per left-out integration: the refusal is decided per integration, from the
        # image's manifest, so each one is checked.
        refused: list[str] = []
        problems: list[str] = []
        for name, connection_type in left_out:
            response = self.agent.http(
                "POST",
                f"/api/v1/agent/execute/{connection_type}/harness_refusal_check",
                execute_body({}),
                timeout=60,
            )
            error_type, message = agent_error(response)
            if error_type == INTEGRATION_NOT_AVAILABLE:
                refused.append(name)
            else:
                got = error_type or "success"
                problems.append(
                    f"{connection_type} ({name}, left out) was not refused with"
                    f" {INTEGRATION_NOT_AVAILABLE} (got {got})"
                    + (f": {message}" if message else "")
                )
        if problems:
            check = Check(
                "agent.refusal", "static", FAIL, problems[0], "\n".join(problems[1:])
            )
        else:
            check = Check(
                "agent.refusal",
                "static",
                PASS,
                f"every left-out integration is refused with {INTEGRATION_NOT_AVAILABLE}:"
                f" {', '.join(refused)}",
            )
        check.extra["refused"] = refused
        self.results.add(check, self.out)

    def connection(self, connection: Connection) -> None:
        owner = self.owner(connection.connection_type)
        name = self.out.redact(connection.name)  # a label, but the customer's text
        extra: dict[str, Any] = {
            "connection": name,
            "connection_type": connection.connection_type,
            "integration": owner,
        }
        connection_type = connection.connection_type
        started = time.monotonic()
        response = self.agent.http(
            "POST",
            f"/api/v1/agent/execute/{connection_type}/harness_validate_connection",
            execute_body(
                connection.credentials, AUTHENTICATED_CALLS.get(connection_type)
            ),
            timeout=self.timeout,
        )
        elapsed = time.monotonic() - started
        error_type, message = agent_error(response)
        check_id = f"connection.{name}"
        if check_id in self.connection_ids:  # two names alike once redacted
            check_id = f"{check_id}.{len(self.connection_ids) + 1}"
        self.connection_ids.add(check_id)
        if error_type is None and connection_type in AUTHENTICATED_CALLS:
            check = Check(
                check_id,
                "connection",
                PASS,
                f"{connection_type}: credentials verified with an authenticated call in"
                f" {elapsed:.1f}s",
            )
        elif error_type is None and verifies_on_build(
            connection_type, connection.credentials
        ):
            check = Check(
                check_id,
                "connection",
                PASS,
                f"{connection_type}: connected and authenticated in {elapsed:.1f}s",
            )
        elif error_type is None:
            check = Check(
                check_id,
                "connection",
                WARN,
                f"{connection_type}: client built; credentials not verified",
                f"the {connection_type} client (with these credentials) authenticates on its"
                " first real call, which the harness doesn't make: the image can build the"
                " client, but wrong credentials would only show once Monte Carlo uses the"
                " connection",
            )
        else:
            hint = ""
            if error_type == INTEGRATION_NOT_AVAILABLE:
                hint = (
                    f" (the image was built without {owner})"
                    if owner
                    else " (not a connection type of this agent)"
                )
            first_line = (message.strip().splitlines() or [""])[0]
            check = Check(
                check_id,
                "connection",
                FAIL,
                f"{connection.connection_type}: {error_type}{hint}: {first_line[:300]}",
                message if message.strip() != first_line[:300] else "",
            )
            extra["error_type"] = error_type
        check.extra.update(extra)
        self.results.add(check, self.out)


# -- main --------------------------------------------------------------------------------------


def parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument(
        "--image", required=True, help="the image to check (local tag or id)"
    )
    parser.add_argument(
        "--target",
        required=True,
        choices=TARGETS,
        help="the Dockerfile target it was built from",
    )
    parser.add_argument(
        "--integrations",
        help="the integrations you built it with (MCD_INTEGRATIONS); fails when the image"
        " serves anything else. Omit to accept the image's own selection",
    )
    parser.add_argument(
        "--connections",
        help="JSON file describing connections to test with your credentials",
    )
    parser.add_argument(
        "--network",
        help="docker network for the agent container when testing connections"
        " (default: docker's default bridge)",
    )
    parser.add_argument(
        "--json", dest="json_path", help="write the result as JSON to this file"
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=120,
        help="seconds to wait for each connection check (default 120)",
    )
    parser.add_argument(
        "--skip-image-checks",
        action="store_true",
        help="skip the image contract checks (driver imports, native libraries, entry point)",
    )
    parser.add_argument(
        "--azure-functions-host",
        action="store_true",
        help="azure only: also start the Azure Functions host (pulls the Azurite storage"
        " emulator image and needs outbound network access)",
    )
    parser.add_argument(
        "--verbose",
        action="store_true",
        help="show docker commands and check output (redacted)",
    )
    return parser.parse_args(argv)


def image_checks_for(target: str, azure_functions_host: bool) -> list[str]:
    if target == "azure" and not azure_functions_host:
        return [c for c in IMAGE_CHECKS if c != "health"]
    return list(IMAGE_CHECKS)


def run(args: argparse.Namespace, out: Output, environ: dict[str, str]) -> Results:
    connections: list[Connection] = []
    if args.connections:
        connections = load_connections(args.connections, out.redact, environ)
    expected = parse_names(args.integrations) if args.integrations is not None else None
    if args.integrations is not None and not args.integrations.strip():
        raise ConfigError("--integrations is empty")
    if (
        connections
        and args.network
        and (args.network == "host" or args.network.startswith("container:"))
    ):
        raise ConfigError(
            f"--network {args.network} would expose the agent's unauthenticated endpoint"
            " outside its container; use a bridge network"
        )
    if shutil.which("docker") is None:
        raise ConfigError("docker is not on PATH")
    docker = Docker(out)
    inspect = docker.run(
        "image", "inspect", "-f", "{{.Os}}/{{.Architecture}}", args.image, check=False
    )
    if inspect.returncode != 0:
        raise ConfigError(
            f"image {args.image} not found locally (build or pull it first)"
        )
    platform = inspect.stdout.strip()
    if platform != PLATFORM:
        # Docker would pull the linux/amd64 variant of this name from a registry instead.
        raise ConfigError(
            f"image {args.image} is {platform}; agent images must be built for {PLATFORM}"
            f" (docker build --platform {PLATFORM} ...)"
        )

    results = Results(args.image, args.target)
    out.print(f"==> checking {args.image} ({args.target} target)")
    if args.skip_image_checks:
        results.add(Check("image", "static", SKIP, "--skip-image-checks"), out)
    else:
        run_image_checks(
            args.image,
            args.target,
            image_checks_for(args.target, args.azure_functions_host),
            results,
            out,
        )
        if args.target == "azure" and not args.azure_functions_host:
            results.add(
                Check(
                    "image.health",
                    "static",
                    SKIP,
                    "the Azure Functions host's health (check_image.py runs it by default) was"
                    " not checked: it pulls the Azurite storage emulator and needs network;"
                    " run again with --azure-functions-host to include it",
                ),
                out,
            )

    network = (args.network or "bridge") if connections else "none"
    startup_timeout = 180
    # Refusal checks: one request (<= 60 s) per left-out integration; the manifest isn't read
    # yet, so allow for MAX_INTEGRATIONS of them.
    max_seconds = int(
        startup_timeout
        + 600
        + MAX_INTEGRATIONS * 60
        + len(connections) * (args.timeout + 60)
    )
    agent = AgentContainer(docker, args.image, args.target, network, max_seconds)
    checks = AgentChecks(
        agent,
        results,
        out,
        expected,
        args.integrations is not None,
        args.timeout,
    )
    try:
        try:
            agent.start()
        except DockerError as exc:
            results.add(
                Check(
                    "agent.health",
                    "static",
                    FAIL,
                    f"the agent container did not start: {exc}",
                ),
                out,
            )
            return results
        if checks.server(startup_timeout=startup_timeout):
            checks.refusal()
            for connection in connections:
                checks.connection(connection)
        if out.verbose:
            out.debug("--- agent log ---\n" + tail(agent.logs(), 200))
    except (DockerError, OSError, ValueError, KeyError, TypeError) as exc:
        # Report what ran so far, with this as a failed check, rather than nothing.
        results.add(
            Check(
                "harness",
                "static",
                FAIL,
                f"{type(exc).__name__}: {out.redact(str(exc))}",
            ),
            out,
        )
    finally:
        agent.stop()
    return results


def summarize(results: Results, out: Output) -> None:
    data = results.to_json(out.redact)
    counts = data["counts"]
    out.print(
        f"==> {data['result'].upper()}: {counts[PASS]} passed, {counts[WARN]} warnings,"
        f" {counts[FAIL]} failed, {counts[SKIP]} skipped"
    )
    for check in data["checks"]:
        if check["status"] == SKIP:
            out.print(f"    skipped: {check['id']}: {check['summary']}")


def write_json(path: str, results: Results, out: Output) -> bool:
    # Redacted as data (Results.to_json), never by replacing text in the serialised JSON.
    text = json.dumps(results.to_json(out.redact), indent=2) + "\n"
    try:
        Path(path).write_text(text, encoding="utf-8")
    except OSError as exc:
        out.error(f"error: cannot write {path}: {exc.strerror}")
        return False
    return True


def _terminate(signum: int, frame: Any) -> None:
    raise KeyboardInterrupt  # unwinds through run()'s cleanup, which removes the container


def main(
    argv: list[str] | None = None,
    stdout: TextIO | None = None,
    stderr: TextIO | None = None,
    environ: dict[str, str] | None = None,
) -> int:
    args = parse_args(sys.argv[1:] if argv is None else argv)
    out = Output(Redactor(), stdout or sys.stdout, stderr or sys.stderr, args.verbose)
    signal.signal(signal.SIGTERM, _terminate)  # a cancelled CI job
    try:
        results = run(args, out, dict(os.environ) if environ is None else environ)
    except ConfigError as exc:
        out.error(f"error: {exc}")
        return 2
    except KeyboardInterrupt:
        out.error("interrupted")
        return 130
    except Exception as exc:  # report it, redacted, rather than a raw traceback
        out.error(
            f"error: the harness failed: {type(exc).__name__}: {out.redact(str(exc))}"
        )
        out.debug(traceback.format_exc())
        return 1
    summarize(results, out)
    if args.json_path and not write_json(args.json_path, results, out):
        return 1
    return 1 if results.failed else 0


if __name__ == "__main__":
    sys.exit(main())
