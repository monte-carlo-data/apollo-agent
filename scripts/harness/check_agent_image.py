#!/usr/bin/env python3
"""Check an agent image you built before you deploy it (test harness, stage 1).

Usage:
    python3 scripts/harness/check_agent_image.py --image my-agent:proxied --target proxied \\
        [--integrations snowflake,postgres] [--connections connections.json] \\
        [--network NAME] [--json result.json] [--show-agent-errors] [--verbose]

Runs on your machine or CI with Docker and Python 3.11+ (stdlib only). Needs no Monte Carlo
account and sends nothing to Monte Carlo. See docs/image-harness.md.

``--target egress`` checks an egress (Generic) agent image, built from the hermes-agent
repository: it installs this agent as a package and runs its own service instead of this
repository's HTTP entry point, so each check runs with that image's layout.

Static checks (no credentials): the image contract checks of scripts/image_checks/check_image.py
(the selected integrations' drivers import and their native libraries load, the others are
absent, the custom build marker matches, the image's own entry point answers health); then the
agent's HTTP entry point is started inside the image and must answer health, report the
selection it was built with (``--integrations``, when given, must match it) and refuse a
connection type it was built without.

Connection checks (optional, ``--connections``): for each connection in the file, the agent
running in the image builds its client with your credentials, the same first step Monte Carlo's
connection validation runs (plus a cheap authenticated call for some lazily authenticating
types). A failure is reported in the harness's own words: a category and, when the agent
reports one from its known set, an error type. The agent's own text is never printed or written
by default (``--show-agent-errors`` prints it to stderr, redacted best-effort). Credentials are
read from the environment or files the connections file points to, sent only to the local
container on the standard input of ``docker exec``, and never written to disk.

Exit status: 0 when nothing failed (warnings allowed), 1 when a check failed, 2 for a usage or
configuration error.
"""

from __future__ import annotations

import argparse
import base64
import contextlib
import io
import json
import math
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
EGRESS = "egress"
TARGETS = ("proxied", "aws_proxied", "cloudrun", "lambda", "azure", EGRESS)
# Old target names, still accepted: `generic` was the proxied target's name. Kept in step with
# check_image.py's TARGET_ALIASES (tests/test_image_checks_harness.py compares them).
TARGET_ALIASES = {"generic": "proxied"}
IMAGE_CHECKS = ("selection", "imports", "ldd", "health")
SELECTION_ENV = "MCD_INTEGRATIONS"
PLATFORM = "linux/amd64"
ALL_INTEGRATIONS = "all"
# The egress (Generic) agent image (hermes-agent's Dockerfile): its virtualenv and workdir, the
# modules its entry point needs, and the agent selector in_container.py reads.
EGRESS_PYTHON = "/app/.venv/bin/python"
EGRESS_WORKDIR = "/app"
# The egress agent's entry point for this harness: importing it imports what its service needs
# (its own command can't be imported: that starts the service).
EGRESS_ENTRY_MODULES = ("hermes.agent.harness",)
AGENT_ENV = "MCD_HARNESS_AGENT"
# What the agent's HTTP entry point fails with in an image without it, such as an egress image
# checked as another target.
NO_ENTRY_POINT = "No module named 'apollo.interfaces'"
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
# ... except with a ready-made session or token, which these clients use without logging in
# (the agent's credential transforms skip the login when one is given).
PRESHAPED_KEYS: dict[str, tuple[str, ...]] = {
    "salesforce-crm": ("session_id",),
    "informatica": ("session_id",),
    "informatica-v2": ("session_id",),
    "mulesoft": ("token",),
}


def verifies_on_build(connection_type: str, credentials: dict[str, Any]) -> bool:
    """Whether building the client for these credentials proves they are right."""
    if connection_type not in AUTHENTICATED_ON_BUILD:
        return False
    args = credentials.get("connect_args")
    fields = {**credentials, **(args if isinstance(args, dict) else {})}
    return not any(fields.get(key) for key in PRESHAPED_KEYS.get(connection_type, ()))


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
# What a successful answer looks like, per connection type (default: the no-op's result).
EXPECTED_RESULTS: dict[str, Callable[[Any], bool]] = {
    # projects.list answers a ProjectList resource (BqProxyClient's discovery client returns
    # the response body): "kind" says so. An empty or error-shaped answer is not a pass.
    "bigquery": lambda result: isinstance(result, dict)
    and result.get("kind") == "bigquery#projectList"
    and "error" not in result,
}


def expected_result(connection_type: str) -> Callable[[Any], bool]:
    return EXPECTED_RESULTS.get(connection_type, is_validate_result)


def is_validate_result(result: Any) -> bool:
    """The no-op's answer, {"ok": true}: `is True`, so 1 or 1.0 is not taken for it."""
    return (
        isinstance(result, dict)
        and result.keys() == VALIDATE_RESULT.keys()
        and result["ok"] is True
    )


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


# The longest line a check prints, and writes to --json as its summary or a detail line.
LINE_LIMIT = 300
# The most items of a list the agent reported (warnings, integration names) that are kept.
LIST_LIMIT = 100


def one_line(text: Any, limit: int | None = None) -> str:
    """Printable, single-line text: a value the agent reported can't forge an output line
    (newlines) or break the output's encoding (lone surrogates)."""
    line = "".join(
        c if c.isprintable() else " " if c == "\t" else "?" for c in str(text)
    )
    if limit is not None and len(line) > limit:
        line = line[: limit - 3] + "..."
    return line


def fact(value: Any) -> Any:
    """A value reported by the agent's health answer, made safe to print (None kept)."""
    if isinstance(value, float) and not math.isfinite(value):
        return str(value)  # NaN and Infinity are not JSON
    if value is None or isinstance(value, (bool, int, float)):
        return value
    if isinstance(value, list):
        return [fact(v) for v in value[:LIST_LIMIT]]
    if isinstance(value, dict):
        return {one_line(k, 80): fact(v) for k, v in value.items()}
    return one_line(value, 120)


def is_secret_key(key: str | None) -> bool:
    name = re.sub(r"[_\-.\s]", "", (key or "").lower())
    return not (name in NON_SECRET_KEYS or name.endswith(NON_SECRET_KEY_SUFFIXES))


SECRET_NAME_RE = re.compile(r"pwd|pass|secret|token|key|auth|credential", re.IGNORECASE)


def embeds_credential(value: str) -> bool:
    """A value under a non-secret key that carries a credential (shown otherwise)."""
    if URL_PASSWORD_RE.search(value):
        return True
    return any(SECRET_NAME_RE.search(k) for k, _ in SECRET_PART_RE.findall(value))


# Key/value pairs inside a secret string (ODBC or JDBC connection strings, query strings).
SECRET_PART_RE = re.compile(r"(?:^|[;&?\s])([A-Za-z_][\w.-]*)=([^;&\s]+)")
URL_PASSWORD_RE = re.compile(r"://[^/:@\s]+:([^@/\s]+)@")
MIN_SECRET_LENGTH = 4
ENV_NAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,127}$")
REDACTED = "[REDACTED]"

PASS, WARN, FAIL, SKIP = "pass", "warn", "fail", "skip"


class ConfigError(Exception):
    """A usage or configuration problem: exit status 2. Messages never carry secret values."""


# -- failure categories ------------------------------------------------------------------------

# What the harness says about a failed connection check, in its own words: the agent's error
# text can carry the credentials in forms no redaction can know, so by default none of it is
# shown (see --show-agent-errors). The category is derived from that text in memory.
CATEGORIES = {
    "not_built": "integration not built into this image",
    "driver": "driver or native library missing",
    "authentication": "authentication rejected",
    "permission": "permission denied",
    "tls": "TLS or certificate problem",
    "network": "host unreachable or no answer in time",
    "other": "other error",
}
CATEGORY_MARKERS = [  # first match wins; matched without case
    (
        "driver",
        (
            "no module named",
            "modulenotfounderror",
            "importerror",
            "cannot open shared object",
            "can't open lib",
            "data source name not found",
            "[im002]",
            "[im003]",
            "library not loaded",
            "dpi-1047",
        ),
    ),
    (
        "authentication",
        (
            "authentication failed",
            "login failed",
            "invalid_grant",
            "invalid_client",
            "invalid username",
            "incorrect username",
            "access denied for user",
            "invalid credentials",
            "unauthorized",
            "28p01",
            "18456",
        ),
    ),
    (
        "permission",
        (
            "permission denied",
            "insufficient privilege",
            "not authorized",
            "forbidden",
            "accessnotconfigured",
            "access denied",
        ),
    ),
    (
        "tls",
        (
            "certificate",
            "ssl error",
            "sslerror",
            "ssl:",
            "ssl routines",
            "ssl connection",
            "ssl handshake",
            "tls handshake",
            "wrong version number",
        ),
    ),
    (
        "network",
        (
            "timeout",
            "timed out",
            "could not connect",
            "connection refused",
            "connection reset",
            "unreachable",
            "could not translate host",
            "name or service not known",
            "nodename nor servname",
            "getaddrinfo",
            "no route to host",
            "[hyt00]",
            "[08001]",
            "transporterror",
            "unable to find the server",
            "no answer within",
        ),
    ),
]
# The error types the agent reports (``__mcd_error_type__``): a fixed vocabulary from its code
# (tests/test_image_checks_harness.py checks this set against it). Any other value is shown
# as "other": it is agent-controlled text.
AGENT_ERROR_TYPES = frozenset(
    {
        "IntegrationNotAvailableError",
        "RemoteUpgradeNotSupportedError",
        "ProgrammingError",
        "DatabaseError",
        "HTTPError",
        "ObjectNotFound",
        "InsufficientPrivilege",
        "DeadlockError",
        "QueryCanceled",
        "NotFound",
        "Permissions",
        # MCP
        "agent_timeout",
        "auth_config",
        "auth_failed",
        "aws_access_denied",
        "bad_request",
        "connection_error",
        "internal_error",
        "server_error",
        "server_not_allowed",
        "session_expired",
    }
)
# The harness's own error types (from agent_error, not the agent).
HARNESS_ERROR_TYPES = frozenset({"HarnessError", "HTTPError", "UnexpectedResult"})
# Categories decided by the error type alone, before any text is read.
TYPE_CATEGORIES = {
    "InsufficientPrivilege": "permission",
    "Permissions": "permission",
    "aws_access_denied": "permission",
    "server_not_allowed": "permission",
    "auth_failed": "authentication",
    "auth_config": "authentication",
    "session_expired": "authentication",
    "connection_error": "network",
    "agent_timeout": "network",
}


def failure_category(error_type: str | None, message: str) -> str:
    """From the error type first; from the agent's text (in memory) only as a fallback."""
    if error_type == INTEGRATION_NOT_AVAILABLE:
        return "not_built"
    if error_type in TYPE_CATEGORIES:
        return TYPE_CATEGORIES[error_type]
    text = f"{error_type or ''} {message}".lower()
    for category, markers in CATEGORY_MARKERS:
        if any(marker in text for marker in markers):
            return category
    return "other"


def error_class(error_type: str | None) -> str | None:
    """The error type to show: one of the known names, "other", or None when none was given."""
    if not error_type or error_type == "Error":  # "Error": the agent gave no type
        return None
    if error_type in AGENT_ERROR_TYPES or error_type in HARNESS_ERROR_TYPES:
        return error_type
    return "other"


# -- redaction ---------------------------------------------------------------------------------


class Redactor:
    """Best-effort: replaces known secrets in text the user asked to see (--show-agent-errors,
    --verbose) and, as a second line of defence, in what the harness writes itself.

    A secret is expanded into pieces that may be echoed on their own (each line of a multi-line
    value, the values of ``key=value`` pairs, a URL's password, the leaves of a JSON value, and
    the decoded value of one that looks base64-, URL- or backslash-encoded), and each piece into
    common encodings, matched without case. Text a driver transformed any other way is not
    recognised: that is why the harness shows no agent text by default.
    """

    def __init__(self) -> None:
        self._forms: list[str] = []
        self._pattern: re.Pattern[str] | None = None

    def add(self, secret: str) -> None:
        pieces = self._pieces(secret)
        forms = {form for piece in pieces for form in self._forms_of(piece)}
        forms = {form for form in forms if len(form) >= MIN_SECRET_LENGTH}
        self._forms = sorted(set(self._forms) | forms, key=len, reverse=True)
        self._pattern = re.compile(
            "|".join(re.escape(form) for form in self._forms), re.IGNORECASE
        )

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
        elif isinstance(parsed, str):
            pieces.add(parsed)
        pieces |= _decoded(secret.strip())
        return {piece for piece in pieces if len(piece) >= MIN_SECRET_LENGTH}

    @staticmethod
    def _forms_of(piece: str) -> set[str]:
        raw = piece.encode("utf-8")
        forms = {
            piece,
            json.dumps(piece)[1:-1],
            json.dumps(piece, ensure_ascii=False)[1:-1],
            json.dumps(json.dumps(piece))[1:-1],
            repr(piece)[1:-1],
            repr(piece)[1:-1].replace("'", "\\'"),
            urllib.parse.quote(piece),
            urllib.parse.quote(piece, safe=""),
            urllib.parse.quote_plus(piece),
            raw.hex(),
        }
        # base64 at each of the three alignments a prefix ("user:", "Basic ...") can give it;
        # only the characters that depend on the piece alone.
        for offset, start in ((0, 0), (1, 2), (2, 3)):
            for encode in (base64.b64encode, base64.urlsafe_b64encode):
                encoded = encode(b"\0" * offset + raw).decode().rstrip("=")
                forms.add(encoded[start:] if offset == 0 else encoded[start:-2])
        return forms

    def __call__(self, text: str) -> str:
        if self._pattern is None:
            return text
        return self._pattern.sub(REDACTED, text)


def _decoded(value: str) -> set[str]:
    """What a value configured in an encoded form decodes to: the agent may echo either."""
    found: set[str] = set()
    if re.fullmatch(r"[A-Za-z0-9+/_-]{8,}={0,2}", value):
        try:
            text = base64.b64decode(
                value + "=" * (-len(value) % 4),
                altchars=b"-_" if "-" in value else None,
            ).decode("utf-8")
            if text.isprintable() or "\n" in text:
                found |= {text} | {line.strip() for line in text.splitlines()}
        except ValueError:
            pass
    if "%" in value:
        found.add(urllib.parse.unquote(value))
    if "\\" in value:
        try:
            text = value.encode("latin-1", "backslashreplace").decode("unicode_escape")
            found |= {text} | {line.strip() for line in text.splitlines()}
        except (UnicodeDecodeError, ValueError):
            pass
    return found


def _leaves(value: Any) -> list[str]:
    if isinstance(value, dict):
        return [leaf for v in value.values() for leaf in _leaves(v)]
    if isinstance(value, list):
        return [leaf for v in value for leaf in _leaves(v)]
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return [str(value)]
    return [value] if isinstance(value, str) else []


def _write(stream: TextIO, text: str) -> None:
    """Write text the stream's encoding can't hold escaped, rather than raise."""
    encoding = getattr(stream, "encoding", None) or "utf-8"
    try:
        stream.write(text)
    except UnicodeEncodeError:
        stream.write(text.encode(encoding, "backslashreplace").decode(encoding))
    stream.flush()


class Output:
    """The only way the harness writes text.

    By default it prints only its own words and facts it parsed (statuses, names, versions,
    categories), never the agent's or a driver's text. That text is printed only with
    --show-agent-errors, to stderr, redacted (best-effort) and after a warning.
    """

    show_option = "--show-agent-errors"  # named in the warning; stage 2 names its own

    def __init__(
        self,
        redact: Redactor,
        stdout: TextIO,
        stderr: TextIO,
        verbose: bool,
        show_agent_errors: bool = False,
    ) -> None:
        self.redact = redact
        self._stdout = stdout
        self._stderr = stderr
        self.verbose = verbose
        self.show_agent_errors = show_agent_errors
        self._warned = False

    def print(self, text: str = "") -> None:
        _write(self._stdout, text + "\n")

    def error(self, text: str) -> None:
        _write(self._stderr, text + "\n")

    def debug(self, text: str) -> None:
        if self.verbose:
            lines = self.redact(text).splitlines()
            self.error("\n".join(f"debug: {line}" for line in lines))

    def agent_text(self, label: str, text: str) -> None:
        """The agent's own words, only on request: whole text redacted, then split."""
        if not self.show_agent_errors or not text.strip():
            return
        if not self._warned:
            self.error(
                f"warning: {self.show_option} prints the agent's and drivers' own text."
                " Known secrets are redacted, but redaction is best-effort: read this"
                " output before sharing it, and don't paste it in public places."
            )
            self._warned = True
        lines = self.redact(text).splitlines()
        self.error("\n".join(f"agent: {label}: {line}" for line in lines))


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
            if not isinstance(name, str) or not ENV_NAME_RE.match(name):
                # Possibly a secret pasted where its variable's name belongs: not shown.
                raise ConfigError(
                    f"{where}: $env must be an environment variable's name; this value is"
                    " not a variable name (not shown)"
                )
            if name not in environ:
                raise ConfigError(f"{where}: environment variable {name} is not set")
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
        if isinstance(value, str) and embeds_credential(value):
            raise ConfigError(
                f"{where}: this value embeds a credential (a URL password or a"
                " password=... part); the harness shows values under this key, so put the"
                " secret under its own key or read the whole value with $env"
            )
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
            data["details"] = "\n".join(
                one_line(line, LINE_LIMIT) for line in self.details.splitlines()[:40]
            )
        data.update(self.extra)
        for key, value in self.extra.items():
            if isinstance(value, list):  # integration names, from the agent
                data[key] = [one_line(v, 80) for v in value[:LIST_LIMIT]]
        data["summary"] = one_line(self.summary, LINE_LIMIT)
        return data


@dataclass
class Results:
    image: str
    target: str
    checks: list[Check] = field(default_factory=list)
    agent: dict[str, Any] = field(default_factory=dict)

    def add(self, check: Check, out: Output) -> None:
        self.checks.append(check)
        # Only the harness's words and parsed facts: never through the redactor, which would
        # rewrite them when a secret equals one of them.
        out.print(
            f"{check.status.upper():4}"
            f"  {one_line(f'{check.id}: {check.summary}', LINE_LIMIT)}"
        )
        if check.details and (check.status in (FAIL, WARN) or out.verbose):
            for line in check.details.splitlines()[:40]:
                out.print(f"        {one_line(line, LINE_LIMIT)}")

    @property
    def failed(self) -> bool:
        return any(c.status == FAIL for c in self.checks)

    def to_json(self) -> dict[str, Any]:
        """The result: the harness's own words and parsed facts only, no agent text."""
        counts = {
            s: sum(c.status == s for c in self.checks) for s in (PASS, WARN, FAIL, SKIP)
        }
        return {
            "schema_version": SCHEMA_VERSION,
            "image": self.image,
            "target": self.target,
            "result": FAIL if self.failed else PASS,
            "counts": counts,
            "agent": self.agent,
            "checks": [c.to_json() for c in self.checks],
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
            stderr = tail(
                proc.stderr
            )  # Docker's own messages: no credential is on its side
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
            self.fails.setdefault(self.current, []).append(text)

        def ok(self, message: str) -> None:
            super().ok(message)
            self.oks.setdefault(self.current, []).append(message)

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


def register_egress_target(docker: Docker, image: str) -> str | None:
    """Describe the egress image to check_image.py as one of its targets; why not, if it can't.

    That image installs this agent as a package, so the custom build marker and the manifest
    check_image.py reads from its workdir are in the installed package: that directory is the
    workdir here, with the image's own workdir on the path for its entry point's modules. The
    image sets no MCD_INTEGRATIONS; its entry point takes the selection from the marker at
    start-up, and so does this description, so the selection check reads the marker and the
    import check expects what the agent will serve.
    """
    try:
        proc = docker.run(
            "run",
            "--rm",
            "--platform",
            PLATFORM,
            "--network",
            "none",
            "-w",
            EGRESS_WORKDIR,
            "--entrypoint",
            EGRESS_PYTHON,
            image,
            "-c",
            IN_CONTAINER_SOURCE,
            "layout",
            timeout=120,
            check=False,
        )
    except DockerError as exc:  # docker's own message: no credential is on its side
        return f"could not look for the agent package in the image: {one_line(str(exc), 200)}"
    try:
        found = parse_result(proc.stdout)
    except (ValueError, RecursionError):
        found = None
    if (
        not isinstance(found, dict)
        or not isinstance(found.get("package_root"), str)
        or not isinstance(found.get("marker"), (str, type(None)))
    ):
        reason = found.get("error") if isinstance(found, dict) else None
        return (
            f"could not find the agent package in the image with {EGRESS_PYTHON}"
            + (f": {one_line(reason, 200)}" if isinstance(reason, str) else "")
            + " (is it an egress agent image?)"
        )
    if found.get("egress") is False:
        return (
            "not an egress agent image (it has no hermes package): check it with the"
            " --target it was built from"
        )
    check_image = load_check_image()
    env = {"PYTHONPATH": EGRESS_WORKDIR}
    if found["marker"] is not None and found["marker"].strip():
        env[SELECTION_ENV] = found["marker"].strip()
    check_image.TARGETS[EGRESS] = check_image.Target(
        python=EGRESS_PYTHON,
        workdir=found["package_root"],
        # An egress agent older than the harness entry point has none to import: its import
        # check covers the drivers only, and agent.health says which version the harness needs.
        entry_modules=EGRESS_ENTRY_MODULES if found.get("harness") is not False else (),
        env=env,
        # The image's own command, run with no Monte Carlo credentials and no network.
        servers=(check_image.Server(EGRESS),),
    )
    return None


# -- the agent running in the image ------------------------------------------------------------


class AgentContainer:
    """The image running the agent's HTTP entry point, reachable only from inside itself."""

    def __init__(
        self, docker: Docker, image: str, target: str, network: str, max_seconds: int
    ) -> None:
        self.egress = target == EGRESS
        if self.egress:
            self.python, self.workdir = EGRESS_PYTHON, EGRESS_WORKDIR
        else:
            spec = load_check_image().TARGETS[target]
            self.python, self.workdir = spec.python, spec.workdir
        self.docker = docker
        self.image = image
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
            *(["-e", f"{AGENT_ENV}={EGRESS}"] if self.egress else []),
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
        # Returned as is: the harness decides on the raw structure, in memory, and only its
        # own words are written out. "raw" (text it couldn't read) is shown only on request.
        try:
            proc = self._exec(self.container, mode, stdin, timeout)
        except DockerError as exc:  # a hung exec fails this check, not the whole run
            return {
                "error": "the docker exec call failed or timed out",
                "raw": str(exc),
            }
        try:
            result = parse_result(proc.stdout)
        except (ValueError, RecursionError):  # not JSON, or nested too deep to read
            result = None
        if result is None:
            return {
                "error": "the container's answer could not be read",
                "raw": proc.stdout + proc.stderr,
            }
        if not isinstance(result, dict):
            return {"error": "the container's answer is not a JSON object"}
        return result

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


def agent_error(
    response: dict[str, Any],
    expected: Callable[[Any], bool] = lambda result: result == VALIDATE_RESULT,
) -> tuple[str | None, str]:
    """(error type, message) from an agent response; (None, "") when it succeeded."""
    """(error type, message) from an agent response; (None, "") when it succeeded.

    The message is the agent's or the container's own text: used to pick a category and shown
    only with --show-agent-errors.
    """
    if "error" in response:
        return (
            "HarnessError",
            f"{response['error']}\n{response.get('raw') or ''}".strip(),
        )
    body = response.get("json")
    if response.get("status") != 200 or not isinstance(body, dict):
        text = response.get("text") or json.dumps(body)
        return "HTTPError", f"HTTP {response.get('status')}: {text}"
    if "__mcd_error__" in body:
        return str(body.get("__mcd_error_type__") or "Error"), str(
            body["__mcd_error__"]
        )
    if "__mcd_result__" not in body or not expected(body["__mcd_result__"]):
        return "UnexpectedResult", json.dumps(body)
    return None, ""


def _strings(value: Any) -> bool:
    return isinstance(value, list) and all(isinstance(v, str) for v in value)


def health_shape_problem(health: dict[str, Any], section: str = "env") -> str | None:
    """What in the health answer the selection check can't read, if anything."""
    platform_info = health.get("platform_info")
    if platform_info is not None and not isinstance(platform_info, dict):
        return "platform_info is not an object"
    values = health.get(section)
    if not isinstance(values, (dict, type(None))):
        return f"{section} is not an object"
    if not isinstance((values or {}).get(SELECTION_ENV), (str, type(None))):
        return f"{section}.{SELECTION_ENV} is not a string"
    reported = (platform_info or {}).get("custom_build_integrations")
    if reported is not None and not _strings(reported):
        return "custom_build_integrations is not a list of names"
    warnings = health.get("warnings")
    if warnings is not None and not _strings(warnings):
        return "warnings is not a list of strings"
    return None


def manifest_shape_problem(info: dict[str, Any]) -> str | None:
    """What in the image's manifest the harness can't read, if anything."""
    integrations = info.get("integrations")
    if integrations is not None and not (
        isinstance(integrations, dict)
        and all(isinstance(k, str) and _strings(v) for k, v in integrations.items())
    ):
        return "integrations is not a map of names to connection types"
    core = info.get("core")
    if core is not None and not _strings(core):
        return "core is not a list of names"
    return None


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
        selection_section: str = "env",
    ) -> None:
        self.agent = agent
        # Where health reports MCD_INTEGRATIONS: the egress agent's service has it under
        # "parameters" (the variables it reads), apollo-agent's entry points under "env".
        self.selection_section = selection_section
        self.results = results
        self.out = out
        self.expected = expected
        self.expected_given = expected_given
        self.timeout = timeout
        self.selection: list[str] | None = None
        self.integrations: dict[str, list[str]] = {}
        self.core: list[str] = []
        self.manifest_read = False
        self.selection_read = False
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
                    "the health response is not the agent's (no version or env)",
                ),
                self.out,
            )
            return False
        if not isinstance(health, dict):
            reason = response.get("error") or f"HTTP {response.get('status')}"
            log = self.agent.logs()
            hint = "run again with --show-agent-errors to see the agent's log"
            if not self.agent.egress and NO_ENTRY_POINT in log:
                # Only this fixed text is looked for; the log itself is shown on request only.
                hint = (
                    "the image has no apollo.interfaces: an egress (Generic) agent image runs"
                    f" its own service, check it with --target {EGRESS}\n{hint}"
                )
            self.results.add(
                Check(
                    "agent.health",
                    "static",
                    FAIL,
                    f"the agent's HTTP entry point did not answer health: {reason}",
                    hint,
                ),
                self.out,
            )
            self.out.agent_text("agent log", log)
            return False
        platform_info = health.get("platform_info")
        if not isinstance(platform_info, dict):
            platform_info = {}
        env = health.get(self.selection_section)
        if not isinstance(env, dict):
            env = {}
        self.results.agent.update(
            fact(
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
        )
        self.results.add(
            Check(
                "agent.health",
                "static",
                PASS,
                f"agent {fact(health.get('version'))} (build {fact(health.get('build'))})"
                " answered health"
                f" in {time.monotonic() - started:.0f}s",
            ),
            self.out,
        )
        error = self._load_info()
        if error is not None:  # "" when _load_info reported it
            if error:
                self.results.add(
                    Check("agent.selection", "static", FAIL, error), self.out
                )
            return True
        problem = health_shape_problem(health, self.selection_section)
        if problem:
            self._unexpected("agent.selection", f"the health answer's {problem}")
            return True
        self._check_selection(env.get(SELECTION_ENV), platform_info, health)
        return True

    def _unexpected(self, check_id: str, summary: str) -> None:
        """An answer of the wrong shape: that check fails, the run goes on."""
        check = Check(check_id, "static", FAIL, summary)
        check.extra.update(category="other", error_type="UnexpectedResult")
        self.results.add(check, self.out)

    def _load_info(self) -> str | None:
        """Read the image's manifest; the error, if it can't ("" when already reported)."""
        info = self.agent.call("info", timeout=60)
        if "error" in info:
            return f"could not read the image's integration manifest: {info['error']}"
        problem = manifest_shape_problem(info)
        if problem:
            self._unexpected("agent.selection", f"the image's manifest: {problem}")
            return ""
        self.integrations = info.get("integrations") or {}
        self.core = info.get("core") or []
        self.manifest_read = True
        return None

    def _check_selection(
        self, raw: str | None, platform_info: dict[str, Any], health: dict[str, Any]
    ) -> None:
        self.selection_read = True
        names = None if raw is None else parse_names(raw)
        self.selection = None if names is None else [one_line(n, 80) for n in names]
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
        if not self.selection_read:
            self.results.add(
                Check(
                    "agent.refusal",
                    "static",
                    SKIP,
                    "the image's selection could not be read",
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
            error_type, message = agent_error(response, lambda result: True)
            if error_type == INTEGRATION_NOT_AVAILABLE:
                refused.append(name)
            else:
                got = error_class(error_type) or (
                    "success" if not error_type else "Error"
                )
                problems.append(
                    f"{connection_type} ({name}, left out) was not refused with"
                    f" {INTEGRATION_NOT_AVAILABLE} (got {got})"
                )
                self.out.agent_text(f"agent.refusal {connection_type}", message)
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
        name = connection.name  # the customer's label, shown as written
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
        error_type, message = agent_error(response, expected_result(connection_type))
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
            category = failure_category(error_type, message)
            what = CATEGORIES[category]
            if category == "not_built":
                what = (
                    f"the image was built without {owner}"
                    if owner
                    else "not a connection type of this agent"
                )
            cls = error_class(error_type)
            check = Check(
                check_id,
                "connection",
                FAIL,
                f"{connection_type}: {what}"
                + (f" ({cls})" if cls and cls != "other" else ""),
            )
            extra["category"] = category
            extra["error_type"] = cls
            self.out.agent_text(check_id, message)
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
        type=lambda name: TARGET_ALIASES.get(name, name),
        choices=TARGETS,
        help="the Dockerfile target it was built from (generic, its old name, is accepted for"
        " proxied); egress for an egress (Generic) agent image built from the hermes-agent"
        " repository",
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
        "--show-agent-errors",
        action="store_true",
        help="also print the agent's and drivers' own error text and log, to stderr only,"
        " redacted best-effort (never in --json). Read it before sharing it",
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
    egress_problem = None
    if args.target == EGRESS and not args.skip_image_checks:
        egress_problem = register_egress_target(docker, args.image)
    if args.skip_image_checks:
        results.add(Check("image", "static", SKIP, "--skip-image-checks"), out)
    elif egress_problem:
        results.add(Check("image", "static", FAIL, egress_problem), out)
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
        "parameters" if args.target == EGRESS else "env",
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
        if out.show_agent_errors:
            out.agent_text("agent log", agent.logs())
    except ConfigError:
        raise
    except Exception as exc:  # noqa: BLE001 - report what ran so far, and the JSON
        # Its text may quote agent data: shown only on request, like the agent's own text.
        summary = f"{type(exc).__name__}" + (
            f": {exc}" if isinstance(exc, DockerError) else ""
        )
        results.add(Check("harness", "static", FAIL, summary), out)
        out.agent_text("harness", str(exc))
    finally:
        agent.stop()
    return results


def summarize(results: Results, out: Output) -> None:
    data = results.to_json()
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
    text = json.dumps(results.to_json(), indent=2, allow_nan=False) + "\n"
    try:
        Path(path).write_text(text, encoding="utf-8")
    except OSError as exc:
        out.error(f"error: cannot write {path}: {exc.strerror}")
        return False
    return True


def _terminate(signum: int, frame: Any) -> None:
    raise KeyboardInterrupt  # unwinds through run()'s cleanup, which removes the container


# The image contract checks (scripts/image_checks/check_image.py) read the lock with tomllib.
MIN_PYTHON = (3, 11)


def python_too_old() -> str | None:
    """One line, worded like check_image.py's, when this Python is too old; None otherwise."""
    version = sys.version_info
    if tuple(version[:2]) >= MIN_PYTHON:
        return None
    found = ".".join(str(part) for part in version[:3])
    wanted = ".".join(str(part) for part in MIN_PYTHON)
    return (
        f"check_agent_image.py needs Python {wanted} or newer (this is {found}): run it"
        " with a newer python3"
    )


def main(
    argv: list[str] | None = None,
    stdout: TextIO | None = None,
    stderr: TextIO | None = None,
    environ: dict[str, str] | None = None,
) -> int:
    too_old = python_too_old()
    if too_old:  # before anything runs: never report a weaker check as a result
        _write(stderr or sys.stderr, f"error: {too_old}\n")
        return 2
    args = parse_args(sys.argv[1:] if argv is None else argv)
    out = Output(
        Redactor(),
        stdout or sys.stdout,
        stderr or sys.stderr,
        args.verbose,
        args.show_agent_errors,
    )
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
        out.error(f"error: the harness failed: {type(exc).__name__}")
        out.agent_text("harness", str(exc))
        out.debug(traceback.format_exc())
        return 1
    summarize(results, out)
    if args.json_path and not write_json(args.json_path, results, out):
        return 1
    return 1 if results.failed else 0


if __name__ == "__main__":
    sys.exit(main())
