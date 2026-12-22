#!/usr/bin/env python3
"""Run Monte Carlo's own connection validations against an agent image (test harness, stage 2).

Usage:
    # Test before the switch (Generic agent): a temporary test agent on its own deployment.
    python3 scripts/harness/validate_with_monte_carlo.py test-agent --image my-agent:generic \\
        --validations validations.json [--expect-integrations snowflake,postgres] \\
        (--dry-run | --yes) [--json result.json]

    # Test before the switch, on a test agent you deployed and registered yourself (cloud).
    python3 scripts/harness/validate_with_monte_carlo.py validate-credentials \\
        --deployment-id ID --validations validations.json [--agent-id ID] [--dry-run]

    # Switch, then validate: the existing connections of an agent already on the new image.
    python3 scripts/harness/validate_with_monte_carlo.py validate-connections --agent-id ID \\
        [--connection-id ID ...] [--expect-integrations ...] [--dry-run]

The validations run in Monte Carlo (data-collector sends them to the agent), the same path as
adding a connection, so a registered agent is needed. Everything goes through Monte Carlo's REST
API (v2) with your API key, read from the environment (MCD_API_ID and MCD_API_TOKEN, or the
CLI's MCD_DEFAULT_API_ID and MCD_DEFAULT_API_TOKEN) or from standard input
(--api-key-stdin): never from an argument. The key, the test agent's token and the credentials
in the validations file are never printed or written; the agent token reaches the test
container through ``docker cp`` from standard input, never through an argument, the
environment or a file on this machine. See docs/image-harness.md (stage 2).

test-agent creates a deployment, an agent token and an agent (and starts the image locally as
that agent), and ALWAYS deletes them again, also after a failure or Ctrl-C. It needs --yes;
--dry-run prints the plan and runs only read-only checks.

Exit status: 0 something was validated, nothing failed and every check ran (warnings allowed);
1 a validation failed, a check did not run (BACKEND), a listed entry was skipped (SKIP),
nothing was validated, a setup step was refused, or something could not be cleaned up;
2 a usage, configuration or read-only pre-check error; 130 interrupted.
Stdlib only, Python 3.11+.
"""

from __future__ import annotations

import argparse
import http.client
import io
import json
import os
import re
import signal
import subprocess
import sys
import tarfile
import traceback
import urllib.error
import urllib.parse
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Iterable, TextIO

HERE = Path(__file__).resolve().parent
LAYER3_DIR = HERE.parent / "layer3"

SCHEMA_VERSION = 1
DEFAULT_API_URL = "https://api.getmontecarlo.com"
# Deployments an account may hold unless Support raised it. Not readable through the API.
DEFAULT_DEPLOYMENT_LIMIT = 4
COLLECTOR_DEPLOYMENT_TYPES = frozenset({"COLLECTION_AGENT", "COLLECTION_DATA_STORE"})
TEST_NAME_PREFIX = "mc-harness-test-"
# Generic registration answers 503 until the agent has connected: Monte Carlo checks once.
REGISTER_RETRY_SECONDS = 20
DELETE_RETRY_SECONDS = 10
DELETE_ATTEMPTS = 6
# Inside the test container (hermes-agent reads the token file named by MCD_TOKEN_FILE_PATH).
TOKEN_DIR = "mcd-harness"
TOKEN_FILE_IN_CONTAINER = f"/tmp/{TOKEN_DIR}/token.json"
PLATFORM = "linux/amd64"
PAGE_LIMIT = 100
MAX_PAGES = 200

EXIT_OK, EXIT_FAIL, EXIT_USAGE, EXIT_INTERRUPTED = 0, 1, 2, 130

# The agent's refusal (apollo IntegrationNotAvailableError), as data-collector reports it.
REFUSAL_RE = re.compile(r"built without ([a-z0-9][a-z0-9-]{0,63})")
UPGRADE_GATE_RE = re.compile(r"needs to be upgraded", re.IGNORECASE)
# A Generic agent's deployment refuses credentials Monte Carlo would store.
SELF_HOSTED_ONLY_RE = re.compile(
    r"only self-hosted credentials are supported", re.IGNORECASE
)
UUID_RE = re.compile(
    r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$"
)
CREDENTIALS_TYPE_RE = re.compile(
    r"^[a-z0-9][a-z0-9-]{0,63}(/[a-z0-9][a-z0-9-]{0,63})?$"
)
INTEGRATION_RE = re.compile(r"^[a-z0-9][a-z0-9-]{0,63}$")
LOCAL_HOSTS = frozenset({"localhost", "127.0.0.1", "::1"})
# A create Monte Carlo rejected without running it (429, 503) is sent again, up to this many
# times in all; a create with no usable answer is looked for this many times, this far apart.
CREATE_ATTEMPTS = 3
CREATE_RETRY_SECONDS = 10
# The Generic agent's port, as its Helm chart sets it (--docker-env PORT overrides).
AGENT_PORT = 8080
LOOKUP_ATTEMPTS = 4
LOOKUP_WAIT_SECONDS = 5
# The API key's variables: never handed to the docker CLI, nor through --docker-env.
API_KEY_ENV = frozenset(
    {"MCD_API_ID", "MCD_API_TOKEN", "MCD_DEFAULT_API_ID", "MCD_DEFAULT_API_TOKEN"}
)

PASS, FAIL, WARN, EXPECTED, SKIP, BACKEND = (
    "PASS",
    "FAIL",
    "WARN",
    "EXPECTED",
    "SKIP",
    "BACKEND",
)
OUTCOMES = (FAIL, PASS, EXPECTED, WARN, SKIP, BACKEND)


def _load(name: str, directory: Path) -> Any:
    sys.path.insert(0, str(directory))
    try:
        return __import__(name)
    finally:
        sys.path.remove(str(directory))


# Shared, not copied: Layer 3's API client and run classification, stage 1's credential
# handling (secrets file resolution, redaction, output).
mc = _load("mc_check", LAYER3_DIR)
stage1 = _load("check_agent_image", HERE)


class UsageError(Exception):
    """Bad arguments, input files, API key, or a pre-check that stops the run (exit 2)."""


class SetupError(Exception):
    """Monte Carlo or Docker refused a step of the test agent's setup (exit 1)."""


class CertificateError(SetupError):
    """Python could not verify Monte Carlo's TLS certificate: every call would fail the same
    way, so the run stops at the first one (exit 1)."""

    def __init__(self, what: str, reason: str) -> None:
        super().__init__(
            f"{what}: Python could not verify the TLS certificate of Monte Carlo's API"
            f"{f' ({reason})' if reason else ''}. If it cannot find the issuer certificate,"
            " this Python has no usable CA certificates: Python from python.org on macOS"
            ' ships without them, so run "Install Certificates.command" in its folder under'
            " /Applications, or set SSL_CERT_FILE to a CA bundle file (behind a"
            " TLS-inspecting proxy, one that includes the proxy's CA). A hostname mismatch"
            " points at the --api-url host; an expired or not yet valid certificate, at this"
            " machine's clock"
        )


# What redaction leaves alone: outcomes, the test's name and the ids the harness itself knows
# (the ones it created or was given) are its own facts, and a short secret must not turn them
# into something the user cannot act on. Any other id-shaped text is redacted as usual.
_KEEP_RE = re.compile(
    r"\b(?:PASS|FAIL|WARN|EXPECTED|SKIP|BACKEND)\b|mc-harness-test-[0-9a-f]{8}"
)


def redact_text(redact: Any, text: str, known: Iterable[str] = ()) -> str:
    """Redact like stage 1, except a match that lies wholly inside an outcome, the test's name
    or a ``known`` id. A secret that merely contains one of them is still redacted whole.
    """
    pattern = getattr(redact, "_pattern", None)
    if not isinstance(pattern, re.Pattern):
        return redact(text)
    kept = [m.span() for m in _KEEP_RE.finditer(text)]
    for value in known:
        start = text.find(value)
        while value and start >= 0:
            kept.append((start, start + len(value)))
            start = text.find(value, start + 1)

    def replace(match: re.Match[str]) -> str:
        start, end = match.span()
        if any(k_start <= start and end <= k_end for k_start, k_end in kept):
            return match.group(0)
        return stage1.REDACTED

    return pattern.sub(replace, text)


# Report fields that hold the harness's own words, never a message: left as they are.
_FACT_KEYS = frozenset(
    {
        "schema_version",
        "kind",
        "mode",
        "result",
        "outcome",
        "test_name",
        "deployment_id",
        "agent_id",
    }
)


def redact_value(redact: Any, value: Any, known: Iterable[str] = ()) -> Any:
    """Redact the strings of a JSON value, never its keys, its structure or its facts."""
    if isinstance(value, str):
        return redact_text(redact, value, known)
    if isinstance(value, dict):
        return {
            k: v if k in _FACT_KEYS else redact_value(redact, v, known)
            for k, v in value.items()
        }
    if isinstance(value, list):
        return [redact_value(redact, v, known) for v in value]
    return value


class Output(stage1.Output):
    """Stage 1's output, redacting everything it writes: a message can carry an exception's
    text or a field Monte Carlo echoed back, not only the agent's own words."""

    show_option = "--show-messages"

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.known: set[str] = set()  # ids the harness created or was given

    def print(self, text: str = "") -> None:
        super().print(redact_text(self.redact, text, self.known))

    def error(self, text: str) -> None:
        super().error(redact_text(self.redact, text, self.known))


def know(out: Any, *ids: Any) -> None:
    """Ids the harness created or was given: printed as they are, never redacted."""
    known = getattr(out, "known", None)
    if known is not None:
        known.update(str(i) for i in ids if i and UUID_RE.match(str(i)))


# -- signals -----------------------------------------------------------------------------------

# SIGINT, SIGTERM and SIGHUP raise KeyboardInterrupt, which unwinds through the teardown. While
# the teardown is between steps (or writing the report) they are held, so that a second signal
# can cut a step short but never skip the steps after it.
#
# The hold is switched with plain assignments, never through a call: CPython runs a signal
# handler only at a call or a backward jump, so no handler can run between an assignment and
# the try or finally that pairs with it.
_HOLD = [False]


def _terminate(signum: int, frame: Any) -> None:
    if _HOLD[0]:
        return
    raise KeyboardInterrupt


# -- API ---------------------------------------------------------------------------------------


def api_url(value: str) -> str:
    """The API's base URL. https only, apart from a local test server."""
    parsed = urllib.parse.urlsplit(value)
    if parsed.scheme not in ("https", "http") or not parsed.hostname:
        raise UsageError("--api-url must be an https:// URL")
    if parsed.scheme == "http" and parsed.hostname not in LOCAL_HOSTS:
        raise UsageError(
            "--api-url must be https://: the API key would travel in clear"
        )
    if parsed.path not in ("", "/") or parsed.query or parsed.username:
        raise UsageError("--api-url is the API's base URL, such as " + DEFAULT_API_URL)
    return f"{parsed.scheme}://{parsed.netloc}"


def read_api_key(
    environ: dict[str, str], stdin: TextIO | None, from_stdin: bool
) -> tuple[str, str]:
    if from_stdin:
        if stdin is None:
            raise UsageError("--api-key-stdin: no standard input")
        lines = stdin.read().splitlines()
        if len(lines) < 2 or not lines[0].strip() or not lines[1].strip():
            raise UsageError(
                "--api-key-stdin expects two lines: the API key id, then its secret"
            )
        return lines[0].strip(), lines[1].strip()
    for id_name, token_name in (
        ("MCD_API_ID", "MCD_API_TOKEN"),
        ("MCD_DEFAULT_API_ID", "MCD_DEFAULT_API_TOKEN"),
    ):
        key_id = (environ.get(id_name) or "").strip()
        secret = (environ.get(token_name) or "").strip()
        if key_id and secret:
            if any(ord(c) < 33 or ord(c) == 127 for c in key_id + secret):
                raise UsageError(
                    f"{id_name} or {token_name} has a space or a control character in it"
                )
            return key_id, secret
    raise UsageError(
        "no API key: set MCD_API_ID and MCD_API_TOKEN (or MCD_DEFAULT_API_ID and"
        " MCD_DEFAULT_API_TOKEN), or pass --api-key-stdin"
    )


class ApiError(Exception):
    """An API call answered an error. Carries the status and the problem code only."""

    def __init__(
        self,
        what: str,
        status: int | None,
        code: str | None = None,
        reason: str = "",
        retry_after: float | None = None,
    ):
        detail = f"HTTP {status}" if status else f"no usable answer{reason}"
        super().__init__(f"{what}: {detail}{f' ({code})' if code else ''}")
        self.status = status
        self.code = code
        self.retry_after = retry_after

    def never_ran(self) -> bool:
        """Monte Carlo answered that it did not run the request: a 4xx other than 408 (a
        timeout, which may have run), or a 503 (the API marks its creates safe to retry on 429
        and 503). Anything else may have run."""
        return self.status is not None and (
            (400 <= self.status < 500 and self.status != 408) or self.status == 503
        )


class Client:
    """The API v2 calls of stage 2 (routes listed in docs/image-harness.md)."""

    def __init__(self, api: Any) -> None:
        self.api = api

    def _call(
        self,
        what: str,
        method: str,
        path: str,
        payload: dict[str, Any] | None = None,
        retry: bool = True,
    ) -> Any:
        headers = self.api.rest_headers()
        body = None
        if payload is not None:
            headers["Content-Type"] = "application/json"
            body = json.dumps(payload).encode()
        url = f"{self.api.base}/api/v2/{path}"
        try:
            if retry:
                response = mc.request_with_retry(method, url, headers, body)
            else:
                response = mc.http(method, url, headers, body)
        except mc.HttpError as error:
            raise ApiError(
                what, error.status, error.code, retry_after=error.retry_after
            ) from None
        except mc.CertificateError as error:
            raise CertificateError(what, error.reason) from None
        except mc.BackendError as error:
            raise ApiError(what, None, reason=f" ({error})") from None
        except (urllib.error.URLError, OSError) as error:
            if mc.is_certificate_error(error):
                raise CertificateError(
                    what, mc.certificate_error(error).reason
                ) from None
            cause = getattr(error, "reason", error)
            raise ApiError(what, None, reason=f" ({type(cause).__name__})") from None
        except http.client.HTTPException as error:
            raise ApiError(what, None, reason=f" ({type(error).__name__})") from None
        if response.status == 204 or not response.body:
            return None
        try:
            return response.json()
        except ValueError:
            raise ApiError(what, response.status, "not_json") from None

    def list_deployments(self) -> list[dict[str, Any]]:
        found = self._call("list deployments", "GET", "deployments")
        return [d for d in found or [] if isinstance(d, dict)]

    def create_deployment(self, name: str) -> dict[str, Any]:
        # One attempt: a retried POST can create a second deployment. Teardown finds whatever
        # this one created by its unique name.
        return self._call(
            "create deployment",
            "POST",
            "deployments",
            {"type": "COLLECTION_AGENT", "runtime_platform": "GENERIC", "name": name},
            retry=False,
        )

    def delete_deployment(self, deployment_id: str) -> None:
        self._call("delete deployment", "DELETE", f"deployments/{deployment_id}")

    def create_token(self, deployment_id: str) -> dict[str, Any]:
        return self._call(
            "create agent token",
            "POST",
            "collection-agents/generic/credentials/token",
            {
                "deployment_id": deployment_id,
                "description": "harness stage 2 test agent",
            },
            retry=False,  # as for the deployment: teardown finds it by its deployment
        )

    def list_tokens(self, deployment_id: str) -> list[dict[str, Any]]:
        found = self._call(
            "list agent tokens",
            "GET",
            "collection-agents/generic/credentials?"
            + urllib.parse.urlencode({"deployment_id": deployment_id}),
        )
        return [
            c
            for c in found or []
            if isinstance(c, dict) and str(c.get("type") or "").upper() == "TOKEN"
        ]

    def delete_token(self, credential_id: str) -> None:
        self._call(
            "delete agent token",
            "DELETE",
            f"collection-agents/generic/credentials/token/{credential_id}",
        )

    def register_generic(self, deployment_id: str, name: str) -> dict[str, Any]:
        # One attempt: the caller retries the 503 on Monte Carlo's own schedule.
        return self._call(
            "register agent",
            "POST",
            "collection-agents/generic",
            {"deployment_id": deployment_id, "name": name},
            retry=False,
        )

    def list_agents(self) -> list[dict[str, Any]]:
        found = self._call("list agents", "GET", "collection-agents")
        return [a for a in found or [] if isinstance(a, dict)]

    def get_agent(self, agent_id: str) -> dict[str, Any]:
        return self._call("read agent", "GET", f"collection-agents/{agent_id}")

    def delete_agent(self, agent_id: str) -> None:
        self._call("delete agent", "DELETE", f"collection-agents/{agent_id}")

    def list_connections(self) -> list[dict[str, Any]]:
        items: list[dict[str, Any]] = []
        cursor: str | None = None
        for _ in range(MAX_PAGES):
            query = {"limit": str(PAGE_LIMIT)}
            if cursor:
                query["cursor"] = cursor
            page = self._call(
                "list connections",
                "GET",
                "connections?" + urllib.parse.urlencode(query),
            )
            if not isinstance(page, dict):
                raise ApiError("list connections", 200, "unexpected_shape")
            items += [c for c in page.get("items") or [] if isinstance(c, dict)]
            cursor = page.get("next_cursor")
            if not cursor:
                return items
        raise ApiError("list connections", 200, "too_many_pages")

    def delete_connection(self, connection_id: str) -> None:
        self._call("delete connection", "DELETE", f"connections/{connection_id}")


# -- validations file --------------------------------------------------------------------------


@dataclass
class CredentialsCheck:
    name: str
    credentials_type: str
    body: dict[str, Any]
    expect_refused: bool = False


def load_validations(
    path: str, redact: Any, environ: dict[str, str]
) -> list[CredentialsCheck]:
    """Read the validations file: one entry per set of credentials to validate, each sent to
    ``POST /api/v2/credentials/<credentials_type>/validate`` with the test deployment's id.
    Values use stage 1's rules ({"$env"}, {"$file"}, secrets by key). Errors carry no values.
    """
    try:
        raw = json.loads(Path(path).read_text(encoding="utf-8"))
    except OSError as exc:
        raise UsageError(
            f"cannot read the validations file {path}: {exc.strerror}"
        ) from None
    except ValueError as exc:
        raise UsageError(
            f"the validations file {path} is not valid JSON: {exc}"
        ) from None
    entries = raw.get("validations") if isinstance(raw, dict) else None
    if not isinstance(entries, list) or not entries:
        raise UsageError(
            f'{path}: expected {{"validations": [...]}} with at least one entry'
        )
    base = Path(path).resolve().parent
    checks: list[CredentialsCheck] = []
    names: set[str] = set()
    for index, entry in enumerate(entries):
        where = f"{path}: validations[{index}]"
        if not isinstance(entry, dict):
            raise UsageError(f"{where} is not an object")
        unknown = set(entry) - {"name", "credentials_type", "body", "expect_refused"}
        if unknown:
            raise UsageError(f"{where}: unknown keys {sorted(unknown)}")
        credentials_type = entry.get("credentials_type")
        if not isinstance(credentials_type, str) or not CREDENTIALS_TYPE_RE.match(
            credentials_type
        ):
            raise UsageError(
                f"{where}: credentials_type must be the API's credentials path, such as"
                ' "snowflake" or "self-hosted/aws"'
            )
        name = entry.get("name", f"{credentials_type}-{index + 1}")
        if not isinstance(name, str) or not name.strip() or len(name) > 100:
            raise UsageError(f"{where}: name must be a non-empty string")
        name = stage1.one_line(name)
        if name in names:
            raise UsageError(f"{where}: duplicate name {name!r}")
        names.add(name)
        expect_refused = entry.get("expect_refused", False)
        if not isinstance(expect_refused, bool):
            raise UsageError(f"{where} ({name}): expect_refused must be true or false")
        body = entry.get("body")
        if not isinstance(body, dict):
            raise UsageError(f"{where} ({name}): body must be an object")
        if "deployment_id" in body:
            raise UsageError(
                f"{where} ({name}): leave deployment_id out of body; the harness sets it"
            )
        try:
            resolved = resolve_body(
                body, f"{where} ({name}).body", base, environ, redact
            )
        except stage1.ConfigError as exc:
            raise UsageError(str(exc)) from None
        checks.append(
            CredentialsCheck(name, credentials_type, resolved, expect_refused)
        )
    return checks


# API fields that name a setting, not a secret, beyond stage 1's connection settings; compared
# like stage 1's keys (without case, "_", "-" or "."). Plain values under them are kept as they
# are; {"$env"} and {"$file"} values are still secrets.
BODY_SETTING_KEYS = frozenset(
    {
        "connectiontype",
        "awsregion",
        "tdsslmode",
        "tdlogmech",
        "authtype",
        "authenticationtype",
    }
)


def resolve_body(
    body: dict[str, Any], where: str, base: Path, environ: dict[str, str], redact: Any
) -> dict[str, Any]:
    resolved: dict[str, Any] = {}
    for key, value in body.items():
        name = re.sub(r"[_\-.\s]", "", key.lower())
        if name in BODY_SETTING_KEYS and isinstance(value, (str, int, bool)):
            if isinstance(value, str) and stage1.embeds_credential(value):
                raise UsageError(f"{where}.{key}: this value embeds a credential")
            resolved[key] = value
        else:
            resolved[key] = stage1._resolve({key: value}, where, base, environ, redact)[
                key
            ]
    return resolved


# -- results -----------------------------------------------------------------------------------


@dataclass
class Outcome:
    name: str
    kind: str  # the credentials type or the connection type
    outcome: str
    failed_validations: list[dict[str, str]] = field(default_factory=list)
    refused_integration: str | None = None
    notes: list[str] = field(default_factory=list)
    # The validations' own messages: printed only with --show-messages, never written.
    messages: list[str] = field(default_factory=list)
    # Every validation Monte Carlo ran, in its order: name, description, outcome and how many
    # errors and warnings it reported. Never their messages. Names and descriptions are kept
    # whole here and made printable only when shown (shown_validations), after redaction.
    validations: list[dict[str, Any]] = field(default_factory=list)

    def shown_failures(self, out: Any) -> list[dict[str, str]]:
        """The failed validations as printed and written: a name of a run that listed
        validations is shown as in the listing; with none, the name is the harness's or Layer
        3's own marker, "(run)", kept as it is."""
        if not self.validations:
            return [dict(v) for v in self.failed_validations]
        return [
            {"name": shown_name(out, v["name"]), "outcome": v["outcome"]}
            for v in self.failed_validations
        ]

    def as_dict(self, out: Any) -> dict[str, Any]:
        return {
            "name": self.name,
            "type": self.kind,
            "outcome": self.outcome,
            "refused_integration": self.refused_integration,
            "failed_validations": self.shown_failures(out),
            "validations": shown_validations(out, self.validations),
            "notes": self.notes,
        }


def _count(value: Any) -> int:
    return len(value) if isinstance(value, list) else 0


_NOT_A_NAME_RE = re.compile(r"[^\w.-]")


def _redacted(out: Any, text: str) -> str:
    return redact_text(out.redact, text, getattr(out, "known", ()))


def shown_name(out: Any, name: str) -> str:
    """A validation's name as the harness prints and writes it, in the listing and in the
    failures alike: redacted first, then one word (any other character becomes ``?``, the
    redaction marker excepted) so that it cannot fake a column, then cut."""
    parts = _redacted(out, name).split(stage1.REDACTED)
    word = stage1.REDACTED.join(_NOT_A_NAME_RE.sub("?", part) for part in parts)
    return stage1.one_line(word, 120)


def shown_description(out: Any, description: str) -> str:
    """Redacted first, then one line with single spaces (the listing separates its columns
    with two), then cut: a cut or a collapse first could break a secret's match."""
    return stage1.one_line(" ".join(_redacted(out, description).split()), 120)


def shown_validations(
    out: Any, validations: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    return [
        {
            **v,
            "name": shown_name(out, v["name"]),
            "description": shown_description(out, v["description"]),
        }
        for v in validations
    ]


def list_validations(run: dict[str, Any]) -> list[dict[str, Any]]:
    """Every validation of a run, classified as Layer 3 classifies one (PASS, FAIL, WARN, or
    SKIP: not run, such as after a failed prerequisite). Names and descriptions are Monte
    Carlo's own words (redacted like everything else when printed or written); the errors and
    warnings are counted, never copied.
    """
    return [
        {
            # Raw, as Layer 3 names a failed one: shown_name makes it printable, after
            # redaction (made printable first, a secret would no longer match).
            "name": str(v.get("name") or "?"),
            "description": (
                v["description"] if isinstance(v.get("description"), str) else ""
            ),
            "outcome": mc.classify_validation(v),
            "errors": _count(v.get("errors")),
            "warnings": _count(v.get("warnings")),
        }
        for v in run.get("validations") or []
        if isinstance(v, dict)
    ]


def _texts(
    run: dict[str, Any], keys: tuple[str, ...] = ("errors", "warnings")
) -> list[str]:
    texts: list[str] = []
    for validation in run.get("validations") or []:
        if not isinstance(validation, dict):
            continue
        for key in keys:
            for item in validation.get(key) or []:
                if isinstance(item, dict):
                    for part in ("friendly_message", "cause", "resolution"):
                        if isinstance(item.get(part), str):
                            texts.append(item[part])
    return texts


def refused_integration(texts: list[str]) -> str | None:
    for text in texts:
        found = REFUSAL_RE.search(text)
        if found:
            return found.group(1)
    return None


def classify(
    name: str,
    kind: str,
    run: dict[str, Any] | None,
    error: str | None,
    expect_refused: bool,
) -> Outcome:
    """Layer 3's classification (mc_check.classify_run), plus the agent's refusal."""
    if run is None:
        outcome = BACKEND if error and error.startswith("backend") else FAIL
        result = Outcome(name, kind, outcome, [{"name": "(run)", "outcome": outcome}])
        result.notes.append(error or "no run")
        if expect_refused:
            result.notes.append(
                "expected the image to refuse this; the check did not run, so the refusal is"
                " not verified"
            )
        return result
    layer3 = mc.classify_run(kind, "", run)
    result = Outcome(
        name,
        kind,
        layer3.outcome,
        # Raw: shown_failures makes the names printable, after redaction.
        [
            {"name": v["name"], "outcome": v["outcome"]}
            for v in layer3.failed_validations
        ],
    )
    result.validations = list_validations(run)
    texts = _texts(run)
    # Raw: made one line and cut only when printed, after redaction (summarize).
    result.messages = texts
    # Only an error is a refusal: a warning quoting the words does not fail a passing run.
    result.refused_integration = refused_integration(_texts(run, ("errors",)))
    if result.refused_integration:
        integration = result.refused_integration
        result.outcome = FAIL
        if expect_refused:
            result.outcome = EXPECTED
            result.notes.append(
                f"refused as expected: the image was built without {integration}"
            )
        else:
            result.notes.append(
                f"refused: this image was built without {integration}. Expected if you left"
                f" {integration} out of MCD_INTEGRATIONS on purpose; otherwise rebuild with it"
            )
    elif expect_refused:
        result.outcome = FAIL
        if layer3.outcome == FAIL:
            result.notes.append(
                "expected the image to refuse this (expect_refused), but it was not refused:"
                " the check failed for another reason first"
            )
        else:
            result.notes.append(
                "expected the image to refuse this (expect_refused), but it did not: the"
                " integration is in the image"
            )
    if any(SELF_HOSTED_ONLY_RE.search(t) for t in _texts(run, ("errors",))):
        result.notes.append(
            "a Generic agent takes only self-hosted credentials: use a self-hosted/..."
            " credentials_type (such as self-hosted/aws) for this entry"
        )
    if any(UPGRADE_GATE_RE.search(t) for t in texts):
        result.notes.append(
            "Monte Carlo refused the agent's version: build the image with a real version and"
            " build number (docs/custom-images.md), or the stored agent record is stale"
        )
    return result


def run_one(
    api: Any,
    name: str,
    kind: str,
    path: str,
    payload: dict[str, Any] | None,
    timeout: int,
    expect_refused: bool = False,
    conflict_is_skip: bool = False,
) -> Outcome:
    try:
        run = mc.run_validation(api, "", mc.now() + timeout, path, payload)
    except mc.CertificateError as error:
        raise CertificateError(f"validate {name}", error.reason) from None
    except mc.BackendError as error:
        return classify(name, kind, None, f"backend: {error}", expect_refused)
    except mc.HttpError as error:
        if conflict_is_skip and error.status == 409:
            # A connection with no deployment, or of a type with no checks (s3, hive-s3).
            result = Outcome(name, kind, SKIP)
            result.notes.append("Monte Carlo has no checks to run for this connection")
            return result
        code = f" ({error.code})" if error.code else ""
        return classify(
            name,
            kind,
            None,
            f"the API answered HTTP {error.status}{code}",
            expect_refused,
        )
    except http.client.HTTPException as error:
        return classify(
            name, kind, None, f"backend: {type(error).__name__}", expect_refused
        )
    except ValueError:
        return classify(
            name, kind, None, "backend: response was not JSON", expect_refused
        )
    return classify(name, kind, run, None, expect_refused)


# -- agent record ------------------------------------------------------------------------------


@dataclass
class Expectation:
    version: str | None = None
    build: str | None = None
    # None: not given; ["all"]: a full image.
    integrations: list[str] | None = None

    def given(self) -> bool:
        return any(v is not None for v in (self.version, self.build, self.integrations))


def parse_integrations(value: str) -> list[str]:
    names = sorted({n.strip() for n in value.split(",") if n.strip()})
    if not names or any(not INTEGRATION_RE.match(n) for n in names):
        raise argparse.ArgumentTypeError(
            "a comma-separated list of integration names, or all"
        )
    if "all" in names and len(names) > 1:
        raise argparse.ArgumentTypeError("all cannot be combined with names")
    return names


def agent_facts(record: dict[str, Any]) -> dict[str, Any]:
    integrations = record.get("custom_build_integrations")
    return {
        "id": stage1.one_line(record.get("id") or "", 64),
        "deployment_id": stage1.one_line(record.get("deployment_id") or "", 64),
        "image_version": stage1.fact(record.get("image_version")),
        "image_build": stage1.fact(record.get("image_build")),
        "custom_build": record.get("custom_build") is True,
        "custom_build_integrations": (
            sorted(stage1.one_line(i, 64) for i in integrations if isinstance(i, str))
            if isinstance(integrations, list)
            else []
        ),
        "enabled": record.get("enabled") is True,
    }


def record_mismatches(facts: dict[str, Any], expect: Expectation) -> list[str]:
    found: list[str] = []
    if expect.version is not None and facts["image_version"] != expect.version:
        found.append(f"version {facts['image_version']}, you expect {expect.version}")
    if expect.build is not None and str(facts["image_build"]) != expect.build:
        found.append(f"build {facts['image_build']}, you expect {expect.build}")
    if expect.integrations is not None:
        if expect.integrations == ["all"]:
            if facts["custom_build"]:
                found.append("a custom build, you expect a full image")
        elif not facts["custom_build"]:
            found.append(
                f"a full image, you expect a custom build of {','.join(expect.integrations)}"
            )
        elif facts["custom_build_integrations"] != expect.integrations:
            found.append(
                f"integrations {','.join(facts['custom_build_integrations']) or '(none)'},"
                f" you expect {','.join(expect.integrations)}"
            )
    return found


def check_agent(
    client: Client, out: Any, agent_id: str, expect: Expectation, live: bool
) -> dict[str, Any]:
    """Read the stored agent record (and, if asked, ask the running agent) and warn when they
    don't match what the user said they deployed. Never a pass or fail: the stored record is
    refreshed some time after the image changes, so it can be stale either way."""
    report: dict[str, Any] = {"warnings": []}
    try:
        facts = agent_facts(client.get_agent(agent_id) or {})
    except ApiError as error:
        report["warnings"].append(f"could not read the agent record: {error}")
        out.print(f"warning: could not read the agent record ({error})")
        return report
    report["record"] = facts
    out.print(
        f"agent record (stored by Monte Carlo, may be stale): version={facts['image_version']}"
        f" build={facts['image_build']} custom_build={str(facts['custom_build']).lower()}"
        f" integrations={','.join(facts['custom_build_integrations']) or '-'}"
    )
    mismatches = record_mismatches(facts, expect)
    for mismatch in mismatches:
        line = (
            f"the stored agent record says {mismatch}. Monte Carlo refreshes this record some"
            " time after an image change, so it may be stale; it is not proof of which image"
            " is running"
        )
        report["warnings"].append(line)
        out.print(f"warning: {line}")
    if not expect.given():
        out.print(
            "note: pass --expect-version/--expect-build/--expect-integrations to compare the"
            " record with what you deployed"
        )
    if live:
        try:
            health, reason = mc.health_poll(client.api, agent_id)
        except mc.UsageError as error:
            health, reason = None, str(error)
        if health is None:
            line = f"the agent did not answer a live check ({stage1.one_line(reason, 120)})"
            report["warnings"].append(line)
            out.print(f"warning: {line}")
        else:
            report["live"] = {"version": health.version, "build": health.build}
            out.print(
                f"agent live check: version={health.version} build={health.build}"
            )
            live_mismatch = (
                expect.version is not None and health.version != expect.version
            ) or (expect.build is not None and health.build != expect.build)
            if live_mismatch:
                line = (
                    "the running agent reports another version or build than you expect: the"
                    " validations may run against another image"
                )
                report["warnings"].append(line)
                out.print(f"warning: {line}")
    return report


# -- docker ------------------------------------------------------------------------------------


def run_docker(
    args: list[str], stdin: bytes | None = None, timeout: float = 300
) -> tuple[int, str, str]:
    """Runs the docker CLI. Arguments and environment never carry a secret; only the token tar
    travels on stdin. Returns (exit code, stdout, last line of stderr)."""
    try:
        proc = subprocess.run(
            ["docker", *args],
            input=stdin,
            capture_output=True,
            timeout=timeout,
            env={k: v for k, v in os.environ.items() if k not in API_KEY_ENV},
        )
    except FileNotFoundError:
        return 127, "", "docker is not installed or not on PATH"
    except subprocess.TimeoutExpired:
        return 124, "", f"docker {args[0]} timed out"
    lines = proc.stderr.decode("utf-8", "replace").strip().splitlines()
    return (
        proc.returncode,
        proc.stdout.decode("utf-8", "replace"),
        # Not cut: the caller's message is redacted when printed, and a cut could split a
        # secret so that redaction no longer recognises it.
        stage1.one_line(lines[-1] if lines else ""),
    )


def token_tar(mcd_id: str, mcd_token: str) -> bytes:
    """A tar archive holding the agent's token file, for ``docker cp -`` from stdin."""
    content = json.dumps({"mcd_id": mcd_id, "mcd_token": mcd_token}).encode()
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w") as archive:
        directory = tarfile.TarInfo(TOKEN_DIR)
        directory.type = tarfile.DIRTYPE
        directory.mode = 0o755
        archive.addfile(directory)
        info = tarfile.TarInfo(f"{TOKEN_DIR}/token.json")
        info.size = len(content)
        info.mode = 0o644  # read by the agent's user inside the container
        archive.addfile(info, io.BytesIO(content))
    return buffer.getvalue()


# -- teardown ----------------------------------------------------------------------------------


class Teardown:
    """Undo steps, run last-in first-out, every one of them, whatever happened before."""

    def __init__(self, out: Any) -> None:
        self.out = out
        self.steps: list[tuple[str, Callable[[], None], str | Callable[[], str]]] = []
        self.report: list[dict[str, Any]] = []
        self.left: list[str] = []  # what could not be removed, as instructions

    def add(
        self, what: str, undo: Callable[[], None], left_behind: str | Callable[[], str]
    ) -> None:
        """Register an undo step before the call it undoes: a call that is cut short can still
        have done its work on the other side."""
        self.steps.append((what, undo, left_behind))

    def run(self) -> list[str]:
        """Run every step. Signals are held between steps, so a second Ctrl-C cuts the
        current step short and never skips the rest. Returns ``self.left``."""
        before = _HOLD[0]
        _HOLD[0] = True
        try:
            while self.steps:
                what, undo, left_behind = self.steps.pop()
                problem = None
                try:
                    try:
                        _HOLD[0] = False
                        undo()
                    finally:
                        _HOLD[0] = True
                except KeyboardInterrupt:
                    problem = "interrupted; continuing with the rest"
                except Exception as error:  # noqa: BLE001 - every step must run
                    problem = f"failed ({error})"
                self.report.append({"step": what, "ok": problem is None})
                if problem is None:
                    self._say(self.out.print, f"teardown: {what}: done")
                    continue
                self.left.append(
                    left_behind() if callable(left_behind) else left_behind
                )
                self._say(self.out.error, f"teardown: {what}: {problem}")
            for item in self.left:
                self._say(self.out.error, f"LEFT BEHIND: {item}")
        finally:
            _HOLD[0] = before
        return self.left

    @staticmethod
    def _say(write: Callable[[str], None], text: str) -> None:
        say(write, text)


def say(write: Callable[[str], None], text: str) -> None:
    """Best-effort message: an interrupt, a closed terminal (SIGHUP) or a closed pipe must not
    end the teardown."""
    try:
        write(text)
    except (KeyboardInterrupt, Exception):  # noqa: BLE001 - every step must run
        pass


def delete_with_retry(delete: Callable[[], None]) -> None:
    """Deleting right after the agent can answer 409 for a moment: retry it a few times."""
    for attempt in range(DELETE_ATTEMPTS):
        try:
            delete()
            return
        except ApiError as error:
            if error.status == 404:
                return  # already gone
            if error.status != 409 or attempt == DELETE_ATTEMPTS - 1:
                raise
            mc.sleep(DELETE_RETRY_SECONDS)


def ignore_404(delete: Callable[[], None]) -> None:
    try:
        delete()
    except ApiError as error:
        if error.status != 404:
            raise


# -- modes -------------------------------------------------------------------------------------


def precheck_deployments(client: Client, out: Any) -> None:
    try:
        deployments = client.list_deployments()
    except ApiError as error:
        if error.status in (401, 403):
            raise UsageError(
                f"Monte Carlo refused the API key ({error}): the key needs permission to"
                " manage deployments and collection agents"
            ) from None
        raise UsageError(f"pre-check failed: {error}") from None
    collectors = [d for d in deployments if d.get("type") in COLLECTOR_DEPLOYMENT_TYPES]
    out.print(
        f"pre-check: the API lists {len(collectors)} collector deployment(s); the test needs"
        f" one more (the default limit is {DEFAULT_DEPLOYMENT_LIMIT})"
    )
    if len(collectors) >= DEFAULT_DEPLOYMENT_LIMIT:
        out.print(
            f"warning: at or above the default limit of {DEFAULT_DEPLOYMENT_LIMIT}: creating"
            " the test deployment fails unless Monte Carlo Support raised your limit"
        )


def explain_setup_error(error: ApiError, creating_deployment: bool = False) -> str:
    if error.code == "deployment_limit_reached" or (
        creating_deployment and error.status == 409 and error.code is None
    ):
        return (
            f"{error}: the account is at its deployment limit (4 by default). Delete an unused"
            " deployment, or ask Monte Carlo Support to raise the limit"
        )
    if error.status == 403 and error.code == "not_entitled":
        return (
            f"{error}: your plan does not include this. A deployment of your own needs Advanced"
            " Networking or Advanced Security, and a Generic agent needs Enterprise"
        )
    if error.status == 403:
        return f"{error}: the API key's user may not manage deployments or collection agents"
    if error.status == 401:
        return f"{error}: Monte Carlo did not accept the API key"
    return str(error)


def print_plan(out: Any, lines: list[str]) -> None:
    out.print("plan (dry run: nothing is created, validated or deleted):")
    for line in lines:
        out.print(f"  {line}")


def test_agent(
    args: argparse.Namespace,
    client: Client | None,
    out: Any,
    checks: list[CredentialsCheck],
    context: dict[str, Any],
    outcomes: list[Outcome],
) -> None:
    """Test before the switch: create, register, validate, and always tear down. Fills
    ``context`` and ``outcomes`` as it goes, so the report has them whatever happens."""
    suffix = uuid.uuid4().hex[:8]
    name = f"{TEST_NAME_PREFIX}{suffix}"
    context.update({"mode": "test-agent", "test_name": name})
    plan = [
        f"1. create deployment {name} (COLLECTION_AGENT on GENERIC); it counts against the"
        " deployment limit until it is deleted",
        "2. create an agent token for it (kept in memory; copied into the container from"
        " stdin, never printed or written)",
        f"3. start {args.image} locally as the test agent (container {name})",
        f"4. register the agent: retried every {REGISTER_RETRY_SECONDS}s while Monte Carlo"
        f" answers 503 (agent not connected yet), for up to {args.register_timeout}s",
        "5. read the agent record and compare it with --expect-*",
        f"6. validate {len(checks)} set(s) of credentials on the test deployment:",
        *[
            f"     {c.name}: POST /api/v2/credentials/{c.credentials_type}/validate"
            for c in checks
        ],
        "then always, also after a failure or Ctrl-C: delete any connection on the test"
        " deployment, delete the agent, remove the container, delete the token, delete the"
        " deployment",
    ]
    code, platform, message = run_docker(
        ["image", "inspect", "--format", "{{.Os}}/{{.Architecture}}", args.image],
        timeout=60,
    )
    if code != 0:
        raise UsageError(f"image {args.image} not found locally ({message})")
    if platform.strip() != PLATFORM:
        # docker create --platform would fetch the linux/amd64 image of the same name.
        raise UsageError(
            f"image {args.image} is {stage1.one_line(platform.strip(), 40)}, not {PLATFORM}:"
            f" build it with docker build --platform {PLATFORM}"
        )
    if client is not None:
        precheck_deployments(client, out)
    if args.dry_run:
        print_plan(out, plan)
        return

    assert client is not None
    teardown = Teardown(out)
    # In place: the report has the teardown even when an exception ends this function.
    context["teardown"] = teardown.report
    context["left_behind"] = teardown.left
    created: dict[str, str] = {}
    try:
        # Registered before the call: a create whose answer is lost, broken or interrupted
        # can still have created the deployment. Teardown then finds it by its unique name.
        teardown.add(
            "delete the test deployment",
            lambda: _delete_test_deployment(client, out, name, created),
            lambda: f"deployment {created.get('deployment', name)}: delete it with"
            " `montecarlo` or DELETE /api/v2/deployments/<id> (GET /api/v2/deployments"
            " lists it by name), or its slot stays taken. If an agent is still on it, delete"
            " that agent first (GET /api/v2/collection-agents lists it by deployment)",
        )
        created["deployment_sent"] = name
        try:
            deployment = create_once(
                lambda: client.create_deployment(name),
                lambda: created.setdefault("deployment_retried", name),
            )
        except ApiError as error:
            # After a retry, the first attempt may have run after all (a proxy's 503): look.
            if error.never_ran() and "deployment_retried" not in created:
                created["deployment_refused"] = name
            raise SetupError(
                explain_setup_error(error, creating_deployment=True)
            ) from None
        deployment_id = str((deployment or {}).get("id") or "")
        if not UUID_RE.match(deployment_id):
            raise SetupError("create deployment: the answer has no deployment id")
        created["deployment"] = deployment_id
        context["deployment_id"] = deployment_id
        know(out, deployment_id)
        out.print(f"created deployment {deployment_id}")

        # Registered before the call, as above; found by its deployment if need be.
        teardown.add(
            "delete agent token",
            lambda: _delete_test_tokens(client, deployment_id, created),
            lambda: f"agent token {created.get('token', '(id unknown)')} of deployment"
            f" {deployment_id}",
        )
        created["token_sent"] = deployment_id
        try:
            token = (
                create_once(
                    lambda: client.create_token(deployment_id),
                    lambda: created.setdefault("token_retried", deployment_id),
                )
                or {}
            )
        except ApiError as error:
            if error.never_ran() and "token_retried" not in created:
                created["token_refused"] = deployment_id
            raise SetupError(explain_setup_error(error)) from None
        credential_id = str(token.get("id") or "")
        if credential_id:
            created["token"] = credential_id
        mcd_id, mcd_token = token.get("mcd_id"), token.get("mcd_token")
        if isinstance(mcd_token, str):
            out.redact.add(mcd_token)
        if (
            not credential_id
            or not isinstance(mcd_id, str)
            or not isinstance(mcd_token, str)
        ):
            raise SetupError("create agent token: the answer has no token")

        create = [
            "create",
            "--name",
            name,
            "--platform",
            PLATFORM,
            "--log-driver",
            "none",
        ]
        create += ["-e", f"MCD_TOKEN_FILE_PATH={TOKEN_FILE_IN_CONTAINER}"]
        if args.backend_service_url:
            create += ["-e", f"BACKEND_SERVICE_URL={args.backend_service_url}"]
        # The image binds to :$PORT, which its Helm chart sets; unset or empty, it exits.
        # docker leaves a name passed bare unset when this process has no value for it.
        env_names = list(args.docker_env)
        if "PORT" not in env_names or not os.environ.get("PORT"):
            env_names = [n for n in env_names if n != "PORT"]
            create += ["-e", f"PORT={AGENT_PORT}"]
        for env_name in env_names:
            create += [
                "-e",
                env_name,
            ]  # the value comes from this process's environment
        if args.network:
            create += ["--network", args.network]
        # Registered before the call: an interrupted create can leave the container.
        teardown.add(
            f"remove container {name}",
            lambda: _remove_container(name),
            f"container {name}: docker rm -f {name}",
        )
        code, _, message = run_docker([*create, args.image])
        if code != 0:
            raise SetupError(f"docker create failed ({message})")
        code, _, message = run_docker(
            ["cp", "-", f"{name}:/tmp"], stdin=token_tar(mcd_id, mcd_token)
        )
        del mcd_token, token
        if code != 0:
            raise SetupError(f"docker cp of the agent token failed ({message})")
        code, _, message = run_docker(["start", name])
        if code != 0:
            raise SetupError(f"docker start failed ({message})")
        out.print(f"started the test agent container {name}")

        # Registered before the call: a registration that succeeded on Monte Carlo's side
        # but whose answer never arrived (Ctrl-C, network) still leaves an enabled agent,
        # which keeps the deployment from being deleted.
        teardown.add(
            "delete the test deployment's agent",
            lambda: _delete_test_agent(client, out, deployment_id),
            f"the agent on deployment {deployment_id}: delete it with DELETE"
            " /api/v2/collection-agents/<id>",
        )
        teardown.add(
            "delete connections on the test deployment",
            lambda: _delete_connections(client, out, deployment_id),
            f"connections on deployment {deployment_id}",
        )
        agent_id = register(client, out, deployment_id, name, args.register_timeout)
        context["agent_id"] = agent_id
        context["agent"] = check_agent(
            client, out, agent_id, args.expect, args.live_check
        )

        for check in checks:
            out.print(f"validating {check.name} ({check.credentials_type}) ...")
            outcomes.append(
                run_one(
                    client.api,
                    check.name,
                    check.credentials_type,
                    f"credentials/{check.credentials_type}/validate",
                    {**check.body, "deployment_id": deployment_id},
                    args.timeout,
                    check.expect_refused,
                )
            )
    except SetupError as error:
        out.error(f"error: {error}")
        context["error"] = str(error)
    finally:
        _HOLD[0] = True  # set before the call: see Teardown.run
        teardown.run()
        # Still held: run() releases the hold once the report is written.


def create_once(create: Callable[[], Any], on_retry: Callable[[], Any]) -> Any:
    """Send a create, again only when Monte Carlo rejected it without running it (429, 503):
    a retry after any other failure could create a second one. ``on_retry`` is called on
    every 503, so teardown still looks for what it may have created: a proxy's 503 can
    follow a create, and names are not unique, so a retry can then create a second one.
    """
    for attempt in range(CREATE_ATTEMPTS):
        try:
            return create()
        except ApiError as error:
            # A 429 never ran; a proxy's 503 may follow a create.
            if error.status == 503:
                on_retry()
            if error.status not in (429, 503) or attempt == CREATE_ATTEMPTS - 1:
                raise
            wait = error.retry_after
            mc.sleep(wait if wait is not None else CREATE_RETRY_SECONDS)
    raise AssertionError("unreachable")


def find_late(what: str, lookup: Callable[[], list[str]]) -> list[str]:
    """Look for what a create without a usable answer made: it can show up a moment after
    the answer was lost. Nothing found after a few looks is reported, never taken as done.
    """
    for attempt in range(LOOKUP_ATTEMPTS):
        found = lookup()
        if found:
            return found
        if attempt < LOOKUP_ATTEMPTS - 1:
            mc.sleep(LOOKUP_WAIT_SECONDS)
    raise SetupError(
        f"could not confirm that no {what} was created: its create got no usable answer,"
        f" and none showed up within {LOOKUP_WAIT_SECONDS * (LOOKUP_ATTEMPTS - 1)}s"
    )


def _delete_test_deployment(
    client: Client, out: Any, name: str, created: dict[str, str]
) -> None:
    if "deployment" in created:
        ids = [created["deployment"]]
        if "deployment_retried" in created:
            # A 503 attempt may have created one too, under the same name (names are not
            # unique): delete every deployment with this run's name.
            ids += [
                str(d.get("id"))
                for d in client.list_deployments()
                if d.get("name") == name
                and UUID_RE.match(str(d.get("id") or ""))
                and str(d.get("id")) not in ids
            ]
    elif "deployment_sent" not in created or "deployment_refused" in created:
        return  # never sent, or Monte Carlo did not run it
    else:  # the create's answer never arrived or was unusable: look for it by its name
        ids = find_late(
            f"deployment named {name}",
            lambda: [
                str(d.get("id"))
                for d in client.list_deployments()
                if d.get("name") == name and UUID_RE.match(str(d.get("id") or ""))
            ],
        )
    for deployment_id in ids:
        delete_with_retry(lambda: client.delete_deployment(deployment_id))
        know(out, deployment_id)
        say(out.print, f"teardown: deleted deployment {deployment_id}")


def _delete_test_tokens(
    client: Client, deployment_id: str, created: dict[str, str]
) -> None:
    if "token" in created:
        ids = [created["token"]]
        if "token_retried" in created:  # as for the deployment: every token of this one
            ids += [
                str(t.get("id"))
                for t in client.list_tokens(deployment_id)
                if t.get("id")
                and str(t.get("deployment_id") or "") == deployment_id
                and str(t.get("id")) not in ids
            ]
    elif "token_sent" not in created or "token_refused" in created:
        return
    else:
        ids = find_late(
            f"agent token for deployment {deployment_id}",
            lambda: [
                str(t.get("id"))
                for t in client.list_tokens(deployment_id)
                # Checked here too: never another deployment's token.
                if t.get("id") and str(t.get("deployment_id") or "") == deployment_id
            ],
        )
    for credential_id in ids:
        ignore_404(lambda: client.delete_token(credential_id))


def _remove_container(name: str) -> None:
    code, _, message = run_docker(["rm", "-f", name], timeout=120)
    if code != 0 and "No such container" not in message:
        raise SetupError(f"docker rm failed ({message})")


def _container_running(name: str) -> bool:
    code, stdout, _ = run_docker(
        ["inspect", "--format", "{{.State.Running}}", name], timeout=60
    )
    return code == 0 and stdout.strip() == "true"


def register(
    client: Client, out: Any, deployment_id: str, name: str, timeout: int
) -> str:
    deadline = mc.now() + timeout
    while True:
        try:
            agent = client.register_generic(deployment_id, name) or {}
        except ApiError as error:
            if error.status not in (503, 429) and error.status is not None:
                raise SetupError(explain_setup_error(error)) from None
            if mc.now() + REGISTER_RETRY_SECONDS > deadline:
                raise SetupError(
                    f"the test agent did not connect to Monte Carlo within {timeout}s: check"
                    " that it reaches Monte Carlo (--backend-service-url, --network, proxy)"
                ) from None
            if not _container_running(name):
                raise SetupError(
                    "the test agent container stopped before it connected: run the image by"
                    " hand to see its logs"
                ) from None
            out.print(f"agent not connected yet; retrying in {REGISTER_RETRY_SECONDS}s")
            mc.sleep(REGISTER_RETRY_SECONDS)
            continue
        agent_id = str(agent.get("id") or "")
        if not UUID_RE.match(agent_id):
            raise SetupError("register agent: the answer has no agent id")
        know(out, agent_id)
        out.print(f"registered agent {agent_id}")
        return agent_id


def _delete_test_agent(client: Client, out: Any, deployment_id: str) -> None:
    # Looked up by deployment, so it also finds an agent whose registration answer was lost.
    for agent in client.list_agents():
        if str(agent.get("deployment_id") or "") == deployment_id:
            agent_id = str(agent.get("id") or "")
            if UUID_RE.match(agent_id):
                ignore_404(lambda: client.delete_agent(agent_id))
                know(out, agent_id)
                say(out.print, f"teardown: deleted agent {agent_id}")


def _delete_connections(client: Client, out: Any, deployment_id: str) -> None:
    # Only connections on the deployment this run created. The test makes none; this is for a
    # connection someone added to it while the run was going.
    for connection in client.list_connections():
        if str(connection.get("deployment_id") or "") == deployment_id:
            connection_id = str(connection.get("id") or "")
            if UUID_RE.match(connection_id):
                ignore_404(lambda: client.delete_connection(connection_id))
                know(out, connection_id)
                say(out.print, f"teardown: deleted connection {connection_id}")


def validate_credentials(
    args: argparse.Namespace,
    client: Client | None,
    out: Any,
    checks: list[CredentialsCheck],
    context: dict[str, Any],
    outcomes: list[Outcome],
) -> None:
    context.update(
        {"mode": "validate-credentials", "deployment_id": args.deployment_id}
    )
    know(out, args.deployment_id, args.agent_id)
    if args.dry_run:
        print_plan(
            out,
            [f"validate on deployment {args.deployment_id}:"]
            + [
                f"  {c.name}: POST /api/v2/credentials/{c.credentials_type}/validate"
                for c in checks
            ],
        )
        return
    assert client is not None
    if args.agent_id:
        context["agent"] = check_agent(
            client, out, args.agent_id, args.expect, args.live_check
        )
    for check in checks:
        out.print(f"validating {check.name} ({check.credentials_type}) ...")
        outcomes.append(
            run_one(
                client.api,
                check.name,
                check.credentials_type,
                f"credentials/{check.credentials_type}/validate",
                {**check.body, "deployment_id": args.deployment_id},
                args.timeout,
                check.expect_refused,
            )
        )


def validate_connections(
    args: argparse.Namespace,
    client: Client | None,
    out: Any,
    context: dict[str, Any],
    outcomes: list[Outcome],
) -> None:
    """Switch, then validate: the existing connections of an agent already on the new image."""
    context.update({"mode": "validate-connections", "agent_id": args.agent_id})
    know(out, args.agent_id, *args.connection_id)
    if client is None:
        print_plan(
            out,
            [
                f"read agent {args.agent_id} and compare it with --expect-*",
                "validate "
                + (
                    ", ".join(args.connection_id)
                    if args.connection_id
                    else "every connection on the agent's deployment"
                )
                + ": POST /api/v2/connections/<id>/validate",
            ],
        )
        return
    live = args.live_check
    if args.dry_run and live:
        # The live check makes Monte Carlo send a query to the running agent.
        out.print("dry run: no live check of the agent (--no-live-check is implied)")
        live = False
    context["agent"] = check_agent(client, out, args.agent_id, args.expect, live)
    deployment_id = (context["agent"].get("record") or {}).get("deployment_id")
    know(out, deployment_id)
    try:
        connections = client.list_connections()
    except ApiError as error:
        raise UsageError(f"cannot list connections: {error}") from None
    if args.connection_id:
        by_id = {str(c.get("id")): c for c in connections}
        missing = [c for c in args.connection_id if c not in by_id]
        if missing:
            raise UsageError(
                f"no connection with id {', '.join(missing)} in this account"
            )
        selected = [by_id[c] for c in args.connection_id]
        if not deployment_id:
            raise UsageError(
                f"cannot tell which deployment agent {args.agent_id} runs on (its record could"
                " not be read), so nothing confirms the connections run on it"
            )
        elsewhere = [
            c
            for c in args.connection_id
            if str(by_id[c].get("deployment_id")) != deployment_id
        ]
        if elsewhere:
            raise UsageError(
                f"connection {', '.join(elsewhere)} does not run on agent {args.agent_id}'s"
                " deployment, so its validation would not test this agent"
            )
    else:
        if not deployment_id:
            raise UsageError("cannot tell the agent's deployment; pass --connection-id")
        selected = [
            c for c in connections if str(c.get("deployment_id")) == deployment_id
        ]
        if not selected:
            raise UsageError(
                f"no connection runs on the agent's deployment {deployment_id}"
            )
    know(out, *(c.get("id") for c in selected))
    if args.dry_run:
        print_plan(
            out,
            [
                f"validate {stage1.one_line(c.get('name') or c.get('id'), 100)}"
                f" ({stage1.one_line(c.get('connection_type'), 64)}):"
                f" POST /api/v2/connections/{c.get('id')}/validate"
                for c in selected
            ],
        )
        return
    for connection in selected:
        connection_id = str(connection.get("id"))
        label = stage1.one_line(connection.get("name") or connection_id, 100)
        kind = stage1.one_line(connection.get("connection_type") or "?", 64)
        out.print(f"validating {label} ({kind}) ...")
        outcomes.append(
            run_one(
                client.api,
                label,
                kind,
                f"connections/{connection_id}/validate",
                None,
                args.timeout,
                conflict_is_skip=True,
            )
        )
    if any(o.outcome == FAIL for o in outcomes):
        context["rollback"] = True


# -- report ------------------------------------------------------------------------------------


def print_validations(validations: list[dict[str, Any]], out: Any) -> None:
    """One line per validation: outcome, name, description, and the number of errors and
    warnings (their messages only with --show-messages)."""
    validations = shown_validations(out, validations)
    width = max((len(v["name"]) for v in validations), default=0)
    for v in validations:
        counts = "".join(
            f"  {key}={v[key]}" for key in ("errors", "warnings") if v[key]
        )
        line = f"    {v['outcome']:<4}  {v['name']:<{width}}  {v['description']}"
        out.print(line.rstrip() + counts)


def summarize(outcomes: list[Outcome], out: Any) -> dict[str, int]:
    for result in outcomes:
        out.print(f"{result.name} ({result.kind}): {result.outcome}")
        print_validations(result.validations, out)
        for note in result.notes:
            out.print(f"  - {note}")
        for failed in result.shown_failures(out):
            out.print(f"  - {failed['name']}: {failed['outcome']}")
        for message in result.messages:
            text = redact_text(out.redact, message, getattr(out, "known", ()))
            out.agent_text(result.name, stage1.one_line(text, mc.MESSAGE_LIMIT))
    counts = {o: sum(r.outcome == o for r in outcomes) for o in OUTCOMES}
    out.print("summary: " + " ".join(f"{k}={v}" for k, v in counts.items()))
    return counts


ROLLBACK = (
    "rollback: a connection failed on the new image. Put the agent back on the image it ran"
    " before (redeploy the previous image with your CloudFormation, Terraform or Helm), then"
    " validate again; rebuild the slim image with the integrations the failed connections use"
)


def write_json(path: str, data: dict[str, Any], out: Any) -> bool:
    # Redacted too, as a second line of defence: it holds no message, but an error text could.
    text = json.dumps(
        redact_value(out.redact, data, getattr(out, "known", ())), indent=2
    )
    try:
        Path(path).write_text(text + "\n", encoding="utf-8")
    except OSError as exc:
        out.error(f"error: cannot write {path}: {exc.strerror}")
        return False
    return True


# -- CLI ---------------------------------------------------------------------------------------


def uuid_arg(value: str) -> str:
    if not UUID_RE.match(value):
        raise argparse.ArgumentTypeError("must be a UUID")
    return value.lower()


def positive_int(value: str) -> int:
    number = int(value)
    if number <= 0:
        raise argparse.ArgumentTypeError(f"must be > 0: {value}")
    return number


def env_name(value: str) -> str:
    if not stage1.ENV_NAME_RE.match(value):
        raise argparse.ArgumentTypeError(
            "an environment variable's name (its value is not shown)"
        )
    if value in API_KEY_ENV:
        raise argparse.ArgumentTypeError(
            "the API key stays with the harness; the test agent never needs it"
        )
    return value


def parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="validate_with_monte_carlo.py",
        description="Run Monte Carlo's connection validations against an agent image (stage 2).",
        epilog="API key: MCD_API_ID and MCD_API_TOKEN (or MCD_DEFAULT_API_ID and"
        " MCD_DEFAULT_API_TOKEN), or --api-key-stdin. See docs/image-harness.md.",
    )
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument(
        "--api-url",
        default=None,
        help=f"Monte Carlo's API (default: MCD_API_BASE, else {DEFAULT_API_URL})",
    )
    common.add_argument(
        "--api-key-stdin",
        action="store_true",
        help="read the API key from stdin: its id on the first line, its secret on the second",
    )
    common.add_argument(
        "--dry-run", action="store_true", help="print the plan; change nothing"
    )
    common.add_argument(
        "--json", dest="json_path", help="write the result as JSON (no secrets)"
    )
    common.add_argument(
        "--timeout", type=positive_int, default=900, help="seconds per validation run"
    )
    common.add_argument(
        "--expect-version", default=None, help="the version you deployed"
    )
    common.add_argument(
        "--expect-build", default=None, help="the build number you deployed"
    )
    common.add_argument(
        "--expect-integrations",
        type=parse_integrations,
        default=None,
        help="the MCD_INTEGRATIONS you built with (comma-separated, or all)",
    )
    common.add_argument(
        "--no-live-check",
        dest="live_check",
        action="store_false",
        help="don't ask the running agent for its version through Monte Carlo",
    )
    common.add_argument(
        "--show-messages",
        action="store_true",
        help="print the validations' own messages to stderr (redacted best-effort; they can"
        " name hosts, users or databases)",
    )
    common.add_argument("--verbose", action="store_true")
    sub = parser.add_subparsers(dest="command", required=True)

    p = sub.add_parser(
        "test-agent",
        parents=[common],
        help="test before the switch: a temporary Generic test agent, then teardown",
    )
    p.add_argument("--image", required=True, help="the Generic agent image to test")
    p.add_argument("--validations", required=True, help="the validations file (JSON)")
    p.add_argument(
        "--yes", action="store_true", help="create and delete the test resources"
    )
    p.add_argument(
        "--backend-service-url",
        default=None,
        help="Monte Carlo endpoint the Generic agent connects to (its BACKEND_SERVICE_URL)",
    )
    p.add_argument("--network", default=None, help="docker network for the test agent")
    p.add_argument(
        "--docker-env",
        type=env_name,
        action="append",
        default=[],
        metavar="NAME",
        help="pass this environment variable to the test agent (by name; repeatable)",
    )
    p.add_argument(
        "--register-timeout",
        type=positive_int,
        default=600,
        help="seconds to wait for the test agent to connect",
    )

    p = sub.add_parser(
        "validate-credentials",
        parents=[common],
        help="test before the switch on a test agent you registered yourself",
    )
    p.add_argument("--deployment-id", type=uuid_arg, required=True)
    p.add_argument("--agent-id", type=uuid_arg, default=None, help="to read its record")
    p.add_argument("--validations", required=True, help="the validations file (JSON)")

    p = sub.add_parser(
        "validate-connections",
        parents=[common],
        help="switch, then validate: an agent's existing connections",
    )
    p.add_argument("--agent-id", type=uuid_arg, required=True)
    p.add_argument(
        "--connection-id",
        type=uuid_arg,
        action="append",
        default=[],
        help="validate only this connection (repeatable); default every connection on the"
        " agent's deployment",
    )
    args = parser.parse_args(argv)
    args.expect = Expectation(
        args.expect_version, args.expect_build, args.expect_integrations
    )
    return args


def run(
    args: argparse.Namespace, out: Any, environ: dict[str, str], stdin: TextIO | None
) -> int:
    if args.command == "test-agent" and not (args.dry_run or args.yes):
        raise UsageError(
            "test-agent creates a deployment, an agent token and an agent in your Monte Carlo"
            " account, and deletes them at the end. Pass --yes to go ahead, or --dry-run to see"
            " the plan"
        )
    checks: list[CredentialsCheck] = []
    if args.command in ("test-agent", "validate-credentials"):
        checks = load_validations(args.validations, out.redact, environ)
    base = api_url(args.api_url or environ.get("MCD_API_BASE") or DEFAULT_API_URL)
    try:
        key_id, key_secret = read_api_key(environ, stdin, args.api_key_stdin)
    except UsageError:
        if not args.dry_run:
            raise
        out.print(
            "note: no API key, so the dry run skips Monte Carlo's read-only checks"
        )
        client = None
    else:
        out.redact.add(key_secret)
        out.redact.add(key_id)
        client = Client(mc.Api(base, key_id, key_secret))
    context: dict[str, Any] = {}
    outcomes: list[Outcome] = []
    try:
        try:
            if args.command == "test-agent":
                test_agent(args, client, out, checks, context, outcomes)
            elif args.command == "validate-credentials":
                validate_credentials(args, client, out, checks, context, outcomes)
            else:
                validate_connections(args, client, out, context, outcomes)
        except UsageError:
            raise  # before anything was created or validated
        except (KeyboardInterrupt, Exception) as error:
            # Still write what is known: the teardown's steps and anything left behind.
            if args.json_path and context:
                interrupted = isinstance(error, KeyboardInterrupt)
                if interrupted:
                    context["error"] = "interrupted"
                elif isinstance(error, SetupError):
                    context["error"] = str(error)
                else:
                    context["error"] = f"the harness failed: {type(error).__name__}"
                report = _report(
                    out,
                    context,
                    outcomes,
                    "interrupted" if interrupted else "fail",
                    dry_run=args.dry_run,
                )
                _HOLD[0] = True
                write_json(args.json_path, report, out)
            raise
        # Held from here (test-agent: since its teardown) until the report is written.
        _HOLD[0] = True
        if args.dry_run:
            report = {
                "schema_version": SCHEMA_VERSION,
                "kind": "monte_carlo_validation",
                "dry_run": True,
                **context,
                "result": "dry-run",
                "results": [],
            }
            if args.json_path and not write_json(args.json_path, report, out):
                return EXIT_FAIL
            return EXIT_OK
        counts = summarize(outcomes, out)
        left = context.get("left_behind") or []
        validated = any(o.outcome in (PASS, WARN, EXPECTED) for o in outcomes)
        # A check that never ran (BACKEND) is not a pass: its integration is unvalidated.
        # A validations file's entries were listed on purpose, so one Monte Carlo skipped was
        # not validated either. (validate-connections: SKIP is a connection with no checks.)
        listed = args.command in ("test-agent", "validate-credentials")
        skipped = counts[SKIP] if listed else 0
        failed = (
            counts[FAIL] > 0
            or counts[BACKEND] > 0
            or skipped > 0
            or bool(left)
            or not validated
        )
        if not validated:
            out.error("nothing was validated")
        elif counts[BACKEND]:
            out.error(
                f"{counts[BACKEND]} check(s) did not run (BACKEND): their result is unknown, so"
                " this run is not a pass. Run it again"
            )
        if validated and skipped:
            out.error(
                f"{skipped} listed check(s) were skipped by Monte Carlo (SKIP): not"
                " validated, so this run is not a pass"
            )
        if context.get("rollback"):
            out.print(ROLLBACK)
        report = _report(out, context, outcomes, "fail" if failed else "pass", counts)
        if args.json_path and not write_json(args.json_path, report, out):
            return EXIT_FAIL
        return EXIT_FAIL if failed else EXIT_OK
    finally:
        _HOLD[0] = False


def _report(
    out: Any,
    context: dict[str, Any],
    outcomes: list[Outcome],
    result: str,
    counts: dict[str, int] | None = None,
    dry_run: bool = False,
) -> dict[str, Any]:
    if counts is None:
        counts = {o: sum(r.outcome == o for r in outcomes) for o in OUTCOMES}
    return {
        "schema_version": SCHEMA_VERSION,
        "kind": "monte_carlo_validation",
        "dry_run": dry_run,
        **context,
        "result": result,
        "counts": counts,
        "results": [o.as_dict(out) for o in outcomes],
    }


def main(
    argv: list[str] | None = None,
    stdout: TextIO | None = None,
    stderr: TextIO | None = None,
    environ: dict[str, str] | None = None,
    stdin: TextIO | None = None,
) -> int:
    if sys.version_info < (3, 11):
        sys.stderr.write(
            "error: validate_with_monte_carlo.py needs Python 3.11 or newer\n"
        )
        return EXIT_USAGE
    args = parse_args(sys.argv[1:] if argv is None else argv)
    out = Output(
        stage1.Redactor(),
        stdout or sys.stdout,
        stderr or sys.stderr,
        args.verbose,
        args.show_messages,
    )
    for name in ("SIGINT", "SIGTERM", "SIGHUP"):  # no SIGHUP on Windows
        if hasattr(signal, name):
            signal.signal(getattr(signal, name), _terminate)
    try:
        return run(
            args,
            out,
            dict(os.environ) if environ is None else environ,
            sys.stdin if stdin is None else stdin,
        )
    except UsageError as exc:
        out.error(f"error: {exc}")
        return EXIT_USAGE
    except SetupError as exc:
        out.error(f"error: {exc}")
        return EXIT_FAIL
    except KeyboardInterrupt:
        out.error("interrupted")
        return EXIT_INTERRUPTED
    except Exception as exc:  # report it, redacted, rather than a raw traceback
        out.error(f"error: the harness failed: {type(exc).__name__}")
        out.agent_text("harness", str(exc))
        out.debug(traceback.format_exc())
        return EXIT_FAIL


if __name__ == "__main__":
    sys.exit(main())
