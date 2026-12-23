import http.client
import logging
import math
import re
import threading
import time
import urllib.parse
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from hashlib import sha256
from typing import Any, NoReturn

import jwt
import requests
import urllib3.exceptions
from cryptography.exceptions import UnsupportedAlgorithm
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.hazmat.primitives.serialization import (
    Encoding,
    PublicFormat,
    load_pem_private_key,
)
from retry import retry
from retry.api import retry_call
from salesforcecdpconnector.connection import SalesforceCDPConnection
from salesforcecdpconnector.cursor import SalesforceCDPCursor
from salesforcecdpconnector.exceptions import Error as SalesforceCDPError
from salesforcecdpconnector.genie_table import GenieTable, Field

from apollo.integrations.db.base_db_proxy_client import BaseDbProxyClient
from apollo.integrations.http.relative_path import validate_relative_rest_path

logger = logging.getLogger(__name__)

# Transient network errors that occur when a pooled HTTP connection to Salesforce's
# edge has been silently closed by the LB after idle, then the agent reuses it on
# the next request. Salesforce drops the TCP socket without sending an HTTP
# response, urllib3 raises ProtocolError(RemoteDisconnected(...)), and the call
# fails. Retrying on a fresh connection from the pool typically succeeds.
# See: hourly metric monitor failures with `AgentClientError. ('Connection
# aborted.', RemoteDisconnected('Remote end closed connection without response'))`.
_TRANSIENT_NETWORK_ERRORS: tuple[type[Exception], ...] = (
    urllib3.exceptions.ProtocolError,
    http.client.RemoteDisconnected,
    ConnectionResetError,
    ConnectionAbortedError,
    requests.exceptions.ConnectionError,
    requests.exceptions.ChunkedEncodingError,
)

# Retry config shared by `@retry` decorations and `retry_call(...)` invocations.
# tries includes the initial call; backoff multiplies delay each attempt up to
# max_delay. Logger is passed so retry-library warnings flow through this
# module's logger rather than retry.logging_logger.
_RETRY_KWARGS: dict[str, Any] = {
    "exceptions": _TRANSIENT_NETWORK_ERRORS,
    "tries": 3,
    "delay": 0.5,
    "max_delay": 4,
    "backoff": 2,
    "logger": logger,
}

# Salesforce core REST API version used by the SOQL dataspace discovery call
# (see ``SalesforceDataCloudProxyClient.list_dataspaces``). Validated against
# customer orgs returning DataSpaceApiName from the Dataspace SObject (YET-1256).
_SOQL_API_VERSION = "v62.0"
_LIST_DATASPACES_SOQL = "SELECT DataSpaceApiName FROM Dataspace"
# Bounds the SOQL dataspace discovery GET and the core-token mint POST. The mint
# bound is the ``30`` term in the data-collector's documented cross-repo deadman
# budget (``30 + timeout``, see ``ssot_get``) — changing it is not a local
# decision, it reflows through that budget in a separate repo. It is also the
# connect half of the ``/ssot`` GET's ``(connect, read)`` timeout tuple.
_DISCOVERY_REQUEST_TIMEOUT_SECONDS = 30

# Default read timeout for the ``/ssot`` GET when the caller sends nothing
# (YET-2440). Deliberately equal to the mint bound above today, but a SEPARATE
# knob: a pre-gate data-collector's page walk must stay bit-for-bit unchanged if
# the discovery bound is ever re-tuned, so the two must not be able to drift
# together by accident.
_SSOT_REQUEST_TIMEOUT_DEFAULT_SECONDS = 30

# Agent-owned ceiling on a data-collector-supplied ``ssot_get`` read timeout
# (YET-2440). Even where the DC clamps its own schedule-limit knob before
# sending, that bound lives in the CALLER; this one is the agent's: it bounds how
# long a single agent worker can be held on one Salesforce GET, whatever any DC
# build asks for. Slow Data Cloud orgs legitimately need well over the 30s
# default for a ``/ssot`` page (observed p99 63-72s across two orgs), so the
# default stays 30 and callers opt in above it.
_SSOT_REQUEST_TIMEOUT_MAX_SECONDS = 300

# Floor on the retry GET's read bound (YET-2522). The retry deducts the first
# GET's elapsed time from ``timeout`` so the two reads together stay within one
# ``timeout`` budget (see ``ssot_get``); this keeps that subtraction from handing
# ``requests`` a zero/negative deadline when the first GET nearly exhausted it.
_SSOT_RETRY_MIN_READ_SECONDS = 1

# JWT Bearer core-token grant (YET-3269), chosen per credential when it carries
# ``private_key`` + ``username``. The assertion is signed fresh for each mint and
# used once, so a short ``exp`` only narrows the replay window; the minted token
# has its own session timeout. The library's own JWT flow (query/metadata
# traffic) signs with ``exp`` +3600s, which Salesforce also accepts.
_JWT_BEARER_GRANT_TYPE = "urn:ietf:params:oauth:grant-type:jwt-bearer"
_JWT_BEARER_LIFETIME_SECONDS = 180


def _retry_read_timeout(request_timeout: int, elapsed_seconds: float) -> int:
    """Read bound for the cached-token retry GET: what's left of the caller's
    ``request_timeout`` after the first GET's ``elapsed_seconds``, floored at
    :data:`_SSOT_RETRY_MIN_READ_SECONDS` so both reads together stay within one
    ``timeout`` while never handing ``requests`` a non-positive deadline
    (YET-2440/YET-2522).

    The elapsed time is rounded UP (``math.ceil``) rather than truncated: charging
    only the whole-second part would under-count the first GET by up to ~0.999s and
    hand the retry that much extra read budget, so the two reads together could
    exceed one ``timeout`` and overrun the DC's ``30 + timeout`` transport deadman.
    Rounding up keeps the combined budget within one ``timeout``."""
    return max(
        _SSOT_RETRY_MIN_READ_SECONDS, request_timeout - math.ceil(elapsed_seconds)
    )


@dataclass
class _CachedCoreToken:
    token: str
    minted_at: float  # time.monotonic() when minted


# Process-wide cache of minted core tokens, keyed by credential identity and
# shared across every SalesforceDataCloudProxyClient instance (YET-2522).
#
# The cache MUST outlive a single client. The data-collector sends
# ``skip_cache=true`` on every agent operation (its default), so
# ``ProxyClientFactory`` builds a fresh proxy client per ``ssot_get`` and closes
# it in the same operation — an instance attribute would never be reused, and the
# N+1 mints that make Salesforce throttle the token endpoint
# (``invalid_grant: login rate exceeded``) would persist. A module-level cache
# deduplicates mints across those short-lived clients.
#
# The key is a hash of ``(domain, client_id, client_secret)``, so a token is only
# ever served back to byte-identical credentials — it never crosses orgs,
# dataspaces, or connections. The lock is held across the mint so exactly one
# thread mints per key (the agent runs multi-threaded, see the Dockerfile
# ``--threads`` setting); invalidation is a compare-and-swap so a thread can only
# evict the token it actually saw rejected, never a token a peer just refreshed.
#
# "Process-wide" is literal: the cache is per OS process, not per host. The WSGI
# platforms (generic/hermes, aws) run gunicorn with 5 workers x 8 threads, so one
# container holds up to 5 independent caches — the 8 threads in a worker share one
# (guarded by the lock above), but the 5 workers do not; Lambda and Cloud Run run
# one process per instance and scale by adding instances. So the token is
# deduplicated per process, and the aggregate mint floor is one per active
# worker/instance per max-age window, NOT one globally. It still collapses the
# incident pathology on every platform: YET-2410's N+1 storm is one collection
# issuing a single list + N SEQUENTIAL detail ``ssot_get`` calls, and sequential
# agent invocations reuse a warm process, so those N mints fold into ~1 there
# regardless of the platform's concurrency model. Driving the floor lower would
# need an out-of-process shared store (e.g. Redis), which is out of scope here.
_CORE_TOKEN_CACHE_LOCK = threading.Lock()
_CORE_TOKEN_CACHE: dict[str, _CachedCoreToken] = {}

# Soft ceiling on how long a cached core token is served before a fresh mint,
# mirroring the ~60s ProxyClientFactory client-cache lifetime the original
# per-instance design leaned on. This is NOT the token's real lifetime — Salesforce
# omits ``expires_in`` on the client-credentials grant and the token lives as long
# as the org session (default ~2h, down to 15min, revocable at will). It is a bound
# on how long a token minted under a since-rotated secret can linger in the process.
# Genuine mid-window expiry or revocation is still caught reactively (see
# ``_is_expired_session`` and the retry in ``ssot_get``). It also bounds the cache's
# size: an entry past this age can never be reused, so each mint prunes any that have
# aged out (see ``_prune_expired_core_tokens``), keeping the dict from growing
# unbounded across many distinct credential sets.
_CORE_TOKEN_CACHE_MAX_AGE_SECONDS = 60


def _prune_expired_core_tokens(now: float) -> None:
    """Evict every cache entry older than :data:`_CORE_TOKEN_CACHE_MAX_AGE_SECONDS`.

    Such an entry can never be served again — :meth:`_get_or_mint_core_token`
    re-mints past the max age — so dropping it on each mint bounds the dict's growth
    across many distinct credential sets rather than letting one dead entry per
    credential accumulate for the process lifetime (YET-2522).

    Callers MUST hold :data:`_CORE_TOKEN_CACHE_LOCK`; the dict is mutated in place.
    """
    stale_keys = [
        key
        for key, entry in _CORE_TOKEN_CACHE.items()
        if now - entry.minted_at >= _CORE_TOKEN_CACHE_MAX_AGE_SECONDS
    ]
    for key in stale_keys:
        del _CORE_TOKEN_CACHE[key]


def _core_token_cache_key(
    credentials: "SalesforceDataCloudCredentials",
    jwt_public_key_fingerprint: str | None,
) -> str:
    """Stable per-credential cache key. ``\\0`` joins so distinct field splits
    (e.g. domain ``a`` + id ``bc`` vs domain ``ab`` + id ``c``) can't collide.

    A JWT Bearer credential is identified by its run-as user and the SHA-256 of
    its *public* key, so no private key material goes into the key, and a
    re-encoded copy of the same key still shares the cached token. The
    ``jwt_bearer`` prefix keeps it apart from a Client Credentials key.
    """
    if jwt_public_key_fingerprint is not None:
        parts = [
            "jwt_bearer",
            credentials.domain,
            credentials.client_id,
            credentials.username or "",
            jwt_public_key_fingerprint,
        ]
    else:
        parts = [
            credentials.domain,
            credentials.client_id,
            credentials.client_secret or "",
        ]
    return sha256("\0".join(parts).encode("utf-8")).hexdigest()


def _normalize_private_key(pem: str) -> str:
    """Restore newlines in a PEM flattened to one line with literal ``\\n``
    sequences (a common way to paste a key into an env var or secret field).
    A properly multi-line PEM is returned unchanged."""
    if "\n" not in pem and "\\n" in pem:
        return pem.replace("\\n", "\n")
    return pem


@dataclass(frozen=True)
class _JwtSigningKey:
    key: rsa.RSAPrivateKey
    public_key_fingerprint: str  # SHA-256 of the DER SubjectPublicKeyInfo


# Parsed JWT signing keys, keyed by sha256(pem). Loading a 2048-bit key with RSA
# validation costs ~40ms, and the DC's ``skip_cache=true`` builds a fresh proxy
# client per operation, so parse once per process rather than once per client.
# A process sees a handful of keys at most; the cap only guards against churn.
_JWT_SIGNING_KEY_CACHE_LOCK = threading.Lock()
_JWT_SIGNING_KEY_CACHE: dict[str, _JwtSigningKey] = {}
_JWT_SIGNING_KEY_CACHE_MAX_ENTRIES = 32


def _get_jwt_signing_key(pem: str) -> _JwtSigningKey:
    """Return the parsed signing key for ``pem``, parsing on first use."""
    digest = sha256(pem.encode("utf-8")).hexdigest()
    with _JWT_SIGNING_KEY_CACHE_LOCK:
        cached = _JWT_SIGNING_KEY_CACHE.get(digest)
    if cached is not None:
        return cached
    key = _load_jwt_signing_key(pem)
    public_der = key.public_key().public_bytes(
        Encoding.DER, PublicFormat.SubjectPublicKeyInfo
    )
    loaded = _JwtSigningKey(
        key=key, public_key_fingerprint=sha256(public_der).hexdigest()
    )
    with _JWT_SIGNING_KEY_CACHE_LOCK:
        if len(_JWT_SIGNING_KEY_CACHE) >= _JWT_SIGNING_KEY_CACHE_MAX_ENTRIES:
            _JWT_SIGNING_KEY_CACHE.clear()
        _JWT_SIGNING_KEY_CACHE[digest] = loaded
    return loaded


def _load_jwt_signing_key(pem: str) -> rsa.RSAPrivateKey:
    """Parse the JWT Bearer signing key. Errors never chain the parser's
    exception or echo the input, so no key bytes reach a log or the DC."""
    try:
        key = load_pem_private_key(pem.encode("utf-8"), password=None)
    except (ValueError, TypeError, UnsupportedAlgorithm):
        raise ValueError(
            "Salesforce Data Cloud: private_key is not a valid unencrypted PEM "
            "private key"
        ) from None
    if not isinstance(key, rsa.RSAPrivateKey):
        raise ValueError(
            "Salesforce Data Cloud: private_key must be an RSA key "
            "(the JWT Bearer flow signs with RS256)"
        )
    return key


class _CapturingSession(requests.Session):
    """
    Wraps requests.Session to capture the body and status of every HTTP call
    made through this session, regardless of method, URL, or status code.

    Two use patterns:

    1. **Library-internal capture.** Caller swaps this session into the
       salesforcecdpconnector library's authentication_helper via
       `_attach_capturing_session` so the library's internal HTTP traffic is
       captured. The library raises ``Error('CDP token retrieval failed with
       code N')`` on non-200 a360/token responses and discards the body; on
       200 responses with unexpected payloads it raises ``KeyError`` after
       discarding the body. ``last_exchange_*`` reflects whichever request the
       library last issued before raising, which is the call that caused the
       error.
    2. **Direct capture.** Caller instantiates and uses the session directly
       (e.g. ``list_dataspaces`` makes raw OAuth + SOQL calls). After each call,
       the caller can inspect ``last_exchange_*`` for response detail when
       enriching errors or log records.

    Bodies are pre-serialized to ``str(response.json())`` for ergonomic inclusion
    in log fields; ``_redact_body`` masks ``access_token`` values before the
    body is surfaced.
    """

    def __init__(self) -> None:
        super().__init__()
        self.last_exchange_body: str | None = None
        self.last_exchange_status: int | None = None

    def _capture(self, response: requests.Response) -> None:
        self.last_exchange_status = response.status_code
        try:
            self.last_exchange_body = str(response.json())
        except Exception:
            self.last_exchange_body = response.text[:500]

    def post(self, url: str, **kwargs: Any):  # type: ignore[override]
        response = super().post(url, **kwargs)
        self._capture(response)
        return response

    def get(self, url: str, **kwargs: Any):  # type: ignore[override]
        response = super().get(url, **kwargs)
        self._capture(response)
        return response


def _classify_exchange_status(status: int | None) -> str:
    """Return a short error-type label for a Salesforce a360/token HTTP status code."""
    if status is None:
        return "unknown"
    if status == 429:
        return "rate_limited"
    if status in (401, 403):
        return "auth_failed"
    if status == 400:
        return "bad_request"
    if status >= 500:
        return "server_error"
    return "other"


class SsotGetError(RuntimeError):
    """A non-200 SSOT GET, carrying the structured HTTP status for the per-page
    error entries ``ssot_get_offset_pages`` returns (YET follow-up to YET-2531).

    Subclasses ``RuntimeError`` and preserves ``ssot_get``'s message format verbatim
    (``... failed with code NNN ...``), so existing callers that catch ``RuntimeError``
    or parse the ``code NNN`` substring (the data-collector does) are unaffected — the
    ``status_code`` / ``error_code`` attributes are additive."""

    def __init__(
        self,
        message: str,
        *,
        status_code: int | None = None,
        error_code: str | None = None,
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.error_code = error_code


def _parse_ssot_error_code(body: str | None) -> str | None:
    """Best-effort ``errorCode`` from an already-redacted error body, for the
    structured per-page entry. Matches both the ``str(response.json())`` python-repr
    form (``'errorCode': 'X'``) and raw-JSON (``"errorCode": "X"``). Never raises."""
    if not body:
        return None
    match = re.search(r"'errorCode'\s*:\s*'([^']+)'", body) or re.search(
        r'"errorCode"\s*:\s*"([^"]+)"', body
    )
    return match.group(1) if match else None


def _is_ssot_quota_error(exc: BaseException) -> bool:
    """True when a failed SSOT GET is an org API-quota exhaustion — HTTP 429, or a
    ``REQUEST_LIMIT_EXCEEDED`` errorCode/body (Salesforce also returns that as 403).

    SFDC quota is org-wide and shared with the customer's own integrations, so
    ``ssot_get_offset_pages`` never retries it and stops dispatching the rest of the
    batch on the first sighting."""
    if isinstance(exc, SsotGetError):
        if exc.status_code == 429 or exc.error_code == "REQUEST_LIMIT_EXCEEDED":
            return True
    return "REQUEST_LIMIT_EXCEEDED" in str(exc)


def _build_offset_path(
    path_split: urllib.parse.SplitResult, limit: int, offset: int
) -> str:
    """Build one offset page path from a validated base split + integers, APPENDING
    ``limit`` / ``offset`` to the existing query. Because ``validate_relative_rest_path``
    guarantees no scheme/host and ``ssot_get_offset_pages`` has already rejected a base
    path that carries its own ``limit``/``offset``, the result is a rooted path like
    ``/services/data/v67.0/ssot/...?dataspace=CSG&limit=200&offset=400``.

    The existing query string is preserved VERBATIM (not round-tripped through a dict),
    so duplicate keys and intentionally blank-valued params survive — a dict round-trip
    would silently collapse ``?a=1&a=2`` and drop ``?flag=``. ``limit``/``offset`` are
    pre-validated ints, so appending them as a literal fragment is safe."""
    appended = f"limit={limit}&offset={offset}"
    query = f"{path_split.query}&{appended}" if path_split.query else appended
    return urllib.parse.urlunsplit(
        (
            path_split.scheme,
            path_split.netloc,
            path_split.path,
            query,
            path_split.fragment,
        )
    )


# Agent-owned bounds for ``ssot_get_offset_pages`` — the agent's OWN safety backstop,
# independent of any data-collector clamp, because this is the first op whose fan-out
# multiplier is caller-chosen and each page is an authenticated request against the
# customer's org-wide API quota. Max batch width EQUALS max concurrency so every page
# runs at once and the DC's per-op transport deadman (one page's worst case, not the
# sum) holds regardless of width.
_SSOT_OFFSET_PAGES_MAX = 8
_SSOT_OFFSET_PAGE_LIMIT_MIN = 1
_SSOT_OFFSET_PAGE_LIMIT_MAX = 200
# Cap on the per-page error string returned to the DC (the message already carries a
# redacted body and only the path, never the query).
_SSOT_OFFSET_ERROR_MAX_CHARS = 500


_SENSITIVE_VALUE_PATTERN = re.compile(
    r"(['\"](?:access_token|refresh_token|id_token|signature|assertion)['\"]"
    r"\s*:\s*)['\"][^'\"]*['\"]"
)


def _redact_body(body: str | None) -> str | None:
    """
    Redact sensitive token values from a captured a360/token response body
    string before including it in error messages or log records.

    The body may be stored as str(response.json()) (token values appear as
    Python string literals: 'access_token': 'eyJ...') or as raw response.text
    (double-quoted JSON: "access_token": "eyJ..."). Both single- and
    double-quoted forms of access_token / refresh_token / id_token / signature
    are masked. Redacting prevents accidental credential exposure when an
    unrelated error fires after a successful token exchange.
    """
    if body is None:
        return None
    return _SENSITIVE_VALUE_PATTERN.sub(r"\1'[REDACTED]'", body)


# Strips the query string off any URL or rooted path in a string, keeping the path for
# diagnostics. Catches both ``https://host/p?limit=..`` and the rooted ``url: /p?limit=..``
# form ``requests`` transport errors embed (e.g. HTTPSConnectionPool "Max retries exceeded
# with url: /services/.../tag-assignments?limit=200&offset=400"). Governance-tag page
# queries carry offset/limit and can carry a ``?dataspace=`` filter — none of which should
# ride out to the DC in a per-page error string.
_URL_QUERY_PATTERN = re.compile(r"(https?://[^\s'\"?]+|/[^\s'\"?]*)\?[^\s'\")]*")


def _redact_url_query(message: str) -> str:
    """Replace any URL/path query string in ``message`` with ``?[REDACTED]``."""
    return _URL_QUERY_PATTERN.sub(r"\1?[REDACTED]", message)


def _is_expired_session(response: requests.Response) -> bool:
    """
    True when a core REST response reads as "the token is no longer valid".

    Salesforce answers an expired or revoked session with ``401`` and an
    ``INVALID_SESSION_ID`` error code. A ``200`` is never an expired session,
    whatever its body happens to contain — that guard stops a successful payload
    that merely mentions the string (e.g. metadata about auth objects) from
    forcing a spurious re-mint.

    For a non-401 error the body's *structured* ``errorCode`` is required, not a
    substring: the response echoes the data-collector-supplied path/query, which
    this module treats as untrusted (see ``_resolve_ssot_timeout``), so matching
    on reflected text could let a caller-influenced 4xx body evict a good cached
    token and force an extra mint — the exact pressure this cache relieves. An
    unparseable body is not an expiry.
    """
    if response.status_code == 200:
        return False
    if response.status_code == 401:
        return True
    try:
        payload = response.json()
    except ValueError:
        return False
    elements = payload if isinstance(payload, list) else [payload]
    return any(
        isinstance(element, dict) and element.get("errorCode") == "INVALID_SESSION_ID"
        for element in elements
    )


def _resolve_ssot_timeout(timeout: int | None) -> int:
    """
    Coerce a data-collector-supplied ``ssot_get`` read timeout into a safe bound.

    The value crosses the agent boundary inside the DC's operation payload, so it
    is untrusted in the same way ``path`` is — it decides how long one agent worker
    stays pinned on a single Salesforce GET. Anything that is not a positive ``int``
    falls back to the default (``_SSOT_REQUEST_TIMEOUT_DEFAULT_SECONDS``), and the
    agent enforces its OWN ceiling (``_SSOT_REQUEST_TIMEOUT_MAX_SECONDS``) rather
    than trusting the caller to have clamped correctly (YET-2440).

    ``bool`` is rejected explicitly: it subclasses ``int``, so a JSON ``true`` would
    otherwise be accepted as a 1-second timeout.

    A warning is logged only when the DC actually supplied a value that we then
    rejected (unusable) or clamped (over-ceiling), so a rollout can spot a DC that
    sends a bad timeout. A missing kwarg and an explicit ``None`` are NOT
    distinguishable: both skip the warning and fall back to the default silently
    (see the ``ssot_timeout`` field on the SSOT GET's ``logger.info`` in
    :meth:`SalesforceDataCloudProxyClient.ssot_get`).
    """
    if isinstance(timeout, bool) or not isinstance(timeout, int) or timeout <= 0:
        if timeout is not None:
            logger.warning(
                "Salesforce Data Cloud: ssot_get timeout override is unusable, "
                "falling back to default",
                extra={
                    "ssot_timeout_requested": repr(timeout),
                    "ssot_timeout_resolved": _SSOT_REQUEST_TIMEOUT_DEFAULT_SECONDS,
                },
            )
        return _SSOT_REQUEST_TIMEOUT_DEFAULT_SECONDS
    if timeout > _SSOT_REQUEST_TIMEOUT_MAX_SECONDS:
        logger.warning(
            "Salesforce Data Cloud: ssot_get timeout override exceeds the agent "
            "ceiling, clamping",
            extra={
                "ssot_timeout_requested": repr(timeout),
                "ssot_timeout_resolved": _SSOT_REQUEST_TIMEOUT_MAX_SECONDS,
            },
        )
        return _SSOT_REQUEST_TIMEOUT_MAX_SECONDS
    return timeout


def _attach_capturing_session(
    conn: "SalesforceDataCloudConnection",
) -> _CapturingSession | None:
    """
    Replace the requests.Session on the connection's authentication_helper with a
    _CapturingSession so that on failure the response body can be included in the
    RuntimeError propagated back to the data-collector (and visible in Datadog).

    Returns the capturing session so the caller can read last_exchange_body and
    last_exchange_status after a failed call, or None if the library internals
    have changed.
    """
    if not (
        hasattr(conn, "authentication_helper")
        and conn.authentication_helper
        and hasattr(conn.authentication_helper, "session")
    ):
        return None

    original = conn.authentication_helper.session
    capturing = _CapturingSession()
    capturing.headers.update(original.headers)
    capturing.cookies.update(original.cookies)
    conn.authentication_helper.session = capturing
    return capturing


class _RetryingSalesforceDataCloudCursor(SalesforceCDPCursor):
    """SalesforceCDPCursor that retries the four HTTP-bound methods on transient
    network errors. Inherits the rest (description/data state, ``close``,
    ``rollback``, etc.) from the upstream class unchanged.
    """

    @retry(**_RETRY_KWARGS)
    def execute(self, query: Any, params: Any = None) -> None:
        return super().execute(query, params)

    @retry(**_RETRY_KWARGS)
    def fetchall(self) -> Any:
        return super().fetchall()

    @retry(**_RETRY_KWARGS)
    def fetchone(self) -> Any:
        return super().fetchone()

    @retry(**_RETRY_KWARGS)
    def fetchmany(self, size: Any = None) -> Any:
        return super().fetchmany(size)


class SalesforceDataCloudConnection(SalesforceCDPConnection):
    def __init__(
        self,
        login_url: str,
        client_id: str,
        client_secret: str | None,
        core_token: str | None = None,
        refresh_token: str | None = None,
        dataspace: str | None = None,
        private_key: str | None = None,
        username: str | None = None,
    ):
        # Normalize legacy value sent by old data-collectors.
        if refresh_token == "required_but_not_used":
            refresh_token = None

        def noop(*args: Any, **kwargs: Any) -> None:
            pass

        if core_token is not None:
            # Old DC path: exchange the externally-provided core_token.
            # Pass a fake refresh_token so the library enters the exchange path.
            # Override _revoke_core_token so the same token can be reused across
            # multiple per-dataspace connections without being revoked after the first.
            # Override _renew_token to raise a clear error instead of the misleading
            # "Token Renewal failed with code 400" if the exchange itself fails.
            super().__init__(
                login_url,
                client_id=client_id,
                client_secret=client_secret,
                core_token=core_token,
                refresh_token="required_but_not_used",
                dataspace=dataspace,
            )

            # The library swallows the a360 exchange failure (`except Exception:
            # pass` in _get_token) before falling into _renew_token, so by the
            # time raise_on_renewal fires the real HTTP status/body is gone.
            # Capture the exchange traffic so the error and log carry the actual
            # Salesforce rejection (YET-1790).
            capturing = _attach_capturing_session(self)

            def raise_on_renewal(*args: Any, **kwargs: Any) -> NoReturn:
                status = capturing.last_exchange_status if capturing else None
                body = _redact_body(capturing.last_exchange_body if capturing else None)
                logger.warning(
                    "Salesforce Data Cloud: a360/token exchange failed (core-token path)",
                    extra={
                        "dataspace": dataspace,
                        "exchange_status_code": status,
                        "exchange_error_type": _classify_exchange_status(status),
                        "exchange_response_body": body,
                    },
                )
                if status is None:
                    detail = ""
                elif body:
                    detail = f" (HTTP {status}, Salesforce response: {body})"
                else:
                    detail = f" (HTTP {status})"
                raise Exception(
                    "Token exchange failed. The access token may have expired "
                    f"or the dataspace may not exist.{detail}"
                )

            if (
                hasattr(self, "authentication_helper")
                and self.authentication_helper
                and hasattr(self.authentication_helper, "_revoke_core_token")
                and hasattr(self.authentication_helper, "_renew_token")
            ):
                self.authentication_helper._revoke_core_token = noop
                self.authentication_helper._renew_token = raise_on_renewal
            else:
                raise Exception(
                    "salesforce-cdp-connector library has changed. "
                    "Cannot override _revoke_core_token() and _renew_token()."
                )
        else:
            # New DC path: let the library handle OAuth + exchange. With a
            # private_key the library picks _token_by_jwt_bearer_flow (it is checked
            # before client credentials, so a credential carrying both uses JWT);
            # otherwise _token_by_client_creds_flow. Either fetches a core token then
            # exchanges it for a scoped Data Cloud token.
            super().__init__(
                login_url,
                client_id=client_id,
                client_secret=client_secret,
                dataspace=dataspace,
                private_key=private_key,
                username=username,
            )

            # Suppress _revoke_core_token (YET-1546). After the a360 exchange the library
            # revokes the freshly minted core token (_exchange_token -> _revoke_core_token).
            # Salesforce's client-credentials flow reuses a single platform session per
            # connected app, so revoking it invalidates the session the data-collector
            # reuses for its /ssot/* REST and SOAP Metadata calls -> INVALID_SESSION_ID,
            # which silently drops DLO freshness/volume + federation lineage. The
            # short-lived core token expires on its own; no explicit revoke is needed.
            if (
                hasattr(self, "authentication_helper")
                and self.authentication_helper
                and hasattr(self.authentication_helper, "_revoke_core_token")
            ):
                self.authentication_helper._revoke_core_token = noop
            else:
                raise Exception(
                    "salesforce-cdp-connector library has changed. "
                    "Cannot override _revoke_core_token()."
                )

    def cursor(self) -> SalesforceCDPCursor:
        """Override to return a cursor that retries on transient network errors.

        ``SalesforceCDPConnection.cursor()`` would otherwise hand back a vanilla
        ``SalesforceCDPCursor`` whose ``execute``/``fetch*`` methods bubble
        ``urllib3`` ``ProtocolError`` straight up — we want the retry around the
        HTTP-bound calls so a stale pooled connection from Salesforce's edge
        doesn't fail an entire metric-monitor run.
        """
        if self.closed:
            return super().cursor()  # let the upstream raise the same Error
        return _RetryingSalesforceDataCloudCursor(self)


@dataclass
class SalesforceDataCloudCredentials:
    """Connection credentials. The auth method is chosen per credential
    (YET-3269): ``private_key`` + ``username`` selects JWT Bearer, otherwise
    ``client_secret`` selects Client Credentials. A credential carrying both uses
    JWT, matching ``salesforce-cdp-connector``'s precedence."""

    domain: str
    client_id: str
    client_secret: str | None
    core_token: str | None
    refresh_token: str | None
    # Accepted for backwards compatibility; iteration over dataspaces is handled
    # by the data-collector, which calls list_tables(dataspace=X) once per dataspace.
    dataspaces: list[str] | None = None
    # Single dataspace scope for query execution (profiling, monitors, validation).
    # When set, the a360/token exchange is scoped to this dataspace so queries
    # against tables in non-default dataspaces succeed.
    dataspace: str | None = None
    # JWT Bearer auth: PEM RSA private key whose certificate is on the connected
    # app, and the run-as user the assertion's ``sub`` names.
    private_key: str | None = None
    username: str | None = None

    def __post_init__(self) -> None:
        if self.private_key:
            self.private_key = _normalize_private_key(self.private_key)
            if not self.username:
                raise ValueError(
                    "Salesforce Data Cloud JWT Bearer auth requires username "
                    "(the run-as user) alongside private_key"
                )
        elif not self.client_secret:
            raise ValueError(
                "Salesforce Data Cloud credentials require either client_secret "
                "(Client Credentials) or private_key + username (JWT Bearer)"
            )


# Cerberus schema for the customer-facing self-hosted credentials JSON. Lives
# on the proxy client because Salesforce Data Cloud is not enrolled in CTP —
# the factory function in proxy_client_factory.py inlines the field reads
# (domain/client_id/[client_secret]/[private_key]/[username]/[core_token]/
# [refresh_token]/[dataspace]).
_SALESFORCE_DATA_CLOUD_COMMON_CONNECT_ARGS: dict[str, Any] = {
    "domain": {"type": "string", "required": True, "empty": False},
    "client_id": {"type": "string", "required": True, "empty": False},
    "client_secret": {"type": "string"},
    # Any private_key selects JWT Bearer, which needs the run-as user.
    "private_key": {"type": "string", "dependencies": "username"},
    "username": {"type": "string", "empty": False},
    "core_token": {"type": "string"},
    "refresh_token": {"type": "string"},
    "dataspace": {"type": "string"},
}

# ``anyof_schema``, not ``oneof_schema``: a credential carrying both a secret and
# a private key is valid and uses JWT (see SalesforceDataCloudCredentials).
SALESFORCE_DATA_CLOUD_CREDENTIALS_SCHEMA: dict[str, Any] = {
    "connect_args": {
        "type": "dict",
        "required": True,
        "anyof_schema": [
            # Client Credentials.
            {
                **_SALESFORCE_DATA_CLOUD_COMMON_CONNECT_ARGS,
                "client_secret": {"type": "string", "required": True, "empty": False},
            },
            # JWT Bearer.
            {
                **_SALESFORCE_DATA_CLOUD_COMMON_CONNECT_ARGS,
                "private_key": {
                    "type": "string",
                    "required": True,
                    "empty": False,
                    "dependencies": "username",
                },
                "username": {"type": "string", "required": True, "empty": False},
            },
        ],
    },
}


class SalesforceDataCloudProxyClient(BaseDbProxyClient):
    SELF_HOSTED_CREDENTIALS_SCHEMA: dict[str, Any] = (
        SALESFORCE_DATA_CLOUD_CREDENTIALS_SCHEMA
    )

    def __init__(self, credentials: SalesforceDataCloudCredentials):
        super().__init__(connection_type="salesforce-data-cloud")
        self._credentials = credentials
        # Validates the key up front and signs every JWT mint; parsed once per
        # process (see _JWT_SIGNING_KEY_CACHE).
        self._jwt_signing_key = (
            _get_jwt_signing_key(credentials.private_key)
            if credentials.private_key
            else None
        )
        # Key into the process-wide core-token cache shared by ssot_get across
        # client instances (YET-2522, see _CORE_TOKEN_CACHE). Precomputed once
        # since the credentials are fixed for this client's life.
        self._core_token_cache_key = _core_token_cache_key(
            credentials,
            (
                self._jwt_signing_key.public_key_fingerprint
                if self._jwt_signing_key
                else None
            ),
        )
        self._connection = SalesforceDataCloudConnection(
            f"https://{credentials.domain}",
            client_id=credentials.client_id,
            client_secret=credentials.client_secret,
            core_token=credentials.core_token,
            refresh_token=credentials.refresh_token,
            dataspace=credentials.dataspace,
            private_key=credentials.private_key,
            username=credentials.username,
        )

    @property
    def wrapped_client(self):
        return self._connection

    def _close_client(self):
        # Guard against a never-established connection (e.g. teardown via
        # __del__ after a failed __init__).
        if self._connection:
            self._connection.close()

    def process_result(self, value: Any) -> Any:
        """Skip the inherited DB-API post-processing for REST-passthrough bodies (YET-2410).

        This client serves two kinds of result. Query ops go through
        :class:`SalesforceCDPCursor` and produce a real DB-API result, which must be
        transformed. :meth:`ssot_get` is a REST passthrough returning a Salesforce resource
        body verbatim, and such a body can legitimately carry a top-level ``description`` — as
        a human-readable STRING. The base implementation keys off the presence of the
        ``description`` key alone and indexes seven elements out of each "column", so a string
        was iterated character by character and ``col[1]`` raised
        ``IndexError: string index out of range``, failing the whole op. Every Data 360
        Retriever detail read through an agent hit this.

        The shape check lives HERE rather than in :class:`BaseDbProxyClient` because it is only
        exact here. Data Cloud descriptions are plain 7-tuples built by the connector itself
        (``salesforcecdpconnector.query_result_parser._get_description_item``), so
        ``list``/``tuple`` covers every column this client can produce. Other drivers behind
        that base class return column descriptors that are objects rather than tuples
        (``psycopg2.Column``, ``oracledb.FetchInfo``), so the same check applied there would
        skip serialization for Postgres, Redshift and Oracle and then fail on ``json.dumps``.

        A non-cursor-shaped value passes through untouched — including a ``description`` or
        ``all_results`` of ``None``, which the base class coerces to ``[]``: right for a
        row-less cursor, wrong for a REST body that genuinely carried ``null``.
        """
        if isinstance(value, dict) and not self._is_dbapi_result(value):
            return value
        return super().process_result(value)

    @staticmethod
    def _is_dbapi_result(value: dict) -> bool:
        """True iff ``value`` looks like a Data Cloud cursor result rather than a REST body.

        A cursor result carries ``description`` as a sequence of 7+-element sequences and
        ``all_results`` as a sequence of row sequences; either may be ``None`` for a row-less
        query. A value carrying neither key is not a cursor result — returning ``False`` leaves
        it untouched, which is what the base class would do with it anyway.

        A LONE ``None``-valued key is read as a REST body that carried JSON ``null``, not as a
        row-less cursor: the collector builds cursor results with
        ``build_dict(all_results=…, description=…, rowcount=…)``, so a genuine cursor result
        always reports both keys together. This is what keeps ``{"description": null}`` on a
        Retriever detail from being rewritten to ``{"description": []}``.
        """

        def _is_sequence(candidate: Any) -> bool:
            return not isinstance(candidate, (str, bytes, dict)) and isinstance(
                candidate, (list, tuple)
            )

        has_description, has_rows = "description" in value, "all_results" in value
        if not has_description and not has_rows:
            return False

        if has_description:
            description = value["description"]
            if description is not None and not (
                _is_sequence(description)
                and all(_is_sequence(col) and len(col) >= 7 for col in description)
            ):
                return False

        if has_rows:
            all_results = value["all_results"]
            if all_results is not None and not (
                _is_sequence(all_results)
                and all(_is_sequence(row) for row in all_results)
            ):
                return False

        if has_description and has_rows:
            return True
        return (has_description and value["description"] is not None) or (
            has_rows and value["all_results"] is not None
        )

    def list_tables(self, dataspace: str | None = None) -> list[dict]:
        if dataspace is not None:
            logger.info(
                f"Salesforce Data Cloud: fetching tables for dataspace '{dataspace}' "
                f"(domain={self._credentials.domain}, "
                f"client_id={self._credentials.client_id[:8]}...)",
                extra={"dataspace": dataspace},
            )
            # Create a temporary connection scoped to this dataspace.
            #
            # IMPORTANT:
            # For dataspace-scoped collection we intentionally do NOT reuse the pre-fetched
            # core_token from data-collector. Reusing the same core token across multiple
            # dataspaces can result in ambiguous scoping behavior on the Salesforce side.
            # Using the clean library flow here (JWT Bearer or client credentials, per
            # credential) obtains a fresh core token and performs a dataspace-scoped
            # a360 exchange for each dataspace attempt.
            conn = SalesforceDataCloudConnection(
                f"https://{self._credentials.domain}",
                client_id=self._credentials.client_id,
                client_secret=self._credentials.client_secret,
                core_token=None,
                refresh_token=None,
                dataspace=dataspace,
                private_key=self._credentials.private_key,
                username=self._credentials.username,
            )
            capturing = _attach_capturing_session(conn)
            try:
                tables: list[GenieTable] = retry_call(conn.list_tables, **_RETRY_KWARGS)
            except SalesforceCDPError as e:
                body = _redact_body(capturing.last_exchange_body if capturing else None)
                status = capturing.last_exchange_status if capturing else None
                # The CDP library raises SalesforceCDPError for BOTH the a360 token exchange AND
                # the subsequent getAllMetadata query. A post-exchange metadata-query failure
                # (the token was obtained, then e.g. a transient DEADLINE_EXCEEDED) must NOT be
                # reported as a token-exchange / permission problem — that sends triage down the
                # wrong path (YET-1631).
                err_text = str(e)
                err_text_lower = err_text.lower()
                is_metadata_query_failure = (
                    "executing metadata query" in err_text_lower
                    or "getallmetadata" in err_text_lower
                )
                if is_metadata_query_failure:
                    # The token exchange succeeded, so the captured `body` is the token-exchange
                    # response — NOT the metadata-query response. Don't append it to this message
                    # (it would misrepresent what the body is); it's still logged below as
                    # `exchange_response_body`, where the label is accurate.
                    logger.warning(
                        "Salesforce Data Cloud: metadata query failed for dataspace '%s' "
                        "(token exchange succeeded)",
                        dataspace,
                        extra={
                            "dataspace": dataspace,
                            "exchange_status_code": status,
                            "metadata_query_error": err_text[:500],
                            "exchange_response_body": body,
                        },
                    )
                    raise RuntimeError(
                        f"Metadata query failed for dataspace '{dataspace}': {e}"
                    ) from e
                logger.warning(
                    "Salesforce Data Cloud: a360/token exchange failed for dataspace '%s'",
                    dataspace,
                    extra={
                        "dataspace": dataspace,
                        "exchange_status_code": status,
                        "exchange_error_type": _classify_exchange_status(status),
                        "exchange_error": str(e)[:500],
                        "exchange_response_body": body,
                    },
                )
                detail = f" (Salesforce response: {body})" if body else ""
                raise RuntimeError(
                    f"Token exchange failed for dataspace '{dataspace}': {e}{detail} — "
                    f"verify the dataspace name and that the connected app's Run-As user "
                    f"has permission for this dataspace"
                ) from e
            except KeyError as e:
                body = _redact_body(capturing.last_exchange_body if capturing else None)
                status = capturing.last_exchange_status if capturing else None
                logger.warning(
                    "Salesforce Data Cloud: a360/token exchange returned unexpected response for dataspace '%s'",
                    dataspace,
                    extra={
                        "dataspace": dataspace,
                        "exchange_status_code": status,
                        "exchange_error_type": "missing_access_token",
                        "missing_key": str(e),
                        "exchange_response_body": body,
                    },
                )
                detail = (
                    f" (HTTP {status}, Salesforce response: {body})" if body else ""
                )
                raise RuntimeError(
                    f"Token exchange failed for dataspace '{dataspace}': "
                    f"OAuth response missing key {e}{detail} — "
                    f"verify the dataspace exists and credentials are valid"
                ) from e
            finally:
                conn.close()
            logger.info(
                f"Salesforce Data Cloud: fetched tables for dataspace '{dataspace}'",
                extra={"dataspace": dataspace, "table_count": len(tables)},
            )
        else:
            logger.info(
                f"Salesforce Data Cloud: fetching tables (unscoped, "
                f"domain={self._credentials.domain})"
            )
            # If the base connection was created with a dataspace (for query execution),
            # use a fresh unscoped connection here so that list_tables(None) always
            # returns the default-dataspace view regardless of how this client was
            # instantiated.  This prevents a future caller from accidentally getting
            # dataspace-scoped results while believing the fetch is unscoped.
            #
            # Preserve the original auth tokens (core_token / refresh_token) so we
            # reuse any pre-fetched credentials rather than forcing an unnecessary
            # client-credentials re-flow.  Only dataspace is cleared to remove scoping.
            if self._credentials.dataspace:
                unscoped_conn: SalesforceDataCloudConnection | None = (
                    SalesforceDataCloudConnection(
                        f"https://{self._credentials.domain}",
                        client_id=self._credentials.client_id,
                        client_secret=self._credentials.client_secret,
                        core_token=self._credentials.core_token,
                        refresh_token=self._credentials.refresh_token,
                        dataspace=None,
                        private_key=self._credentials.private_key,
                        username=self._credentials.username,
                    )
                )
            else:
                unscoped_conn = None
            conn_to_use = unscoped_conn or self._connection
            try:
                tables = retry_call(conn_to_use.list_tables, **_RETRY_KWARGS)
            except SalesforceCDPError as e:
                raise RuntimeError(
                    f"Token exchange failed: {e} — verify credentials are valid"
                ) from e
            except KeyError as e:
                raise RuntimeError(
                    f"Token exchange failed: OAuth response missing key {e} — "
                    f"verify credentials are valid"
                ) from e
            finally:
                if unscoped_conn is not None:
                    unscoped_conn.close()
            logger.info(
                "Salesforce Data Cloud: fetched tables (unscoped)",
                extra={"table_count": len(tables)},
            )
        return [self._serialize_table(table) for table in tables]

    def list_dataspaces(self) -> list[str]:
        """
        Discover Data Cloud dataspaces accessible to the run-as user via SOQL.

        Mints a core OAuth token (JWT Bearer or Client Credentials, per
        credential — see :meth:`_mint_core_token`) against the Salesforce core
        REST API (the ``salesforcecdpconnector`` library does
        not expose its token-minting flow for arbitrary SOQL), then issues::

            GET /services/data/{version}/query?q=SELECT DataSpaceApiName FROM Dataspace

        with the core token as a Bearer credential. Pagination via
        ``nextRecordsUrl`` is handled defensively even though the Dataspace
        SObject typically returns a small result set.

        The result is scoped to the integration user's Data Cloud permissions
        in Salesforce. An empty list means the run-as user has no dataspace
        access, not that the org has no dataspaces — surface the warning in
        the caller (the data-collector) when this matters.

        Raises ``RuntimeError`` with the HTTP status in the ``code NNN`` format
        on any non-200 response. Both HTTP calls flow through a single
        ``_CapturingSession`` so the redacted response body is surfaced in the
        exception message and structured log record on failure.
        """
        domain = self._credentials.domain
        session = _CapturingSession()

        logger.debug(
            "Salesforce Data Cloud: discovering dataspaces via SOQL "
            f"(domain={domain}, client_id={self._credentials.client_id[:8]}...)",
        )

        # 1. Mint a core OAuth token with the credential's grant.
        access_token = self._mint_core_token(session)

        # 2. Issue SOQL query for the Dataspace SObject; follow nextRecordsUrl pagination.
        dataspaces: list[str] = []
        url: str | None = f"https://{domain}/services/data/{_SOQL_API_VERSION}/query"
        params: dict[str, str] | None = {"q": _LIST_DATASPACES_SOQL}

        while url is not None:
            response = session.get(
                url,
                headers={"Authorization": f"Bearer {access_token}"},
                params=params,
                timeout=_DISCOVERY_REQUEST_TIMEOUT_SECONDS,
            )
            if response.status_code != 200:
                body = _redact_body(session.last_exchange_body)
                status = session.last_exchange_status
                logger.warning(
                    "Salesforce Data Cloud: SOQL dataspace discovery failed",
                    extra={
                        "exchange_status_code": status,
                        "exchange_error_type": _classify_exchange_status(status),
                        "exchange_response_body": body,
                    },
                )
                detail = f" (Salesforce response: {body})" if body else ""
                raise RuntimeError(
                    f"Salesforce Data Cloud dataspace discovery: SOQL query failed "
                    f"with code {response.status_code}{detail}"
                )

            try:
                payload = response.json()
            except ValueError as e:
                body = _redact_body(session.last_exchange_body)
                raise RuntimeError(
                    f"Salesforce Data Cloud dataspace discovery: non-JSON response "
                    f"(HTTP {response.status_code}, Salesforce response: {body})"
                ) from e

            for record in payload.get("records", []):
                name = record.get("DataSpaceApiName")
                if name:
                    dataspaces.append(name)

            if payload.get("done", True):
                url = None
            else:
                next_records_url = payload.get("nextRecordsUrl")
                if not next_records_url:
                    raise RuntimeError(
                        "Salesforce Data Cloud dataspace discovery: done=False but "
                        "no nextRecordsUrl in response"
                    )
                # nextRecordsUrl already encodes the cursor in the path.
                url = f"https://{domain}{next_records_url}"
                params = None

        logger.info(
            "Salesforce Data Cloud: discovered dataspaces via SOQL",
            extra={
                "discovered_dataspace_count": len(dataspaces),
                # Lists/dicts may be redacted in the log pipeline; keep as a string.
                "discovered_dataspaces_csv": ", ".join(dataspaces),
            },
        )
        return dataspaces

    def _mint_core_token(self, session: _CapturingSession) -> str:
        """
        Mint a short-lived core OAuth token (``POST /services/oauth2/token`` on
        the org's My Domain) and return the access token. The grant follows the
        credential (see :meth:`_core_token_grant`): JWT Bearer when it carries a
        private key, otherwise Client Credentials.

        This token authenticates Salesforce **core REST** calls
        (``/services/data/...``) as the connected app's run-as user. The
        ``salesforcecdpconnector`` library mints its own token internally for Data
        Cloud query traffic but does not expose that flow for arbitrary core REST
        calls, so dataspace discovery (:meth:`list_dataspaces`) and generic SSOT
        reads (:meth:`ssot_get`) mint their own token here. Every call to this
        method is a hit on Salesforce's rate-limited token endpoint —
        :meth:`ssot_get` therefore reaches it through
        :meth:`_get_or_mint_core_token`, which caches the result process-wide and
        so mints at most once per credential per ~60s window (YET-2522).

        ``session`` is a :class:`_CapturingSession` so the caller can surface the
        redacted response body on failure. Raises ``RuntimeError`` carrying
        ``code NNN`` on a non-200 response, and ``HTTP NNN`` on a 200 payload
        missing ``access_token``. Neither the token, the signed assertion nor the
        private key is ever logged.
        """
        domain = self._credentials.domain
        token_url = f"https://{domain}/services/oauth2/token"
        auth_method, form = self._core_token_grant()
        token_response = session.post(
            token_url,
            data=form,
            timeout=_DISCOVERY_REQUEST_TIMEOUT_SECONDS,
        )
        if token_response.status_code != 200:
            body = _redact_body(session.last_exchange_body)
            status = session.last_exchange_status
            logger.warning(
                "Salesforce Data Cloud: OAuth core token mint failed",
                extra={
                    "auth_method": auth_method,
                    "exchange_status_code": status,
                    "exchange_error_type": _classify_exchange_status(status),
                    "exchange_response_body": body,
                },
            )
            detail = f" (Salesforce response: {body})" if body else ""
            raise RuntimeError(
                f"Salesforce Data Cloud: OAuth core token mint failed with code "
                f"{token_response.status_code}{detail}"
            )
        try:
            return token_response.json()["access_token"]
        except (ValueError, KeyError) as e:
            body = _redact_body(session.last_exchange_body)
            raise RuntimeError(
                f"Salesforce Data Cloud: OAuth response missing access_token "
                f"(HTTP {token_response.status_code}, Salesforce response: {body})"
            ) from e

    def _core_token_grant(self) -> tuple[str, dict[str, str]]:
        """Return ``(auth_method, form)`` for the core-token POST.

        JWT Bearer signs a fresh RS256 assertion per mint: ``iss`` is the
        connected app's consumer key, ``sub`` the run-as user, ``aud`` the org's
        My Domain URL (the library's choice too; Salesforce also accepts
        ``login.salesforce.com``).
        """
        credentials = self._credentials
        if self._jwt_signing_key is not None:
            assertion = jwt.encode(
                {
                    "iss": credentials.client_id,
                    "sub": credentials.username,
                    "aud": f"https://{credentials.domain}",
                    "exp": int(time.time()) + _JWT_BEARER_LIFETIME_SECONDS,
                },
                self._jwt_signing_key.key,
                algorithm="RS256",
            )
            return "jwt_bearer", {
                "grant_type": _JWT_BEARER_GRANT_TYPE,
                "assertion": assertion,
            }
        if not credentials.client_secret:
            # Unreachable through SalesforceDataCloudCredentials; fail locally
            # rather than post an empty secret and surface a Salesforce 400.
            raise ValueError(
                "Salesforce Data Cloud: no client_secret or private_key to mint "
                "a core token"
            )
        return "client_credentials", {
            "grant_type": "client_credentials",
            "client_id": credentials.client_id,
            "client_secret": credentials.client_secret,
        }

    def _get_or_mint_core_token(self, session: _CapturingSession) -> tuple[str, bool]:
        """
        Return ``(token, from_cache)`` for :meth:`ssot_get`, minting only on a miss
        (YET-2522).

        Before this cache every ``ssot_get`` minted its own token and threw it away.
        That was tolerable while ``ssot_get`` served a few page walks per run, but
        Data 360 Retriever collection (YET-2410) reads one detail resource per item,
        so a collection run issued N+1 client-credentials mints and Salesforce began
        throttling the **token** endpoint itself
        (``invalid_grant: login rate exceeded``) — the reads were never the problem.

        The token lives in the process-wide :data:`_CORE_TOKEN_CACHE`, not on this
        client, because the data-collector builds a fresh client per operation (see
        that cache's docstring). A cache entry older than
        :data:`_CORE_TOKEN_CACHE_MAX_AGE_SECONDS` is re-minted; genuine mid-window
        expiry is caught reactively by the retry in :meth:`ssot_get`.

        The lock is held across the mint so concurrent callers for one credential
        mint at most once between them, rather than stampeding the throttled token
        endpoint at a cold cache or an expiry boundary.

        Only ``ssot_get`` shares this token. :meth:`list_dataspaces` runs once per
        collection, and :meth:`list_tables` mints per dataspace on purpose, to keep
        dataspace scoping unambiguous.
        """
        key = self._core_token_cache_key
        with _CORE_TOKEN_CACHE_LOCK:
            cached = _CORE_TOKEN_CACHE.get(key)
            if (
                cached is not None
                and time.monotonic() - cached.minted_at
                < _CORE_TOKEN_CACHE_MAX_AGE_SECONDS
            ):
                return cached.token, True
            token = self._mint_core_token(session)
            minted_at = time.monotonic()
            # Drop any entries (including this key's own stale one, and any left by
            # since-idle credential sets) that have aged past the reuse window before
            # inserting, so the cache can't grow without bound (YET-2522).
            _prune_expired_core_tokens(minted_at)
            _CORE_TOKEN_CACHE[key] = _CachedCoreToken(token=token, minted_at=minted_at)
            return token, False

    def _invalidate_core_token(self, rejected_token: str) -> None:
        """Evict ``rejected_token`` from the shared cache, but only if it is still
        the cached token — a compare-and-swap, so a concurrent caller's freshly
        minted replacement is never discarded (YET-2522)."""
        key = self._core_token_cache_key
        with _CORE_TOKEN_CACHE_LOCK:
            cached = _CORE_TOKEN_CACHE.get(key)
            if cached is not None and cached.token == rejected_token:
                del _CORE_TOKEN_CACHE[key]

    def _ssot_request(
        self,
        session: _CapturingSession,
        path: str,
        access_token: str,
        request_timeout: int,
    ) -> requests.Response:
        """Issue one authenticated SSOT GET with the given core token."""
        # ``requests`` applies a scalar ``timeout`` to the connect phase AND the
        # read phase independently, so passing ``request_timeout`` alone would
        # silently widen the TCP/TLS connect bound from the discovery default up
        # to whatever the caller asked for (up to 300s) — verified empirically:
        # a scalar ``timeout=3`` against a black-holed IP raises ConnectTimeout at
        # 3.01s, while a tuple ``(1, 30)`` raises it at 1.00s. Pin connect at the
        # discovery bound via a tuple; only the read bound is caller-tunable.
        return session.get(
            f"https://{self._credentials.domain}{path}",
            headers={"Authorization": f"Bearer {access_token}"},
            timeout=(_DISCOVERY_REQUEST_TIMEOUT_SECONDS, request_timeout),
        )

    def ssot_get(self, path: str, timeout: int | None = None) -> dict | list:
        """
        Issue an authenticated GET against a Salesforce **core REST** path on the
        connection's My Domain and return the parsed JSON body.

        The body is returned as-is from ``response.json()`` — usually a JSON
        object (``dict``), but occasionally a top-level JSON list for some core
        REST endpoints.

        This is the generic primitive the data-collector uses to read the
        Salesforce SSOT metadata endpoints
        (``/services/data/{version}/ssot/*`` — data streams, catalogs, schemas,
        ...). The data-collector supplies the path to append; the agent owns
        building the URL from the connection's credentials and authenticating the
        call, so the customer's token never leaves the agent — only the JSON body
        is returned.

        Authentication mirrors :meth:`list_dataspaces`: a short-lived core token
        minted via the client-credentials grant is sent as a Bearer credential.
        SSOT endpoints are core REST on the My Domain authenticated with the
        **core token** — not the Data Cloud query token obtained via the a360
        exchange.

        The core token is minted once and cached process-wide, reused across calls
        and across client instances (:meth:`_get_or_mint_core_token`, YET-2522). If
        a *cached* token is rejected as an expired or revoked session, it is
        evicted, re-minted once, and the GET retried — safe because these are
        idempotent core-REST reads. The retry is bounded at one, and a token minted
        for this very call is never re-minted: a 401 on a fresh token is a real
        authorization failure, not expiry.

        ``path`` must be a relative path beginning with ``/`` (e.g.
        ``/services/data/v62.0/ssot/data-streams``). Values carrying a scheme or
        host (absolute or protocol-relative URLs), or embedded CR/LF, are
        rejected so the minted token is only ever sent to the connection's own
        My Domain. Rejection is based on the parsed URL structure, so a query
        string that merely embeds a URL (e.g. a pagination cursor) is allowed.

        ``timeout`` optionally overrides the READ bound on the Salesforce GET
        (default ``_SSOT_REQUEST_TIMEOUT_DEFAULT_SECONDS``, 30s); it is coerced and
        clamped by :func:`_resolve_ssot_timeout`, whose two branches have OPPOSITE
        consequences: a non-``int``/``bool``/non-positive value DEGRADES to the
        30s default, while a value above the agent's ceiling is CLAMPED DOWN to
        that ceiling (300s) rather than degrading to 30. The override covers
        **only** the read bound on each GET — the connect phase stays pinned at
        the discovery bound (see the tuple ``timeout`` in :meth:`_ssot_request`),
        and the client-credentials token mint keeps its own 30s bound — so a caller
        sizing a transport deadman must budget ``30 + timeout``, not ``timeout``
        (YET-2440). The cached-token retry (YET-2522) preserves that ceiling rather
        than doubling it: the retry GET's read bound is ``timeout`` minus the first
        GET's elapsed time, so both reads together never exceed one ``timeout``,
        and the single re-mint is the ``30`` term already in the budget.

        Raises ``ValueError`` for an unsafe ``path``; ``SsotGetError`` (a
        ``RuntimeError`` subclass carrying ``code NNN``) on a non-200 response and a
        plain ``RuntimeError`` carrying ``HTTP NNN`` on a non-JSON 200 response, with
        the response body redacted before it is surfaced.
        """
        validate_relative_rest_path(path)
        request_timeout = _resolve_ssot_timeout(timeout)
        return self._ssot_get_one(path, request_timeout)

    def _ssot_get_one(self, path: str, request_timeout: int) -> dict | list:
        """One authenticated SSOT GET on its OWN session, with the cached-token
        single retry — the extracted core of :meth:`ssot_get`.

        Assumes ``path`` is already validated and ``request_timeout`` already
        resolved (the two public entry points — :meth:`ssot_get` and
        :meth:`ssot_get_offset_pages` — do that once before calling this). A fresh
        ``_CapturingSession`` per call is deliberate: it is what lets
        :meth:`ssot_get_offset_pages` fan this out across worker threads without the
        last-write-wins ``last_exchange_*`` capture fields bleeding between concurrent
        pages. The process-wide token cache is still shared and lock-guarded, so
        concurrent first calls still mint exactly once (YET-2522).

        Raises :class:`SsotGetError` (with ``status_code``/``error_code``) on a
        non-200, and a plain ``RuntimeError`` on a non-JSON 200."""
        split = urllib.parse.urlsplit(path)
        # Query-string values (pagination cursors, filters) may be sensitive —
        # logs and error messages only ever carry the path component.
        log_path = split.path
        has_query = bool(split.query)

        domain = self._credentials.domain
        session = _CapturingSession()

        access_token, from_cache = self._get_or_mint_core_token(session)

        logger.info(
            "Salesforce Data Cloud: SSOT GET "
            f"(domain={domain}, path={log_path}, has_query={has_query}, "
            f"client_id={self._credentials.client_id[:8]}...)",
            extra={
                "ssot_path": log_path,
                "ssot_has_query": has_query,
                "ssot_timeout": request_timeout,
                "ssot_core_token_cached": from_cache,
            },
        )

        started_at = time.monotonic()
        response = self._ssot_request(session, path, access_token, request_timeout)

        # A cached token can expire or be revoked mid-flight, discoverable only from
        # the response. Retry only when the token CAME FROM THE CACHE: on a token
        # minted moments ago a 401 is a real authorization failure (revoked
        # connected app, missing permission), and re-minting for it would double the
        # mint volume in exactly the situation this cache exists to relieve. One
        # retry only. The retry's read bound is what's left of ``timeout`` after the
        # first GET, so the two reads together stay within one ``timeout`` and the
        # DC's ``30 + timeout`` transport deadman is preserved (YET-2440/YET-2522).
        if from_cache and _is_expired_session(response):
            logger.info(
                "Salesforce Data Cloud: cached core token rejected, re-minting once",
                extra={"ssot_path": log_path, "ssot_core_token_cached": True},
            )
            self._invalidate_core_token(access_token)
            retry_timeout = _retry_read_timeout(
                request_timeout, time.monotonic() - started_at
            )
            access_token, _ = self._get_or_mint_core_token(session)
            response = self._ssot_request(session, path, access_token, retry_timeout)
            # If the freshly minted token is rejected too, don't leave a token the
            # process has already seen as INVALID_SESSION sitting in the cache — evict
            # it so the next call re-mints cleanly rather than wasting a GET on it.
            if _is_expired_session(response):
                self._invalidate_core_token(access_token)

        if response.status_code != 200:
            body = _redact_body(session.last_exchange_body)
            status = session.last_exchange_status
            # A 404 is the expected, benign response from orgs that lack the SSOT
            # feature behind the requested path (e.g. Data Governance tags on orgs
            # without the license, YET-1998). It still raises `code 404` below so
            # the data-collector can branch on status and skip silently, but it
            # must NOT warn — orgs without the feature would otherwise spam a
            # warning every collection cycle. Genuinely unexpected non-200s
            # (auth, rate limits, 5xx, ...) still warn. Key the demotion off the
            # same captured `status` reported in `extra` so the log level always
            # matches the status we surface.
            log = logger.debug if status == 404 else logger.warning
            log(
                "Salesforce Data Cloud: SSOT GET failed",
                extra={
                    "ssot_path": log_path,
                    "ssot_has_query": has_query,
                    "exchange_status_code": status,
                    "exchange_error_type": _classify_exchange_status(status),
                    "exchange_response_body": body,
                },
            )
            detail = f" (Salesforce response: {body})" if body else ""
            raise SsotGetError(
                f"Salesforce Data Cloud SSOT GET {log_path} failed with code "
                f"{response.status_code}{detail}",
                status_code=response.status_code,
                error_code=_parse_ssot_error_code(body),
            )

        try:
            return response.json()
        except ValueError as e:
            body = _redact_body(session.last_exchange_body)
            raise RuntimeError(
                f"Salesforce Data Cloud SSOT GET {log_path}: non-JSON response "
                f"(HTTP {response.status_code}, Salesforce response: {body})"
            ) from e

    def _ssot_get_one_with_retry(self, path: str, request_timeout: int) -> dict | list:
        """:meth:`_ssot_get_one` with the same 2-attempt TRANSIENT resilience the
        data-collector's sequential page path gets from ``_get_tag_page_with_retry`` —
        kept within ONE ``request_timeout`` envelope so a batched wave's transport
        worst case stays one page's ``30 + timeout`` (both reads share the budget, as
        the cached-token retry already does).

        Only transient failures are retried: a quota error (never — it must stop the
        batch) and a deterministic client error (4xx other than 429 — a 404 "no rows"
        answer, a 401/403 permission failure — won't recover on a second try) are
        raised straight through. 5xx, connection drops, read timeouts and non-JSON
        bodies get one more attempt on the remaining budget."""
        started = time.monotonic()
        try:
            return self._ssot_get_one(path, request_timeout)
        except (
            Exception
        ) as exc:  # noqa: BLE001 — reclassified below, re-raised if not transient
            if _is_ssot_quota_error(exc) or (
                isinstance(exc, SsotGetError)
                and exc.status_code is not None
                and 400 <= exc.status_code < 500
            ):
                raise
            retry_timeout = _retry_read_timeout(
                request_timeout, time.monotonic() - started
            )
            return self._ssot_get_one(path, retry_timeout)

    @staticmethod
    def _offset_page_error_entry(exc: Exception) -> dict:
        """Structured per-page error entry (never a raw body): status/code come from
        :class:`SsotGetError` when available.

        The message is URL-query-redacted before it leaves the agent. A
        :class:`SsotGetError` message is already path-only (no query), but a raw
        transport exception (``requests`` ``ConnectionError``/``Timeout``) embeds the
        full request URL including the query string — offset/limit and any
        ``?dataspace=`` filter — which must not ride out to the DC in the envelope."""
        status = exc.status_code if isinstance(exc, SsotGetError) else None
        error_code = exc.error_code if isinstance(exc, SsotGetError) else None
        return {
            "error": _redact_url_query(str(exc))[:_SSOT_OFFSET_ERROR_MAX_CHARS],
            "error_type": _classify_exchange_status(status),
            "error_code": error_code,
            "status_code": status,
        }

    def ssot_get_offset_pages(
        self,
        path: str,
        limit: int,
        start_offset: int,
        page_count: int,
        timeout: int | None = None,
    ) -> dict:
        """Fetch ``page_count`` CONSECUTIVE offset pages of one ``/ssot`` endpoint
        CONCURRENTLY and return per-page results/errors in a single agent operation.

        This is the batched counterpart of :meth:`ssot_get`, added so the
        data-collector's governance-tag offset walk can collect an agent connection's
        pages in parallel instead of one DC->agent round trip per page (the agent
        clamped that walk to one worker because the DC-side ``AgentClient`` records
        commands into a shared list — this op moves the fan-out agent-side, where the
        token cache is already thread-safe, YET-2522). Because all pages run at once,
        the whole op's wall time is ~one page's, so the DC's per-op transport deadman
        is independent of ``page_count``.

        TEMPLATED range, NOT an arbitrary path list: the agent builds every URL from
        ONE validated base ``path`` plus integers —
        ``{path}?...&limit=<limit>&offset=<start_offset + i*limit>`` for i in
        ``[0, page_count)``. So the fan-out width and each URL are structural, not
        caller-forgeable, and ``validate_relative_rest_path`` runs once. ``path`` must
        be relative and must NOT already carry ``limit``/``offset`` (the agent owns
        those). ``limit`` is clamped to ``[1, 200]`` and ``page_count`` to
        ``[1, _SSOT_OFFSET_PAGES_MAX]`` — the agent's OWN safety bounds on request
        amplification against the org's shared API quota, independent of any DC clamp.

        Each page runs on its own session with the two-attempt transient resilience of
        :meth:`_ssot_get_one_with_retry`. Return shape — string keys (JSON transit
        coerces int keys), and deliberately NOT a top-level ``all_results`` /
        ``description`` (``BaseDbProxyClient.process_result`` special-cases those)::

            {"pages": {"0": {"result": <body>},
                       "1": {"error": "...", "error_type": "auth_failed",
                             "error_code": "...", "status_code": 401},
                       "2": {"skipped_quota": true}}}

        One page failing NEVER fails the op — the DC maps each entry back to a page or
        a reconstructed exception. A per-page org-quota error (429 /
        ``REQUEST_LIMIT_EXCEEDED``) is not retried and sets a stop flag so pages not
        yet started come back as ``skipped_quota`` rather than piling more requests
        onto an exhausted org.

        NOTE (SSRF): each GET runs on a worker thread but does NOT route through
        ``HttpProxyClient``/``safety_policy`` — ``_ssot_get_one`` builds the URL from
        the connection's own credentials, not caller input, so the thread-local
        URL-safety policy does not apply here. If this is ever changed to route
        through ``HttpProxyClient``, that policy MUST be re-entered on each worker
        thread (see ``apollo/integrations/http/url_safety.py``)."""
        validate_relative_rest_path(path)

        if (
            not isinstance(page_count, int)
            or isinstance(page_count, bool)
            or page_count < 1
        ):
            raise ValueError(
                f"ssot_get_offset_pages: page_count must be a positive int, got {page_count!r}"
            )
        if page_count > _SSOT_OFFSET_PAGES_MAX:
            logger.warning(
                "Salesforce Data Cloud: ssot_get_offset_pages page_count exceeds the "
                "agent cap, clamping",
                extra={"requested": page_count, "resolved": _SSOT_OFFSET_PAGES_MAX},
            )
            page_count = _SSOT_OFFSET_PAGES_MAX

        if not isinstance(limit, int) or isinstance(limit, bool):
            raise ValueError(
                f"ssot_get_offset_pages: limit must be an int, got {limit!r}"
            )
        clamped_limit = max(
            _SSOT_OFFSET_PAGE_LIMIT_MIN, min(limit, _SSOT_OFFSET_PAGE_LIMIT_MAX)
        )
        if clamped_limit != limit:
            logger.warning(
                "Salesforce Data Cloud: ssot_get_offset_pages limit out of range, clamping",
                extra={"requested": limit, "resolved": clamped_limit},
            )
        limit = clamped_limit

        if (
            not isinstance(start_offset, int)
            or isinstance(start_offset, bool)
            or start_offset < 0
        ):
            raise ValueError(
                f"ssot_get_offset_pages: start_offset must be a non-negative int, "
                f"got {start_offset!r}"
            )

        request_timeout = _resolve_ssot_timeout(timeout)

        split = urllib.parse.urlsplit(path)
        existing = urllib.parse.parse_qs(split.query)
        if "limit" in existing or "offset" in existing:
            raise ValueError(
                "ssot_get_offset_pages: base path must not carry limit/offset — the "
                "agent appends them per page"
            )
        page_paths = [
            _build_offset_path(split, limit, start_offset + i * limit)
            for i in range(page_count)
        ]

        logger.info(
            "Salesforce Data Cloud: SSOT batched offset GET "
            f"(path={split.path}, limit={limit}, start_offset={start_offset}, "
            f"page_count={page_count})",
            extra={
                "ssot_path": split.path,
                "ssot_batch_limit": limit,
                "ssot_batch_start_offset": start_offset,
                "ssot_batch_page_count": page_count,
                "ssot_timeout": request_timeout,
            },
        )

        # A quota sighting stops pages not yet started (see the flag check in the
        # worker); pages already in flight run to completion — bounded by page_count,
        # which equals max concurrency, so at most page_count requests reach the org.
        quota_stop = threading.Event()
        # Distinct string keys per index; each worker writes exactly its own, so the
        # plain dict needs no lock under the GIL.
        pages: dict[str, dict] = {}

        def fetch(index: int, page_path: str) -> None:
            if quota_stop.is_set():
                pages[str(index)] = {"skipped_quota": True}
                return
            try:
                pages[str(index)] = {
                    "result": self._ssot_get_one_with_retry(page_path, request_timeout)
                }
            except (
                Exception
            ) as exc:  # noqa: BLE001 — captured per-page, never fails the op
                if _is_ssot_quota_error(exc):
                    quota_stop.set()
                pages[str(index)] = self._offset_page_error_entry(exc)

        with ThreadPoolExecutor(max_workers=page_count) as pool:
            futures = [pool.submit(fetch, i, p) for i, p in enumerate(page_paths)]
            for future in as_completed(futures):
                # ``fetch`` catches per-page errors itself; a raise here would be an
                # unexpected bug (not a Salesforce error), so let it fail the op.
                future.result()

        return {"pages": pages}

    def _serialize_table(self, table: GenieTable) -> dict:
        fields: list[Field] = table.fields
        return {
            "name": table.name,
            "display_name": table.display_name,
            "category": table.category,
            "fields": [
                {
                    "name": field.name,
                    "displayName": field.display_name,
                    "type": field.type,
                }
                for field in fields
            ],
        }
