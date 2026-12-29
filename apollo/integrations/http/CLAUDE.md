# HTTP — Generic HTTP Proxy Client and SSRF Guard

Generic HTTP client infrastructure used by HTTP-based integrations, plus a
server-side request forgery (SSRF) guard that blocks requests to cloud metadata
services, RFC 1918 ranges (where not expected), and other sensitive targets.

## Key files

- **`http_proxy_client.py`** — `HttpProxyClient`: generic HTTP proxy client with
  `do_request`, `download_bytes`, and `download_to_storage` methods used by all
  HTTP-based integrations.
- **`url_safety.py`** — SSRF guard: a `urllib3` connection hook plus the
  `safety_policy` context manager that activates it per-thread. Also the shared
  checks every enforcement point uses (`preflight_host`, `is_blocked_ip`,
  `iter_connectable_ips`).
- **`relative_path.py`** — `validate_relative_rest_path` and `has_dot_segment`: the
  shared check that a caller-supplied REST `path` is relative, host-free and has
  no `.`/`..` segments. Used by the Snowflake, Salesforce Data Cloud and Azure
  Data Factory clients.
- **`httpx_safety.py`** — the same guard for `httpx` clients (`httpx` doesn't use
  `urllib3`): `SafeNetworkBackend` (httpcore network backend) and
  `harden_async_client`. Used by the MCP client.
- **`httplib2_client.py`** — `build_authorized_http`: builds the `httplib2.Http`
  passed to `googleapiclient.discovery.build(http=...)`, with a raised gzip
  decompression ratio and an explicit timeout. Not covered by the SSRF guard —
  httplib2 does not use `urllib3`.
- **`informatica_proxy_client.py`** — `InformaticaProxyClient`: `HttpProxyClient`
  subclass for Informatica Intelligent Data Management Cloud.
- **`mulesoft_proxy_client.py`** — `MuleSoftProxyClient`: `HttpProxyClient`
  subclass for MuleSoft Anypoint.

## Error logging

`do_request` logs a 404 response at INFO without a traceback, and
`should_log_exception` keeps the agent's operation-level logs quiet too: some
callers (e.g. dbt Cloud artifact lookups) expect missing resources. The error is
still returned to the caller. Other statuses log at ERROR. A subclass where a 404
is a real error overrides `should_log_exception`; that one hook drives all
three log lines. Clients that wrap an `HttpProxyClient` instead of subclassing
it keep their own hook. Download paths raise without an `HTTPError` cause, so
download 404s stay at ERROR.

## SSRF guard architecture

The guard wraps `urllib3.util.connection.create_connection` **once at module
import time**. The wrapper is transparent by default: if no policy is active on
the current thread, every call passes straight through, so Snowflake, GCS,
Azure, and other SDK-managed connections are completely unaffected.

When a `safety_policy` context manager is active, the wrapper resolves the
destination IP and runs it against the configured block list before allowing
the connection.

### Two tiers

| Tier | Activated by | What it allows |
|---|---|---|
| **Default** | `safe_request(method, url, **kwargs)` | RFC 1918 allowed; metadata service ranges, loopback and unspecified (`0.0.0.0/8`, `::/96`) blocked. HTTP allowed by default; set `MCD_HTTP_REQUIRE_HTTPS=true` to require HTTPS. |
| **Strict** | `safety_policy(url, strict_ip_policy=True, https_only=True)` | Public IPs only + HTTPS required; used for pre-signed URL downloads |

### httpx clients

`httpx_safety.SafeNetworkBackend.connect_tcp` resolves the host, validates each
address with the shared checks and connects only to validated IP literals — the
same loop as the urllib3 hook (try addresses in order; a blocked one raises; a
connect failure falls through). TLS still uses the original hostname: httpcore
passes it to `start_tls` separately. `harden_async_client` installs the backend
on a client httpx already built — default transport and every env-proxy mount —
so httpx keeps its own proxy/TLS handling; with a proxy, the proxy address is
what's checked (same as urllib3). It relies on private httpx/httpcore attributes
(`AsyncClient._transport`/`_mounts`, `AsyncHTTPTransport._pool`,
`AsyncConnectionPool._network_backend`) and raises if a transport doesn't match;
`tests/test_mcp_session.py::TestSsrfGuardWiring` is the canary on upgrades. The
backend records every block in `blocked`, for callers whose HTTP library swallows
connect errors.

### Redirect handling

Every TCP connection attempt goes through `create_connection`, so each redirect
hop is independently checked. There is no need to subclass `requests.Session` or
intercept the redirect chain at a higher level.

### Operator extension points

| Env var | Default | Effect |
|---|---|---|
| `MCD_HTTP_BLOCKED_CIDRS` | _(empty)_ | Comma-separated extra CIDRs to block |
| `MCD_HTTP_REQUIRE_HTTPS` | `false` | Require HTTPS on the default tier |
| `MCD_HTTP_RESTRICTED_RESPONSE_HEADER_PARTS` | _(empty)_ | Comma-separated extra substrings; a response header whose lowercased name contains one is never returned via `do_request(response_headers=...)` |
| `HTTPLIB2_DECODE_LIMIT_RATIO` | `500` | Max gzip amplification for `httplib2_client.py`. Raises httplib2's own 100x default; setting it *below* 500 re-introduces the failures it was raised to fix. Values that would disable the guard (`0`, `inf`, `nan`, negative) are rejected with a warning |

The `MCD_HTTP_*` variables are read once at import time, so changing them
requires a process restart. `HTTPLIB2_DECODE_LIMIT_RATIO` is resolved per client
build (httplib2's own lowercase spelling wins if both are set).

## Call-site guidance

**General HTTP requests** — use `safe_request`:

```python
from apollo.integrations.http.url_safety import safe_request

response = safe_request("GET", "https://api.example.com/data", headers={...})
```

**Strict downloads** (pre-signed URLs received from upstream systems) — enter
`safety_policy` explicitly and disable automatic redirects so each hop is
evaluated:

```python
from apollo.integrations.http.url_safety import safety_policy
import requests

with safety_policy(url, strict_ip_policy=True, https_only=True):
    response = requests.get(url, allow_redirects=False)
```

**Subclasses of `HttpProxyClient`** get the guard automatically — `do_request` already routes through `safe_request`. New request paths that bypass `do_request` (or new clients that don't subclass `HttpProxyClient`) must wrap with `safe_request` explicitly.

**Do not use `requests.request` directly** — the URL-layer scheme and host
pre-flight checks in `safety_policy` will be skipped (the IP-level hook still
fires at connection time, but the earlier URL validation won't run).

## Threading note

The policy is stored in `threading.local`, so it is scoped to the thread that
entered the context manager. If HTTP work is dispatched to a worker thread
(e.g. `ThreadPoolExecutor`, `asyncio.run_in_executor`), re-enter `safety_policy`
on that worker thread — it does not propagate automatically.

## Out of scope

- **`apollo/integrations/db/`** — DB clients speak DB-specific wire protocols
  (TDS, MySQL binary protocol, etc.) with their own connection security model;
  the HTTP SSRF guard does not apply.
- **`apollo/integrations/ctp/transforms/`** — CTP transforms build credentials
  and resolve OAuth tokens before a connection is opened; they intentionally
  do not route through the guard.
- **`httplib2_client.py`** — httplib2 does not use `urllib3`, so requests made
  through the clients it builds never reach the `create_connection` hook. The
  destinations are fixed Google API endpoints, not caller-supplied URLs.
