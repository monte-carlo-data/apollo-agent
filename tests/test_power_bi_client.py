from contextlib import nullcontext
from unittest import TestCase
from unittest.mock import MagicMock, create_autospec, patch

from requests import Response
from requests.structures import CaseInsensitiveDict

from apollo.agent.agent import Agent
from apollo.agent.logging_utils import LoggingUtils
from apollo.agent.proxy_client_factory import ProxyClientFactory
from apollo.common.agent.constants import (
    ATTRIBUTE_NAME_RESULT,
)
from apollo.integrations.powerbi.msal_auth import FABRIC_SCOPE, POWERBI_SCOPE
from apollo.integrations.powerbi.powerbi_proxy_client import PowerBiProxyClient

_MSAL_SP = "apollo.integrations.powerbi.msal_auth.msal.ConfidentialClientApplication"
_MSAL_PU = "apollo.integrations.powerbi.msal_auth.msal.PublicClientApplication"

# Legacy pre-shaped path: MSAL token already minted by the DC, delivered via connect_args.
_PRESHAPED_CREDENTIALS = {
    "connect_args": {
        "token": "test-bearer-token",
        "auth_type": "Bearer",
    }
}
# Raw-creds path (the normal agent path): the agent mints the token, scoped by request host.
_SP_CREDENTIALS = {
    "auth_mode": "service_principal",
    "client_id": "cid",
    "tenant_id": "tid",
    "client_secret": "csec",
}
_PU_CREDENTIALS = {
    "auth_mode": "primary_user",
    "client_id": "cid",
    "tenant_id": "tid",
    "username": "user@example.com",
    "password": "userpass",
}

_POWERBI_URL = "https://api.powerbi.com/v1.0/myorg/admin/dataflows"
_FABRIC_URL = "https://api.fabric.microsoft.com/v1/workspaces"
_OTHER_URL = "https://example.com/path"


def _operation(url: str, **extra_kwargs) -> dict:
    kwargs = {
        "url": url,
        "http_method": "GET",
        "payload": {},
        "additional_headers": {"Content-Type": "application/json"},
    }
    kwargs.update(extra_kwargs)
    return {
        "trace_id": "1234",
        "commands": [
            {
                "method": "do_request",
                "kwargs": kwargs,
            }
        ],
    }


class TestPowerBiClient(TestCase):
    def setUp(self) -> None:
        # The factory caches clients (and their token providers) by credential hash; clear it so
        # each test mints against its own MSAL mock rather than a provider warmed by a prior test.
        ProxyClientFactory._clients_cache.clear()
        self._agent = Agent(LoggingUtils())

    def _run(self, url: str, credentials: dict):
        mock_response = create_autospec(Response)
        mock_response.content = b'{"ok": true}'
        mock_response.json.return_value = {"ok": True}
        with patch("requests.request", return_value=mock_response) as mock_request:
            response = self._agent.execute_operation(
                connection_type="power-bi",
                operation_name="do_request",
                operation_dict=_operation(url),
                credentials=credentials,
            )
        return mock_request, response

    def _assert_ok(self, response):
        self.assertTrue(ATTRIBUTE_NAME_RESULT in response.result)
        self.assertEqual({"ok": True}, response.result.get(ATTRIBUTE_NAME_RESULT))

    # ── Legacy pre-shaped token: Power BI-scoped, served only for api.powerbi.com ──

    def test_preshaped_token_attached_for_powerbi_host(self):
        mock_request, response = self._run(_POWERBI_URL, _PRESHAPED_CREDENTIALS)
        mock_request.assert_called_with(
            "GET",
            _POWERBI_URL,
            headers={
                "Authorization": "Bearer test-bearer-token",
                "Content-Type": "application/json",
            },
        )
        self._assert_ok(response)

    def test_preshaped_token_not_attached_for_other_host(self):
        mock_request, _ = self._run(_OTHER_URL, _PRESHAPED_CREDENTIALS)
        mock_request.assert_called_with(
            "GET",
            _OTHER_URL,
            headers={"Content-Type": "application/json"},
        )

    # ── Host normalization: port and case must still resolve to the Power BI host ──

    def test_powerbi_host_with_port_still_scoped(self):
        # The explicit default port still maps to api.powerbi.com.
        url = "https://api.powerbi.com:443/v1.0/myorg/admin/dataflows"
        mock_request, response = self._run(url, _PRESHAPED_CREDENTIALS)
        mock_request.assert_called_with(
            "GET",
            url,
            headers={
                "Authorization": "Bearer test-bearer-token",
                "Content-Type": "application/json",
            },
        )
        self._assert_ok(response)

    def test_powerbi_host_uppercase_still_scoped(self):
        # The host prefix match is case-insensitive.
        url = "https://API.PowerBI.com/v1.0/myorg/admin/dataflows"
        mock_request, response = self._run(url, _PRESHAPED_CREDENTIALS)
        mock_request.assert_called_with(
            "GET",
            url,
            headers={
                "Authorization": "Bearer test-bearer-token",
                "Content-Type": "application/json",
            },
        )
        self._assert_ok(response)

    # ── Malformed raw creds surface a clear error, not a silent 500 ──

    def test_missing_client_secret_surfaces_clear_error(self):
        # service_principal with no client_secret: the lazy mint inside _attach_auth_header
        # must raise MsalAuthError, which surfaces as an agent error naming the missing
        # field — and no HTTP request is ever made.
        bad_creds = {
            "auth_mode": "service_principal",
            "client_id": "cid",
            "tenant_id": "tid",
        }
        mock_response = create_autospec(Response)
        with patch("requests.request", return_value=mock_response) as mock_request:
            response = self._agent.execute_operation(
                connection_type="power-bi",
                operation_name="do_request",
                operation_dict=_operation(_POWERBI_URL),
                credentials=bad_creds,
            )
        mock_request.assert_not_called()
        self.assertNotIn(ATTRIBUTE_NAME_RESULT, response.result)
        self.assertIn("client_secret", str(response.result))

    # ── Raw creds, service principal: scope chosen by host ─────────────────────

    @patch(_MSAL_SP)
    def test_service_principal_powerbi_host_gets_powerbi_scope(self, mock_app_cls):
        mock_app = mock_app_cls.return_value
        mock_app.acquire_token_for_client.return_value = {"access_token": "pbi-tok"}

        mock_request, response = self._run(_POWERBI_URL, _SP_CREDENTIALS)

        mock_app.acquire_token_for_client.assert_called_once_with(
            scopes=[POWERBI_SCOPE]
        )
        mock_request.assert_called_with(
            "GET",
            _POWERBI_URL,
            headers={
                "Authorization": "Bearer pbi-tok",
                "Content-Type": "application/json",
            },
        )
        self._assert_ok(response)

    @patch(_MSAL_SP)
    def test_service_principal_fabric_host_gets_fabric_scope(self, mock_app_cls):
        mock_app = mock_app_cls.return_value
        mock_app.acquire_token_for_client.return_value = {"access_token": "fab-tok"}

        mock_request, response = self._run(_FABRIC_URL, _SP_CREDENTIALS)

        mock_app.acquire_token_for_client.assert_called_once_with(scopes=[FABRIC_SCOPE])
        mock_request.assert_called_with(
            "GET",
            _FABRIC_URL,
            headers={
                "Authorization": "Bearer fab-tok",
                "Content-Type": "application/json",
            },
        )
        self._assert_ok(response)

    @patch(_MSAL_SP)
    def test_service_principal_other_host_gets_no_token(self, mock_app_cls):
        mock_app = mock_app_cls.return_value
        mock_app.acquire_token_for_client.return_value = {"access_token": "unused"}

        mock_request, _ = self._run(_OTHER_URL, _SP_CREDENTIALS)

        # Unmapped host → no scope → no minting and no Authorization header.
        mock_app.acquire_token_for_client.assert_not_called()
        mock_request.assert_called_with(
            "GET",
            _OTHER_URL,
            headers={"Content-Type": "application/json"},
        )

    # ── Raw creds, primary user: scope chosen by host ─────────────────────────

    @patch(_MSAL_PU)
    def test_primary_user_fabric_host_gets_fabric_scope(self, mock_app_cls):
        mock_app = mock_app_cls.return_value
        mock_app.get_accounts.return_value = []
        mock_app.acquire_token_by_username_password.return_value = {
            "access_token": "fab-pu-tok"
        }

        mock_request, response = self._run(_FABRIC_URL, _PU_CREDENTIALS)

        mock_app.acquire_token_by_username_password.assert_called_once_with(
            username="user@example.com", password="userpass", scopes=[FABRIC_SCOPE]
        )
        mock_request.assert_called_with(
            "GET",
            _FABRIC_URL,
            headers={
                "Authorization": "Bearer fab-pu-tok",
                "Content-Type": "application/json",
            },
        )
        self._assert_ok(response)

    @patch(_MSAL_PU)
    def test_primary_user_powerbi_host_gets_powerbi_scope(self, mock_app_cls):
        mock_app = mock_app_cls.return_value
        mock_app.get_accounts.return_value = []
        mock_app.acquire_token_by_username_password.return_value = {
            "access_token": "pbi-pu-tok"
        }

        mock_request, response = self._run(_POWERBI_URL, _PU_CREDENTIALS)

        mock_app.acquire_token_by_username_password.assert_called_once_with(
            username="user@example.com", password="userpass", scopes=[POWERBI_SCOPE]
        )
        mock_request.assert_called_with(
            "GET",
            _POWERBI_URL,
            headers={
                "Authorization": "Bearer pbi-pu-tok",
                "Content-Type": "application/json",
            },
        )
        self._assert_ok(response)

    def test_powerbi_do_request_response_headers_and_empty_body(self):
        # Power BI's POST .../datasets/{id}/refreshes answers 202 with an empty
        # body and names the new refresh in the Location header. response_headers
        # must reach do_request through the agent's verbatim kwargs pass-through,
        # and the empty body must come back as None rather than raise.
        location = "https://api.powerbi.com/v1.0/myorg/datasets/abc/refreshes/123"
        mock_response = create_autospec(Response)
        mock_response.status_code = 202
        mock_response.content = b""
        mock_response.headers = CaseInsensitiveDict({"Location": location})
        with patch("requests.request", return_value=mock_response):
            response = self._agent.execute_operation(
                connection_type="power-bi",
                operation_name="do_request",
                operation_dict=_operation(
                    _POWERBI_URL,
                    http_method="POST",
                    response_headers=["Location"],
                ),
                credentials=_PRESHAPED_CREDENTIALS,
            )
        self.assertEqual(
            {"body": None, "headers": {"Location": location}},
            response.result.get(ATTRIBUTE_NAME_RESULT),
        )
        mock_response.json.assert_not_called()


_DIRECT_CREDS = {"connect_args": _SP_CREDENTIALS}

# Some fool urlparse into reporting the trusted host; others pass the prefix,
# so only the backslash check rejects them.
_BACKSLASH_URLS = [
    "https://evil.example.com\\@api.powerbi.com/v1.0/myorg/groups",
    "https://evil.example.com\\@api.fabric.microsoft.com/v1/workspaces",
    "https://api.powerbi.com/v1.0\\@evil.example.com/x",
    "https://api.fabric.microsoft.com:443/\\x",
]

_UNTRUSTED_URLS = _BACKSLASH_URLS + [
    "https://api.powerbi.com@evil.example.com/v1.0/myorg",
    "https://api.powerbi.com.evil.example.com/v1.0/myorg",
    "http://api.powerbi.com/v1.0/myorg",
    "https://api.powerbi.com",
    "https://api.powerbi.com:8443/v1.0/myorg",
    "https://evil.example.com/v1.0/myorg",
]

_TRUSTED_URLS = [
    ("https://api.powerbi.com/v1.0/myorg/groups", POWERBI_SCOPE),
    ("https://api.fabric.microsoft.com/v1/workspaces", FABRIC_SCOPE),
    ("HTTPS://API.PowerBI.com/v1.0/myorg/groups", POWERBI_SCOPE),
    ("https://api.powerbi.com:443/v1.0/myorg/groups", POWERBI_SCOPE),
]


def _ok_response() -> MagicMock:
    resp = MagicMock()
    resp.status_code = 200
    resp.json.return_value = {}
    resp.iter_content.return_value = iter([b"data"])
    return resp


class TestPowerBiProxyClientAuthHeader(TestCase):
    """Direct client tests: the auth decision for do_request and download_bytes."""

    def _do_request(self, url: str) -> tuple[dict, MagicMock]:
        with patch(
            "apollo.integrations.http.http_proxy_client.safe_request",
            return_value=_ok_response(),
        ) as mock_request, patch(
            "apollo.integrations.powerbi.msal_auth.acquire_token", return_value="tok"
        ) as mock_acquire:
            PowerBiProxyClient(_DIRECT_CREDS).do_request(url, http_method="GET")
        return mock_request.call_args.kwargs["headers"], mock_acquire

    def _download_bytes(self, url: str) -> tuple[dict, MagicMock]:
        # safety_policy is bypassed so the test pins the auth decision alone.
        with patch(
            "apollo.integrations.http.http_proxy_client.safety_policy",
            lambda *_a, **_k: nullcontext(),
        ), patch("requests.get", return_value=_ok_response()) as mock_get, patch(
            "apollo.integrations.powerbi.msal_auth.acquire_token", return_value="tok"
        ) as mock_acquire:
            PowerBiProxyClient(_DIRECT_CREDS).download_bytes(url, no_auth=False)
        return mock_get.call_args.kwargs["headers"], mock_acquire

    def _assert_no_token(self, headers: dict, mock_acquire: MagicMock) -> None:
        self.assertNotIn("Authorization", headers)
        mock_acquire.assert_not_called()

    def _assert_token(self, headers: dict, mock_acquire: MagicMock, scope: str) -> None:
        self.assertEqual("Bearer tok", headers.get("Authorization"))
        self.assertEqual([scope], mock_acquire.call_args.kwargs["scopes"])

    def test_do_request_untrusted_url_gets_no_token(self):
        for url in _UNTRUSTED_URLS:
            with self.subTest(url=url):
                self._assert_no_token(*self._do_request(url))

    def test_download_bytes_backslash_url_gets_no_token(self):
        for url in _BACKSLASH_URLS:
            with self.subTest(url=url):
                self._assert_no_token(*self._download_bytes(url))

    def test_do_request_trusted_url_gets_scoped_token(self):
        for url, scope in _TRUSTED_URLS:
            with self.subTest(url=url):
                self._assert_token(*self._do_request(url), scope)

    def test_download_bytes_trusted_url_gets_scoped_token(self):
        for url, scope in _TRUSTED_URLS:
            with self.subTest(url=url):
                self._assert_token(*self._download_bytes(url), scope)
