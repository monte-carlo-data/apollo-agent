from unittest import TestCase
from unittest.mock import create_autospec, patch

from requests import Response

from apollo.agent.agent import Agent
from apollo.agent.logging_utils import LoggingUtils
from apollo.agent.proxy_client_factory import (
    _CLIENT_FACTORY_MAPPING,
    ProxyClientFactory,
)
from apollo.common.agent.constants import ATTRIBUTE_NAME_RESULT
from apollo.integrations.azure_data_factory.adf_proxy_client import (
    ARM_SCOPE,
    AzureDataFactoryProxyClient,
)

_MSAL_SP = (
    "apollo.integrations.azure_data_factory.adf_proxy_client.msal."
    "ConfidentialClientApplication"
)

_CREDS = {
    "tenant_id": "tid",
    "client_id": "cid",
    "client_secret": "csec",
    "subscription_id": "sub id",
    "resource_group_name": "rg",
    "factory_name": "adf",
}
_BASE = (
    "https://management.azure.com/subscriptions/sub%20id/resourceGroups/rg"
    "/providers/Microsoft.DataFactory/factories/adf"
)
_BACKSLASH_URL = "https://evil.example.com\\@management.azure.com/subscriptions/x"
_OUTSIDE_FACTORY_URL = (
    "https://management.azure.com/subscriptions/other/resourceGroups/rg"
    "/providers/Microsoft.Storage/storageAccounts/a/listKeys?api-version=2023-01-01"
)


def _operation(url: str) -> dict:
    return {
        "trace_id": "1234",
        "commands": [
            {
                "method": "do_request",
                "kwargs": {"url": url, "http_method": "GET"},
            }
        ],
    }


class TestAzureDataFactoryProxyClient(TestCase):
    def setUp(self) -> None:
        ProxyClientFactory._clients_cache.clear()
        self._agent = Agent(LoggingUtils())

    def _run(self, url: str, credentials: dict = _CREDS):
        mock_response = create_autospec(Response)
        mock_response.status_code = 200
        mock_response.json.return_value = {"ok": True}
        # Real bytes: do_request's empty-body check reads response.content.
        mock_response.content = b'{"ok": true}'
        with patch("requests.request", return_value=mock_response) as mock_request:
            response = self._agent.execute_operation(
                connection_type="azure-data-factory",
                operation_name="do_request",
                operation_dict=_operation(url),
                credentials=credentials,
            )
        return mock_request, response

    def test_factory_mapping(self):
        client = _CLIENT_FACTORY_MAPPING["azure-data-factory"](
            {"connect_args": _CREDS}, platform="AZURE"
        )
        self.assertIsInstance(client, AzureDataFactoryProxyClient)

    def test_missing_fields_rejected_without_values(self):
        creds = {
            k: v
            for k, v in _CREDS.items()
            if k not in ("factory_name", "client_secret")
        }
        with self.assertRaises(ValueError) as ctx:
            AzureDataFactoryProxyClient(credentials={"connect_args": creds})
        self.assertIn("client_secret", str(ctx.exception))
        self.assertIn("factory_name", str(ctx.exception))
        self.assertNotIn("tid", str(ctx.exception))

    @patch(_MSAL_SP)
    def test_relative_path_joined_onto_factory_url(self, mock_app_cls):
        mock_app_cls.return_value.acquire_token_for_client.return_value = {
            "access_token": "arm-tok"
        }
        mock_request, response = self._run("pipelines?api-version=2018-06-01")
        mock_request.assert_called_with(
            "GET",
            f"{_BASE}/pipelines?api-version=2018-06-01",
            headers={"Authorization": "Bearer arm-tok"},
        )
        self.assertEqual({"ok": True}, response.result.get(ATTRIBUTE_NAME_RESULT))
        mock_app_cls.assert_called_once_with(
            client_id="cid",
            client_credential="csec",
            authority="https://login.microsoftonline.com/tid",
        )
        mock_app_cls.return_value.acquire_token_for_client.assert_called_once_with(
            scopes=[ARM_SCOPE]
        )

    @patch(_MSAL_SP)
    def test_leading_slash_tolerated(self, mock_app_cls):
        mock_app_cls.return_value.acquire_token_for_client.return_value = {
            "access_token": "t"
        }
        mock_request, _ = self._run("/datasets/ds?api-version=2018-06-01")
        self.assertEqual(
            f"{_BASE}/datasets/ds?api-version=2018-06-01", mock_request.call_args[0][1]
        )

    @patch(_MSAL_SP)
    def test_absolute_next_link_allowed(self, mock_app_cls):
        mock_app_cls.return_value.acquire_token_for_client.return_value = {
            "access_token": "t"
        }
        next_link = f"{_BASE}/pipelines?api-version=2018-06-01&$skiptoken=abc"
        mock_request, _ = self._run(next_link)
        self.assertEqual(next_link, mock_request.call_args[0][1])
        self.assertEqual(
            "Bearer t", mock_request.call_args[1]["headers"]["Authorization"]
        )

    @patch(_MSAL_SP)
    def test_foreign_host_rejected(self, mock_app_cls):
        for url in (
            "https://evil.example.com/x?sig=secret",
            "http://management.azure.com/x?sig=secret",
            "https://management.azure.com:8443/x",
            "//evil.example.com/x",
            _BACKSLASH_URL,
            _OUTSIDE_FACTORY_URL,
        ):
            with self.subTest(url=url):
                mock_request, response = self._run(url)
                mock_request.assert_not_called()
                self.assertNotIn(ATTRIBUTE_NAME_RESULT, response.result)
                self.assertNotIn("secret", str(response.result))
        mock_app_cls.return_value.acquire_token_for_client.assert_not_called()

    @patch(_MSAL_SP)
    def test_next_link_case_insensitive_under_factory_allowed(self, mock_app_cls):
        mock_app_cls.return_value.acquire_token_for_client.return_value = {
            "access_token": "t"
        }
        next_link = (
            _BASE.replace("resourceGroups", "resourcegroups")
            + "/pipelines?api-version=2018-06-01&$skiptoken=abc"
        )
        mock_request, _ = self._run(next_link)
        self.assertEqual(next_link, mock_request.call_args[0][1])
        self.assertEqual(
            "Bearer t", mock_request.call_args[1]["headers"]["Authorization"]
        )

    @patch(_MSAL_SP)
    def test_next_link_with_parenthesized_resource_group_allowed(self, mock_app_cls):
        # Azure allows "(" and ")" in resource group names; ARM may echo them raw or encoded.
        mock_app_cls.return_value.acquire_token_for_client.return_value = {
            "access_token": "t"
        }
        creds = {**_CREDS, "resource_group_name": "rg(prod)"}
        for rg in ("rg(prod)", "rg%28prod%29"):
            with self.subTest(rg=rg):
                next_link = (
                    _BASE.replace("/rg/", f"/{rg}/")
                    + "/pipelines?api-version=2018-06-01&$skiptoken=abc"
                )
                mock_request, _ = self._run(next_link, {"connect_args": creds})
                self.assertEqual(next_link, mock_request.call_args[0][1])
                self.assertEqual(
                    "Bearer t", mock_request.call_args[1]["headers"]["Authorization"]
                )

    @patch(_MSAL_SP)
    def test_auth_header_only_inside_factory(self, mock_app_cls):
        mock_app = mock_app_cls.return_value
        mock_app.acquire_token_for_client.return_value = {"access_token": "t"}
        client = AzureDataFactoryProxyClient(credentials={"connect_args": _CREDS})
        for url in (
            "https://evil.example.com/x",
            _BACKSLASH_URL,
            _OUTSIDE_FACTORY_URL,
        ):
            with self.subTest(url=url):
                headers: dict = {}
                client._attach_auth_header(headers, url)
                self.assertEqual({}, headers)
        mock_app.acquire_token_for_client.assert_not_called()
        headers = {}
        client._attach_auth_header(headers, f"{_BASE}/pipelines?api-version=2018-06-01")
        self.assertEqual({"Authorization": "Bearer t"}, headers)

    @patch("apollo.integrations.http.http_proxy_client.safety_policy")
    @patch(_MSAL_SP)
    def test_download_bytes_never_sends_token_outside_factory(
        self, mock_app_cls, _mock_safety
    ):
        mock_app = mock_app_cls.return_value
        mock_app.acquire_token_for_client.return_value = {"access_token": "t"}
        client = AzureDataFactoryProxyClient(credentials={"connect_args": _CREDS})
        for url in (_BACKSLASH_URL, _OUTSIDE_FACTORY_URL):
            with self.subTest(url=url):
                mock_response = create_autospec(Response)
                mock_response.status_code = 200
                mock_response.iter_content.return_value = [b"x"]
                with patch("requests.get", return_value=mock_response) as mock_get:
                    try:
                        client.download_bytes(url, no_auth=False)
                    except Exception:  # raising before sending is also acceptable
                        pass
                for call in mock_get.call_args_list:
                    self.assertNotIn("Authorization", call[1].get("headers", {}))
        mock_app.acquire_token_for_client.assert_not_called()

    @patch(_MSAL_SP)
    def test_dot_segments_rejected(self, mock_app_cls):
        for url in (
            "../../providers/Microsoft.Storage/storageAccounts",
            "pipelines/../../../x",
            "/%2e%2e/x",
            f"{_BASE}/../../x",
        ):
            with self.subTest(url=url):
                mock_request, response = self._run(url)
                mock_request.assert_not_called()
                self.assertNotIn(ATTRIBUTE_NAME_RESULT, response.result)
        mock_app_cls.return_value.acquire_token_for_client.assert_not_called()

    @patch(_MSAL_SP)
    def test_token_acquired_per_request_with_one_app(self, mock_app_cls):
        mock_app = mock_app_cls.return_value
        mock_app.acquire_token_for_client.return_value = {"access_token": "t"}
        client = AzureDataFactoryProxyClient(credentials={"connect_args": _CREDS})
        mock_response = create_autospec(Response)
        mock_response.status_code = 200
        mock_response.json.return_value = {}
        # Real bytes: do_request's empty-body check reads response.content.
        mock_response.content = b"{}"
        with patch("requests.request", return_value=mock_response):
            client.do_request("pipelines", http_method="GET")
            client.do_request("datasets", http_method="GET")
        self.assertEqual(2, mock_app.acquire_token_for_client.call_count)
        mock_app_cls.assert_called_once()

    @patch(_MSAL_SP)
    def test_msal_error_surfaces_without_request(self, mock_app_cls):
        mock_app_cls.return_value.acquire_token_for_client.return_value = {
            "error": "invalid_client",
            "error_description": "bad secret",
        }
        mock_request, response = self._run("pipelines")
        mock_request.assert_not_called()
        self.assertIn("invalid_client", str(response.result))


class TestAzureDataFactoryFactoryMatches(TestCase):
    def setUp(self) -> None:
        ProxyClientFactory._clients_cache.clear()
        self._agent = Agent(LoggingUtils())

    def _matches(self, **kwargs: str):
        with patch(_MSAL_SP) as mock_app_cls, patch("requests.request") as mock_request:
            response = self._agent.execute_operation(
                connection_type="azure-data-factory",
                operation_name="factory_matches",
                operation_dict={
                    "trace_id": "1234",
                    "commands": [{"method": "factory_matches", "kwargs": kwargs}],
                },
                credentials=_CREDS,
            )
        # The check never reaches Azure.
        mock_app_cls.assert_not_called()
        mock_request.assert_not_called()
        return response.result.get(ATTRIBUTE_NAME_RESULT)

    def test_configured_factory_matches_ignoring_case(self):
        self.assertEqual(
            {"matches": True},
            self._matches(
                subscription_id="SUB ID", resource_group_name="RG", factory_name="Adf"
            ),
        )

    def test_other_factory_does_not_match(self):
        for kwargs in (
            dict(subscription_id="other", resource_group_name="rg", factory_name="adf"),
            dict(
                subscription_id="sub id",
                resource_group_name="other",
                factory_name="adf",
            ),
            dict(
                subscription_id="sub id", resource_group_name="rg", factory_name="other"
            ),
        ):
            with self.subTest(**kwargs):
                self.assertEqual({"matches": False}, self._matches(**kwargs))
