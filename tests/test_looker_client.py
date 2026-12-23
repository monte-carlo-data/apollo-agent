import datetime
import os
import tempfile
from urllib.parse import parse_qs, urlsplit
from unittest import TestCase
from unittest.mock import patch, create_autospec

import responses
from looker_sdk.error import SDKError

from looker_sdk.sdk.api40.methods import Looker40SDK
from looker_sdk.sdk.api40.models import (
    Dashboard,
    Look,
    LookmlModelExplore,
    LookmlModelExploreFieldset,
    LookmlModelExploreField,
    Category,
)

from apollo.agent.agent import Agent
from apollo.common.agent.constants import (
    ATTRIBUTE_NAME_ERROR,
    ATTRIBUTE_NAME_RESULT,
    ATTRIBUTE_NAME_TYPE,
    ATTRIBUTE_VALUE_TYPE_DATETIME,
    ATTRIBUTE_NAME_DATA,
    ATTRIBUTE_VALUE_TYPE_LOOKER_CATEGORY,
)
from apollo.agent.logging_utils import LoggingUtils
from apollo.integrations.looker.looker_proxy_client import LookerProxyClient


class LookerTests(TestCase):
    def setUp(self) -> None:
        self._agent = Agent(LoggingUtils())
        self._mock_client = create_autospec(Looker40SDK)

    @patch("apollo.integrations.looker.looker_proxy_client.init40")
    def test_all_dashboards(self, mock_looker_init):
        mock_looker_init.return_value = self._mock_client
        dashboards = [
            Dashboard(id="1", title="A"),
            Dashboard(id="2", title="B"),
        ]
        self._mock_client.all_dashboards.return_value = dashboards
        result = self._agent.execute_operation(
            "looker",
            "all_dashboards",
            {
                "trace_id": "1234",
                "skip_cache": True,
                "commands": [{"method": "all_dashboards", "kwargs": {"fields": "id"}}],
            },
            credentials={
                "connect_args": {
                    "base_url": "https://mycompany.looker.com",
                    "client_id": "id",
                    "client_secret": "secret",
                    "ini_file_path": "/fake/looker.ini",
                }
            },
        )
        self.assertIsNone(result.result.get(ATTRIBUTE_NAME_ERROR))

        response = result.result[ATTRIBUTE_NAME_RESULT]
        self.assertEqual([{"id": dashboard.id} for dashboard in dashboards], response)

    @patch("apollo.integrations.looker.looker_proxy_client.init40")
    def test_all_looks(self, mock_looker_init):
        mock_looker_init.return_value = self._mock_client
        looks = [
            Look(id="1", title="A"),
            Look(id="2", title="B"),
        ]
        self._mock_client.all_looks.return_value = looks
        result = self._agent.execute_operation(
            "looker",
            "all_looks",
            {
                "trace_id": "1234",
                "skip_cache": True,
                "commands": [{"method": "all_looks", "kwargs": {"fields": "id"}}],
            },
            credentials={
                "connect_args": {
                    "base_url": "https://mycompany.looker.com",
                    "client_id": "id",
                    "client_secret": "secret",
                    "ini_file_path": "/fake/looker.ini",
                }
            },
        )
        self.assertIsNone(result.result.get(ATTRIBUTE_NAME_ERROR))

        response = result.result[ATTRIBUTE_NAME_RESULT]
        self.assertEqual([{"id": look.id} for look in looks], response)

    @patch("apollo.integrations.looker.looker_proxy_client.init40")
    def test_dashboard(self, mock_looker_init):
        mock_looker_init.return_value = self._mock_client
        dashboard = Dashboard(id="1", title="A", updated_at=datetime.datetime.now())
        self._mock_client.dashboard.return_value = dashboard
        result = self._agent.execute_operation(
            "looker",
            "dashboard",
            {
                "trace_id": "1234",
                "skip_cache": True,
                "commands": [{"method": "dashboard", "args": [dashboard.id]}],
            },
            credentials={
                "connect_args": {
                    "base_url": "https://mycompany.looker.com",
                    "client_id": "id",
                    "client_secret": "secret",
                    "ini_file_path": "/fake/looker.ini",
                }
            },
        )
        self.assertIsNone(result.result.get(ATTRIBUTE_NAME_ERROR))

        response = result.result[ATTRIBUTE_NAME_RESULT]
        self.assertEqual(dashboard.id, response["id"])
        self.assertEqual(dashboard.title, response["title"])
        self.assertEqual(
            {
                ATTRIBUTE_NAME_TYPE: ATTRIBUTE_VALUE_TYPE_DATETIME,
                ATTRIBUTE_NAME_DATA: dashboard.updated_at.isoformat(),
            },
            response["updated_at"],
        )

    @patch("apollo.integrations.looker.looker_proxy_client.init40")
    def test_explore(self, mock_looker_init):
        mock_looker_init.return_value = self._mock_client
        explore = LookmlModelExplore(
            id="1",
            title="A",
            fields=LookmlModelExploreFieldset(
                dimensions=[
                    LookmlModelExploreField(
                        category=Category.dimension, name="test_dimension"
                    )
                ]
            ),
        )
        self._mock_client.lookml_model_explore.return_value = explore
        result = self._agent.execute_operation(
            "looker",
            "dashboard",
            {
                "trace_id": "1234",
                "skip_cache": True,
                "commands": [
                    {
                        "method": "lookml_model_explore",
                        "args": ["look_id", "explore_id"],
                    }
                ],
            },
            credentials={
                "connect_args": {
                    "base_url": "https://mycompany.looker.com",
                    "client_id": "id",
                    "client_secret": "secret",
                    "ini_file_path": "/fake/looker.ini",
                }
            },
        )
        self.assertIsNone(result.result.get(ATTRIBUTE_NAME_ERROR))

        response = result.result[ATTRIBUTE_NAME_RESULT]
        self.assertEqual(explore.id, response["id"])
        self.assertEqual(explore.title, response["title"])
        self.assertEqual(
            {
                ATTRIBUTE_NAME_TYPE: ATTRIBUTE_VALUE_TYPE_LOOKER_CATEGORY,
                ATTRIBUTE_NAME_DATA: explore.fields.dimensions[0].category.name,
            },
            response["fields"]["dimensions"][0]["category"],
        )


_BASE_URL = "https://example.looker.com"
_LOGIN_URL = f"{_BASE_URL}/api/4.0/login"
_CLIENT_ID = "test_client_id"
_CLIENT_SECRET = "test_client_secret"
_TOKEN_RESPONSE = {"access_token": "tok", "token_type": "Bearer", "expires_in": 3600}


class LookerLoginTests(TestCase):
    """
    The connection Test calls login() on the agent. Looker 26.24+ rejects credentials sent in the URL
    query string with a 404, so the login must send them only in the form-encoded body.
    """

    def _client(self) -> LookerProxyClient:
        fd, ini_file_path = tempfile.mkstemp(suffix=".ini")
        with os.fdopen(fd, "w") as ini_file:
            ini_file.write(
                f"[Looker]\nbase_url={_BASE_URL}\nclient_id={_CLIENT_ID}\nclient_secret={_CLIENT_SECRET}\n"
            )
        # the proxy client removes the ini file when it's deleted
        return LookerProxyClient(
            credentials={
                "connect_args": {
                    "ini_file_path": ini_file_path,
                    "client_id": _CLIENT_ID,
                    "client_secret": _CLIENT_SECRET,
                }
            }
        )

    def _assert_single_body_login(self) -> None:
        self.assertEqual(1, len(responses.calls))
        request = responses.calls[0].request
        url = urlsplit(request.url)
        self.assertEqual(_LOGIN_URL, f"{url.scheme}://{url.netloc}{url.path}")
        self.assertEqual("", url.query)
        self.assertEqual(
            "application/x-www-form-urlencoded", request.headers["Content-Type"]
        )
        body = parse_qs(request.body.decode("utf-8"))
        self.assertEqual([_CLIENT_ID], body["client_id"])
        self.assertEqual([_CLIENT_SECRET], body["client_secret"])

    @responses.activate
    def test_login_sends_credentials_only_in_body(self):
        responses.add(responses.POST, _LOGIN_URL, json=_TOKEN_RESPONSE)

        result = self._client().login({"timeout": 5})

        # login() is a remote operation, its result is sent back to the caller: it must not be the token
        self.assertIsNone(result)
        self._assert_single_body_login()
        self.assertEqual(5, responses.calls[0].request.req_kwargs["timeout"])

    @responses.activate
    def test_login_without_transport_options_sends_credentials_only_in_body(self):
        # data-collector sends no transport options to the agent
        responses.add(responses.POST, _LOGIN_URL, json=_TOKEN_RESPONSE)

        self.assertIsNone(self._client().login(None))
        self._assert_single_body_login()

    @responses.activate
    def test_login_raises_when_login_rejected(self):
        responses.add(
            responses.POST, _LOGIN_URL, json={"message": "Not found"}, status=404
        )

        with self.assertRaises(SDKError) as context:
            self._client().login({"timeout": 5})

        self.assertIn("Not found", str(context.exception))
