import datetime
from typing import List, Any, Optional
from unittest import TestCase
from unittest.mock import Mock, call, patch

from apollo.agent.agent import Agent
from apollo.common.agent.constants import (
    ATTRIBUTE_NAME_ERROR,
    ATTRIBUTE_NAME_RESULT,
)
from apollo.agent.logging_utils import LoggingUtils
from apollo.credentials.schema import get_credentials_schema, validate
from apollo.integrations.ctp.registry import CtpRegistry
from apollo.integrations.db.fabric_proxy_client import MsFabricProxyClient

_HOST = "myworkspace.datawarehouse.fabric.microsoft.com"
_PORT = 1433
_SERVER = f"tcp:{_HOST},{_PORT}"
_DATABASE = "mydb"
_CLIENT_ID = "my-client-id"
_CLIENT_SECRET = "my-client-secret"
_TENANT_ID = "my-tenant-id"

# Flat credentials using the `host` alias — CTP transforms these into _CONNECT_ARGS_DICT.
_FLAT_CREDS = {
    "host": _HOST,
    "database": _DATABASE,
    "client_id": _CLIENT_ID,
    "client_secret": _CLIENT_SECRET,
    "tenant_id": _TENANT_ID,
}

# Self-hosted connect_args in the shape the public docs show.
_DOCUMENTED_CONNECT_ARGS = {
    "server": _HOST,
    "port": str(_PORT),
    "database": _DATABASE,
    "tenant_id": _TENANT_ID,
    "client_id": _CLIENT_ID,
    "client_secret": _CLIENT_SECRET,
}

# What the DC's Fabric plugin sends to the agent (server + port, port None when unset).
_DC_CONNECT_ARGS = {
    "server": _HOST,
    "port": None,
    "database": _DATABASE,
    "client_id": _CLIENT_ID,
    "tenant_id": _TENANT_ID,
    "client_secret": _CLIENT_SECRET,
}

# ODBC connect_args dict produced by CTP (used for direct proxy client tests). Key order
# matters only because the expected string below is literal: it follows the field map,
# where Fabric's Encrypt/TrustServerCertificate override entries the shared base map
# already declares, and a dict update keeps a key in its original position.
_CONNECT_ARGS_DICT = {
    "DRIVER": "{ODBC Driver 17 for SQL Server}",
    "SERVER": _SERVER,
    "UID": f"{_CLIENT_ID}@{_TENANT_ID}",
    "PWD": _CLIENT_SECRET,
    "Encrypt": "yes",
    "TrustServerCertificate": "no",
    "DATABASE": _DATABASE,
    "Authentication": "ActiveDirectoryServicePrincipal",
}

# ODBC connection string produced by MsFabricProxyClient from _CONNECT_ARGS_DICT.
_EXPECTED_ODBC_STRING = (
    f"DRIVER={{ODBC Driver 17 for SQL Server}};"
    f"SERVER={_SERVER};"
    f"UID={_CLIENT_ID}@{_TENANT_ID};"
    f"PWD={_CLIENT_SECRET};"
    f"Encrypt=yes;"
    f"TrustServerCertificate=no;"
    f"DATABASE={_DATABASE};"
    f"Authentication=ActiveDirectoryServicePrincipal"
)


class MsFabricProxyClientTests(TestCase):
    def setUp(self) -> None:
        self._agent = Agent(LoggingUtils())
        self._mock_connection = Mock()
        self._mock_cursor = Mock()
        self._mock_connection.cursor.return_value = self._mock_cursor
        self.maxDiff = None

    @patch("pyodbc.connect")
    def test_connect_args_dict_produces_odbc_string(self, mock_connect):
        """connect_args as CTP-produced ODBC dict → serialized string passed to pyodbc.connect."""
        mock_connect.return_value = self._mock_connection
        MsFabricProxyClient(
            credentials={"connect_args": _CONNECT_ARGS_DICT},
            platform="test",
        )
        mock_connect.assert_called_once_with(_EXPECTED_ODBC_STRING, timeout=15)

    def test_connect_args_string_raises(self):
        """connect_args as a string is not accepted — must be a dict."""
        with self.assertRaises(ValueError):
            MsFabricProxyClient(
                credentials={"connect_args": _EXPECTED_ODBC_STRING},
                platform="test",
            )

    @patch("pyodbc.connect")
    def test_login_timeout_from_connect_args(self, mock_connect):
        """login_timeout in connect_args overrides the default and is not serialized to the ODBC string."""
        mock_connect.return_value = self._mock_connection
        MsFabricProxyClient(
            credentials={"connect_args": {**_CONNECT_ARGS_DICT, "login_timeout": 30}},
            platform="test",
        )
        mock_connect.assert_called_once_with(_EXPECTED_ODBC_STRING, timeout=30)

    @patch("pyodbc.connect")
    def test_query_timeout_from_connect_args(self, mock_connect):
        """query_timeout_in_seconds in connect_args overrides the default and is not serialized to the ODBC string."""
        mock_connect.return_value = self._mock_connection
        client = MsFabricProxyClient(
            credentials={
                "connect_args": {**_CONNECT_ARGS_DICT, "query_timeout_in_seconds": 120},
            },
            platform="test",
        )
        self.assertEqual(120, client.wrapped_client.timeout)
        self.assertNotIn("query_timeout_in_seconds", mock_connect.call_args[0][0])

    def test_missing_connect_args_raises(self):
        """Missing connect_args raises ValueError."""
        with self.assertRaises(ValueError):
            MsFabricProxyClient(credentials={}, platform="test")

    def test_none_credentials_raises(self):
        """None credentials raises ValueError."""
        with self.assertRaises(ValueError):
            MsFabricProxyClient(credentials=None, platform="test")

    @patch("pyodbc.connect")
    def test_invalid_connect_args_type_raises(self, mock_connect):
        """connect_args of unexpected type raises ValueError."""
        mock_connect.return_value = self._mock_connection
        with self.assertRaises(ValueError):
            MsFabricProxyClient(credentials={"connect_args": 12345}, platform="test")

    @patch("pyodbc.connect")
    def test_connect_failure_propagates(self, mock_connect):
        """pyodbc.OperationalError raised during connect propagates to the caller."""
        import pyodbc as _pyodbc

        mock_connect.side_effect = _pyodbc.OperationalError("connection refused")
        with self.assertRaises(_pyodbc.OperationalError):
            MsFabricProxyClient(
                credentials={"connect_args": _CONNECT_ARGS_DICT},
                platform="test",
            )

    @patch("pyodbc.connect")
    def test_query_via_agent(self, mock_connect):
        """End-to-end query through the Agent using flat credentials (CTP applied automatically)."""
        query = "SELECT name, value FROM dbo.table"
        expected_data = [["foo", 1], ["bar", 2]]
        expected_description = [
            ["name", str.__class__, None, None, None, None, None],
            ["value", int.__class__, None, None, None, None, None],
        ]
        self._test_run_query(
            mock_connect, query, None, expected_data, expected_description
        )

    def _test_run_query(
        self,
        mock_connect: Mock,
        query: str,
        query_args: Optional[List[Any]],
        data: List,
        description: List,
    ):
        operation_dict = {
            "trace_id": "1234",
            "skip_cache": True,
            "commands": [
                {"method": "cursor", "store": "_cursor"},
                {
                    "target": "_cursor",
                    "method": "execute",
                    "args": [query, query_args],
                },
                {"target": "_cursor", "method": "fetchall", "store": "tmp_1"},
                {"target": "_cursor", "method": "description", "store": "tmp_2"},
                {"target": "_cursor", "method": "rowcount", "store": "tmp_3"},
                {
                    "target": "__utils",
                    "method": "build_dict",
                    "kwargs": {
                        "all_results": {"__reference__": "tmp_1"},
                        "description": {"__reference__": "tmp_2"},
                        "rowcount": {"__reference__": "tmp_3"},
                    },
                },
            ],
        }
        mock_connect.return_value = self._mock_connection
        self._mock_cursor.fetchall.return_value = data
        # description and rowcount are pyodbc attributes, not callables — set directly
        self._mock_cursor.description = description
        self._mock_cursor.rowcount = len(data)

        response = self._agent.execute_operation(
            "microsoft-fabric",
            "run_query",
            operation_dict,
            {"connect_args": _FLAT_CREDS},
        )

        self.assertIsNone(response.result.get(ATTRIBUTE_NAME_ERROR))
        self.assertIn(ATTRIBUTE_NAME_RESULT, response.result)
        result = response.result[ATTRIBUTE_NAME_RESULT]

        mock_connect.assert_called_with(_EXPECTED_ODBC_STRING, timeout=15)
        self._mock_cursor.execute.assert_has_calls([call(query, query_args)])
        self.assertEqual(data, result["all_results"])


class MsFabricCtpRoundTripTests(TestCase):
    """Verify the CTP pipeline produces the expected ODBC dict from flat credentials."""

    def test_ctp_registered(self):
        self.assertIsNotNone(CtpRegistry.get("microsoft-fabric"))

    def test_ctp_resolves_flat_credentials(self):
        resolved = CtpRegistry.resolve("microsoft-fabric", _FLAT_CREDS)
        connect_args = resolved["connect_args"]

        self.assertEqual("{ODBC Driver 17 for SQL Server}", connect_args["DRIVER"])
        self.assertEqual(_SERVER, connect_args["SERVER"])
        self.assertEqual(_DATABASE, connect_args["DATABASE"])
        self.assertEqual(
            "ActiveDirectoryServicePrincipal", connect_args["Authentication"]
        )
        self.assertEqual(f"{_CLIENT_ID}@{_TENANT_ID}", connect_args["UID"])
        self.assertEqual(_CLIENT_SECRET, connect_args["PWD"])
        self.assertEqual("yes", connect_args["Encrypt"])
        self.assertEqual("no", connect_args["TrustServerCertificate"])

    @patch("pyodbc.connect")
    def test_ctp_to_proxy_client_end_to_end(self, mock_connect):
        """Flat credentials → CTP → proxy client → correct pyodbc call."""
        mock_connection = Mock()
        mock_connect.return_value = mock_connection

        resolved = CtpRegistry.resolve("microsoft-fabric", _FLAT_CREDS)
        MsFabricProxyClient(credentials=resolved, platform="test")

        mock_connect.assert_called_once_with(_EXPECTED_ODBC_STRING, timeout=15)

    def test_ctp_resolves_custom_port(self):
        """A non-default port is included in the SERVER field."""
        creds = {**_FLAT_CREDS, "port": 1234}
        resolved = CtpRegistry.resolve("microsoft-fabric", creds)
        self.assertEqual(f"tcp:{_HOST},1234", resolved["connect_args"]["SERVER"])

    def test_ctp_resolves_documented_server_key(self):
        """Self-hosted credentials use `server`, as the docs show."""
        creds = {"connect_args": {**_DOCUMENTED_CONNECT_ARGS, "port": "1434"}}
        resolved = CtpRegistry.resolve("microsoft-fabric", creds)
        self.assertEqual(f"tcp:{_HOST},1434", resolved["connect_args"]["SERVER"])

    def test_ctp_resolves_dc_payload_with_none_port(self):
        resolved = CtpRegistry.resolve(
            "microsoft-fabric", {"connect_args": {**_DC_CONNECT_ARGS}}
        )
        self.assertEqual(_SERVER, resolved["connect_args"]["SERVER"])

    def test_ctp_empty_server_falls_back_to_host(self):
        creds = {**_FLAT_CREDS, "server": ""}
        resolved = CtpRegistry.resolve("microsoft-fabric", creds)
        self.assertEqual(_SERVER, resolved["connect_args"]["SERVER"])

    def test_ctp_prefers_server_over_host(self):
        creds = {**_FLAT_CREDS, "server": _HOST, "host": "other.example.com"}
        resolved = CtpRegistry.resolve("microsoft-fabric", creds)
        self.assertEqual(_SERVER, resolved["connect_args"]["SERVER"])

    def test_ctp_resolves_db_name_alias(self):
        """db_name is accepted as an alias for database."""
        creds = {**_FLAT_CREDS, "db_name": _DATABASE}
        creds.pop("database")
        resolved = CtpRegistry.resolve("microsoft-fabric", creds)
        self.assertEqual(_DATABASE, resolved["connect_args"]["DATABASE"])


class MsFabricCredentialsSchemaTests(TestCase):
    def _errors(self, connect_args: dict) -> dict:
        schema = get_credentials_schema("microsoft-fabric")
        return validate(schema, {"connect_args": connect_args})

    def test_documented_server_key_is_valid(self):
        self.assertEqual({}, self._errors(_DOCUMENTED_CONNECT_ARGS))

    def test_host_key_is_valid(self):
        connect_args = {**_DOCUMENTED_CONNECT_ARGS, "host": _HOST}
        connect_args.pop("server")
        self.assertEqual({}, self._errors(connect_args))

    def test_both_keys_are_valid(self):
        connect_args = {**_DOCUMENTED_CONNECT_ARGS, "host": _HOST}
        self.assertEqual({}, self._errors(connect_args))

    def test_missing_server_and_host_is_rejected(self):
        connect_args = {**_DOCUMENTED_CONNECT_ARGS}
        connect_args.pop("server")
        errors = self._errors(connect_args)
        self.assertNotEqual({}, errors)
        # anyof nests errors per branch; the customer must still see `server` named.
        self.assertIn("'server': ['required field']", str(errors))

    def test_empty_server_with_host_is_rejected(self):
        connect_args = {**_DOCUMENTED_CONNECT_ARGS, "server": "", "host": _HOST}
        self.assertNotEqual({}, self._errors(connect_args))

    def test_null_server_with_host_is_rejected(self):
        connect_args = {**_DOCUMENTED_CONNECT_ARGS, "server": None, "host": _HOST}
        self.assertNotEqual({}, self._errors(connect_args))


class MsFabricDatetimeoffsetTests(TestCase):
    def test_handle_datetimeoffset(self):
        # 2025-12-10T12:32:10.000019+01:00 represented as binary
        datetimeoffset_as_binary = (
            b"\xe9\x07\x0c\x00\n\x00\x0c\x00 \x00\n\x008J\x00\x00\x01\x00\x00\x00"
        )

        expected_datetime = datetime.datetime(
            year=2025,
            month=12,
            day=10,
            hour=12,
            minute=32,
            second=10,
            microsecond=19,
            tzinfo=datetime.timezone(datetime.timedelta(hours=1, minutes=0)),
        )

        result = MsFabricProxyClient._handle_datetimeoffset(datetimeoffset_as_binary)
        self.assertEqual(expected_datetime, result)
