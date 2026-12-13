"""
Tests for the resolve_azure_managed_identity_token CTP transform.

ManagedIdentityCredential is mocked: no Azure identity endpoint is called.
"""

from unittest import TestCase
from unittest.mock import MagicMock, patch

from azure.core.exceptions import ClientAuthenticationError
from azure.identity import CredentialUnavailableError

from apollo.integrations.ctp.errors import CtpPipelineError
from apollo.integrations.ctp.models import PipelineState, TransformStep
from apollo.integrations.ctp.transforms.registry import TransformRegistry
from apollo.integrations.ctp.transforms.resolve_azure_managed_identity_token import (
    AZURE_OSSRDBMS_SCOPE,
    ResolveAzureManagedIdentityTokenTransform,
)

_MODULE = "apollo.integrations.ctp.transforms.resolve_azure_managed_identity_token"
_FAKE_TOKEN = "fake-entra-access-token"
_FAKE_CLIENT_ID = "00000000-1111-2222-3333-444444444444"


_VALID_HOST = "fake-server.postgres.database.azure.com"
_HOST_INPUT = {"host": "{{ raw.host }}"}


def _make_step(input_=None) -> TransformStep:
    return TransformStep(
        type="resolve_azure_managed_identity_token",
        input=(
            input_
            if input_ is not None
            else {"client_id": "{{ raw.client_id }}", **_HOST_INPUT}
        ),
        output={"password": "azure_mi_token"},
    )


def _run(raw: dict, step: TransformStep | None = None) -> PipelineState:
    state = PipelineState(raw={"host": _VALID_HOST, **raw})
    ResolveAzureManagedIdentityTokenTransform().execute(step or _make_step(), state)
    return state


@patch(f"{_MODULE}.ManagedIdentityCredential")
class TestResolveAzureManagedIdentityTokenTransform(TestCase):
    def _credential(self, mock_cls) -> MagicMock:
        credential = mock_cls.return_value.__enter__.return_value
        credential.get_token.return_value = MagicMock(token=_FAKE_TOKEN)
        return credential

    def test_registered(self, _mock_cls):
        self.assertIsInstance(
            TransformRegistry.get("resolve_azure_managed_identity_token"),
            ResolveAzureManagedIdentityTokenTransform,
        )

    def test_system_assigned(self, mock_cls):
        credential = self._credential(mock_cls)
        state = _run({}, _make_step(_HOST_INPUT))
        mock_cls.assert_called_once_with(client_id=None)
        credential.get_token.assert_called_once_with(AZURE_OSSRDBMS_SCOPE)
        self.assertEqual(_FAKE_TOKEN, state.derived["azure_mi_token"])

    def test_system_assigned_with_null_or_empty_client_id(self, mock_cls):
        self._credential(mock_cls)
        for client_id in (None, "", "  "):
            mock_cls.reset_mock()
            state = _run({"client_id": client_id})
            mock_cls.assert_called_once_with(client_id=None)
            self.assertEqual(_FAKE_TOKEN, state.derived["azure_mi_token"])

    def test_user_assigned(self, mock_cls):
        credential = self._credential(mock_cls)
        state = _run({"client_id": _FAKE_CLIENT_ID})
        mock_cls.assert_called_once_with(client_id=_FAKE_CLIENT_ID)
        credential.get_token.assert_called_once_with(AZURE_OSSRDBMS_SCOPE)
        self.assertEqual(_FAKE_TOKEN, state.derived["azure_mi_token"])

    def test_new_token_on_every_run(self, mock_cls):
        credential = self._credential(mock_cls)
        _run({"client_id": _FAKE_CLIENT_ID})
        _run({"client_id": _FAKE_CLIENT_ID})
        self.assertEqual(2, mock_cls.call_count)
        self.assertEqual(2, credential.get_token.call_count)

    def test_credential_is_closed(self, mock_cls):
        self._credential(mock_cls)
        _run({}, _make_step(_HOST_INPUT))
        mock_cls.return_value.__exit__.assert_called_once()

    def test_invalid_client_id_fails_before_calling_azure(self, mock_cls):
        for client_id in (
            "not-a-guid",
            _FAKE_CLIENT_ID.replace("-", ""),
            "{" + _FAKE_CLIENT_ID + "}",
        ):
            with self.assertRaises(CtpPipelineError) as ctx:
                _run({"client_id": client_id})
            self.assertIn("'client_id' must be a GUID", str(ctx.exception))
        mock_cls.assert_not_called()

    def test_token_failure_does_not_leak(self, mock_cls):
        credential = self._credential(mock_cls)
        for exc in (
            CredentialUnavailableError(
                message=f"no identity {_FAKE_CLIENT_ID} at endpoint, token={_FAKE_TOKEN}"
            ),
            ClientAuthenticationError(message=f"denied token={_FAKE_TOKEN}"),
            RuntimeError(f"boom {_FAKE_TOKEN}"),
        ):
            credential.get_token.side_effect = exc
            with self.assertRaises(CtpPipelineError) as ctx:
                _run({"client_id": _FAKE_CLIENT_ID})
            message = str(ctx.exception)
            self.assertIn(type(exc).__name__, message)
            self.assertIn("managed identity", message)
            self.assertNotIn(_FAKE_TOKEN, message)
            self.assertNotIn(_FAKE_CLIENT_ID, message)
            # Raised from None: no chained cause carrying the message.
            self.assertIsNone(ctx.exception.__cause__)
            self.assertTrue(ctx.exception.__suppress_context__)

    def test_empty_token_fails(self, mock_cls):
        credential = self._credential(mock_cls)
        credential.get_token.return_value = MagicMock(token="")
        with self.assertRaises(CtpPipelineError) as ctx:
            _run({}, _make_step(_HOST_INPUT))
        self.assertIn("token is empty", str(ctx.exception))

    def test_unknown_input_key_rejected(self, mock_cls):
        with self.assertRaises(CtpPipelineError):
            _run({}, _make_step({**_HOST_INPUT, "tenant_id": "x"}))
        mock_cls.assert_not_called()

    def test_password_output_required(self, mock_cls):
        step = TransformStep(
            type="resolve_azure_managed_identity_token",
            input=dict(_HOST_INPUT),
            output={},
        )
        with self.assertRaises(CtpPipelineError):
            ResolveAzureManagedIdentityTokenTransform().execute(
                step, PipelineState(raw={"host": _VALID_HOST})
            )
        mock_cls.assert_not_called()

    def test_accepted_hosts(self, mock_cls):
        self._credential(mock_cls)
        for host in (
            "fake-server.postgres.database.azure.com",
            "FAKE-Server.Postgres.Database.Azure.com",
            "fake-server.postgres.database.azure.com.",
            "fake.private.postgres.database.azure.com",
            "fake-server.postgres.database.chinacloudapi.cn",
            "fake-server.postgres.database.usgovcloudapi.net",
        ):
            mock_cls.reset_mock()
            state = _run({"host": host}, _make_step(_HOST_INPUT))
            self.assertEqual(_FAKE_TOKEN, state.derived["azure_mi_token"], host)
            mock_cls.assert_called_once_with(client_id=None)

    def test_rejected_hosts_never_reach_azure(self, mock_cls):
        self._credential(mock_cls)
        for host in (
            "evil.example.com",
            "postgres.database.azure.com",
            "evil.example.com,fake-server.postgres.database.azure.com",
            "fake-server.postgres.database.azure.com,evil.example.com",
            "fake-server.postgres.database.azure.com.evil.example.com",
            "evilpostgres.database.azure.com",
            "10.0.0.4",
            "fake server.postgres.database.azure.com",
            "/var/run/postgresql",
            "",
        ):
            with self.assertRaises(CtpPipelineError, msg=host) as ctx:
                _run({"host": host}, _make_step(_HOST_INPUT))
            message = str(ctx.exception)
            self.assertIn(
                "'host' must be an Azure Database for PostgreSQL server name",
                message,
                host,
            )
            # The value is not echoed (the bare suffix is in the message's own list).
            if host and host != "postgres.database.azure.com":
                self.assertNotIn(host, message)
        mock_cls.assert_not_called()

    def test_host_input_required(self, mock_cls):
        self._credential(mock_cls)
        with self.assertRaises(CtpPipelineError):
            _run({}, _make_step({"client_id": "{{ raw.client_id }}"}))
        mock_cls.assert_not_called()
