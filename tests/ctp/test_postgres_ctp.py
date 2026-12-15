# tests/ctp/test_postgres_ctp.py
import os
import sys
import types
from unittest import TestCase
from unittest.mock import MagicMock, patch

from apollo.credentials.schema import validate
from apollo.integrations.ctp.defaults.postgres import (
    POSTGRES_CREDENTIALS_SCHEMA,
    POSTGRES_DEFAULT_CTP,
)
from apollo.integrations.ctp.errors import CtpPipelineError
from apollo.integrations.ctp.pipeline import CtpPipeline
from apollo.integrations.ctp.registry import CtpRegistry
from apollo.integrations.ctp.transforms.resolve_azure_managed_identity_token import (
    AZURE_OSSRDBMS_SCOPE,
)


class TestPostgresCtp(TestCase):
    def test_registered(self):
        self.assertIsNotNone(CtpRegistry.get("postgres"))

    def test_resolve_flat_postgres_credentials_applies_ctp(self):
        result = CtpPipeline().execute(
            POSTGRES_DEFAULT_CTP,
            {
                "host": "db.example.com",
                "port": 5432,
                "database": "mydb",
                "user": "admin",
                "password": "secret",
            },
        )
        self.assertEqual("db.example.com", result["host"])
        self.assertEqual("mydb", result["dbname"])
        self.assertNotIn("sslmode", result)
        self.assertNotIn("sslrootcert", result)

    def test_resolve_flat_postgres_with_explicit_ssl_mode(self):
        result = CtpPipeline().execute(
            POSTGRES_DEFAULT_CTP,
            {
                "host": "db.example.com",
                "port": 5432,
                "database": "mydb",
                "user": "admin",
                "password": "secret",
                "ssl_mode": "verify-full",
            },
        )
        self.assertEqual("verify-full", result["sslmode"])

    def test_resolve_flat_postgres_with_ssl_ca_data(self):
        result = CtpPipeline().execute(
            POSTGRES_DEFAULT_CTP,
            {
                "host": "db.example.com",
                "port": 5432,
                "database": "mydb",
                "user": "admin",
                "password": "secret",
                "ssl_options": {
                    "ca_data": "-----BEGIN CERTIFICATE-----\nFAKE\n-----END CERTIFICATE-----"
                },
            },
        )
        path = result["sslrootcert"]
        self.assertTrue(os.path.exists(path))
        self.assertEqual("require", result["sslmode"])
        os.unlink(path)


# ── Azure managed identity auth (YET-4055) ────────────────────────────────────

_FAKE_TOKEN = "fake-entra-access-token"
_FAKE_CLIENT_ID = "00000000-1111-2222-3333-444444444444"

# What data-collector sends: no password.
_MI_CONNECT_ARGS = {
    "host": "fake-server.postgres.database.azure.com",
    "port": 5432,
    "dbname": "fakedb",
    "user": "fake-identity-role",
    "auth_type": "azure_managed_identity",
}

_PASSWORD_CONNECT_ARGS = {
    "host": "db.example.com",
    "port": 5432,
    "dbname": "mydb",
    "user": "admin",
    "password": "secret",
}


class TestPostgresAzureManagedIdentityCtp(TestCase):
    def setUp(self):
        # A stand-in azure.identity module: mcd-agent[postgres] installs no Azure SDK (it is
        # cloud-azure's), and these tests run there too (slim-extras).
        self.mock_cls = MagicMock()
        fake = types.ModuleType("azure.identity")
        fake.ManagedIdentityCredential = self.mock_cls  # type: ignore[attr-defined]
        patcher = patch.dict(sys.modules, {"azure.identity": fake})
        patcher.start()
        self.addCleanup(patcher.stop)
        self.credential = self.mock_cls.return_value.__enter__.return_value
        self.credential.get_token.return_value = MagicMock(token=_FAKE_TOKEN)

    def _resolve(self, connect_args):
        return CtpRegistry.resolve("postgres", {"connect_args": connect_args})[
            "connect_args"
        ]

    def test_system_assigned(self):
        result = self._resolve(_MI_CONNECT_ARGS)
        self.mock_cls.assert_called_once_with(client_id=None)
        self.credential.get_token.assert_called_once_with(AZURE_OSSRDBMS_SCOPE)
        self.assertEqual(_FAKE_TOKEN, result["password"])
        self.assertEqual("require", result["sslmode"])
        self.assertEqual("fake-server.postgres.database.azure.com", result["host"])
        self.assertEqual(5432, result["port"])
        self.assertEqual("fakedb", result["dbname"])
        self.assertEqual("fake-identity-role", result["user"])
        self.assertEqual(1, result["keepalives"])
        # Auth-only inputs are not passed to psycopg2.
        for key in ("auth_type", "client_id"):
            self.assertNotIn(key, result)

    def test_user_assigned(self):
        result = self._resolve({**_MI_CONNECT_ARGS, "client_id": _FAKE_CLIENT_ID})
        self.mock_cls.assert_called_once_with(client_id=_FAKE_CLIENT_ID)
        self.assertEqual(_FAKE_TOKEN, result["password"])
        self.assertNotIn("client_id", result)

    def test_non_azure_host_gets_no_token(self):
        with self.assertRaises(CtpPipelineError):
            self._resolve({**_MI_CONNECT_ARGS, "host": "evil.example.com"})
        self.mock_cls.assert_not_called()

    def test_new_token_on_every_connect(self):
        self._resolve(_MI_CONNECT_ARGS)
        self._resolve(_MI_CONNECT_ARGS)
        self.assertEqual(2, self.credential.get_token.call_count)

    def test_token_ignores_a_static_password(self):
        result = self._resolve({**_MI_CONNECT_ARGS, "password": "stale"})
        self.assertEqual(_FAKE_TOKEN, result["password"])

    def test_sslmode_forced_to_require(self):
        for ssl_mode in ("disable", "allow", "prefer", "require"):
            result = self._resolve({**_MI_CONNECT_ARGS, "ssl_mode": ssl_mode})
            self.assertEqual("require", result["sslmode"], ssl_mode)

    def test_sslmode_keeps_certificate_verification(self):
        # verify-ca / verify-full are stricter than require: not downgraded.
        for ssl_mode in ("verify-ca", "verify-full"):
            result = self._resolve({**_MI_CONNECT_ARGS, "ssl_mode": ssl_mode})
            self.assertEqual(ssl_mode, result["sslmode"])

    def test_sslmode_forced_with_ssl_ca_data(self):
        temp_files: list[str] = []
        result = CtpRegistry.resolve(
            "postgres",
            {
                "connect_args": {**_MI_CONNECT_ARGS, "ssl_mode": "disable"},
                "ssl_options": {
                    "ca_data": "-----BEGIN CERTIFICATE-----\nFAKE\n-----END CERTIFICATE-----"
                },
            },
            temp_files=temp_files,
        )["connect_args"]
        for path in temp_files:
            os.unlink(path)
        self.assertEqual("require", result["sslmode"])
        self.assertIn("sslrootcert", result)

    def test_token_failure_fails_clearly_without_leaking(self):
        self.credential.get_token.side_effect = RuntimeError(f"boom {_FAKE_TOKEN}")
        with self.assertRaises(CtpPipelineError) as ctx:
            self._resolve({**_MI_CONNECT_ARGS, "client_id": _FAKE_CLIENT_ID})
        self.assertIn("managed identity", str(ctx.exception))
        self.assertNotIn(_FAKE_TOKEN, str(ctx.exception))

    def test_password_path_unchanged(self):
        for extra in ({}, {"auth_type": None}, {"auth_type": ""}):
            result = self._resolve({**_PASSWORD_CONNECT_ARGS, **extra})
            self.assertEqual("secret", result["password"])
            self.assertNotIn("sslmode", result)
        self.mock_cls.assert_not_called()

    def test_password_path_ssl_mode_unchanged(self):
        result = self._resolve({**_PASSWORD_CONNECT_ARGS, "ssl_mode": "disable"})
        self.assertEqual("disable", result["sslmode"])
        self.mock_cls.assert_not_called()


class TestPostgresCredentialsSchema(TestCase):
    def _errors(self, connect_args):
        return validate(POSTGRES_CREDENTIALS_SCHEMA, {"connect_args": connect_args})

    def test_password_auth_requires_password(self):
        self.assertEqual({}, self._errors(_PASSWORD_CONNECT_ARGS))
        no_password = {
            k: v for k, v in _PASSWORD_CONNECT_ARGS.items() if k != "password"
        }
        self.assertIn("password", str(self._errors(no_password)))
        self.assertIn(
            "password", str(self._errors({**_PASSWORD_CONNECT_ARGS, "password": ""}))
        )

    def test_missing_password_error_shape(self):
        # Pins the oneof_schema error a password connection without a password gets
        # (the same shape as Redshift): one entry per auth mode, the password variant
        # naming the missing password. Flattening the schema would change it.
        no_password = {
            k: v for k, v in _PASSWORD_CONNECT_ARGS.items() if k != "password"
        }
        self.assertEqual(
            {
                "connect_args": [
                    "none or more than one rule validate",
                    {
                        "oneof definition 0": [{"password": ["required field"]}],
                        "oneof definition 1": [{"auth_type": ["required field"]}],
                    },
                ]
            },
            self._errors(no_password),
        )

    def test_password_auth_with_null_or_other_auth_type(self):
        for auth_type in (None, "", "password"):
            self.assertEqual(
                {},
                self._errors({**_PASSWORD_CONNECT_ARGS, "auth_type": auth_type}),
                auth_type,
            )

    def test_managed_identity_needs_no_password(self):
        self.assertEqual({}, self._errors(_MI_CONNECT_ARGS))

    def test_managed_identity_tolerates_stray_password(self):
        self.assertEqual({}, self._errors({**_MI_CONNECT_ARGS, "password": "stale"}))

    def test_managed_identity_client_id(self):
        for client_id in (_FAKE_CLIENT_ID, _FAKE_CLIENT_ID.upper(), "", None):
            self.assertEqual(
                {}, self._errors({**_MI_CONNECT_ARGS, "client_id": client_id})
            )
        for client_id in ("not-a-guid", _FAKE_CLIENT_ID + "0", 12345):
            errors = self._errors({**_MI_CONNECT_ARGS, "client_id": client_id})
            self.assertIn("client_id", str(errors), client_id)

    def test_managed_identity_still_requires_connection_fields(self):
        for key in ("host", "port", "dbname", "user"):
            args = {k: v for k, v in _MI_CONNECT_ARGS.items() if k != key}
            self.assertTrue(self._errors(args), key)
