# tests/ctp/test_transforms.py
import time
import traceback
from unittest import TestCase

import requests

from apollo.integrations.ctp.errors import CtpPipelineError
from apollo.integrations.ctp.transforms.registry import TransformRegistry


class TestTransformRegistry(TestCase):
    def test_unknown_type_raises(self):
        with self.assertRaises(CtpPipelineError) as ctx:
            TransformRegistry.get("not_a_real_type")
        self.assertIn("not_a_real_type", str(ctx.exception))

    def test_tmp_file_write_registered(self):
        transform = TransformRegistry.get("tmp_file_write")
        self.assertIsNotNone(transform)


import os
from apollo.integrations.ctp.models import PipelineState, TransformStep
from apollo.integrations.ctp.transforms.tmp_file_write import TmpFileWriteTransform


class TestTmpFileWriteTransform(TestCase):
    def _make_step(self, contents_template, when=None, file_suffix=".pem"):
        return TransformStep(
            type="tmp_file_write",
            input={
                "contents": contents_template,
                "file_suffix": file_suffix,
                "mode": "0600",
            },
            output={"path": "ssl_ca_path"},
            when=when,
        )

    def test_writes_content_to_temp_file(self):
        state = PipelineState(raw={"ca_pem": "CERT_CONTENT"})
        step = self._make_step("{{ raw.ca_pem }}")
        TmpFileWriteTransform().execute(step, state)

        path = state.derived.get("ssl_ca_path")
        self.assertIsNotNone(path)
        self.assertTrue(os.path.exists(path))
        with open(path) as f:
            self.assertEqual("CERT_CONTENT", f.read())
        # Path is recorded for cleanup on client close.
        self.assertEqual([path], state.temp_files)
        os.unlink(path)

    def test_output_key_written_to_derived(self):
        state = PipelineState(raw={"ca_pem": "DATA"})
        step = self._make_step("{{ raw.ca_pem }}")
        TmpFileWriteTransform().execute(step, state)
        self.assertIn("ssl_ca_path", state.derived)
        os.unlink(state.derived["ssl_ca_path"])

    def test_does_not_overwrite_raw(self):
        state = PipelineState(raw={"ca_pem": "DATA"})
        step = self._make_step("{{ raw.ca_pem }}")
        TmpFileWriteTransform().execute(step, state)
        self.assertNotIn("ssl_ca_path", state.raw)
        os.unlink(state.derived["ssl_ca_path"])

    def test_writes_bytes_content_to_temp_file(self):
        pem_bytes = b"-----BEGIN CERTIFICATE-----\nFAKE\n-----END CERTIFICATE-----\n"
        state = PipelineState(raw={"ca_data": pem_bytes})
        step = self._make_step("{{ raw.ca_data }}")
        TmpFileWriteTransform().execute(step, state)

        path = state.derived.get("ssl_ca_path")
        self.assertIsNotNone(path)
        with open(path, "rb") as f:
            self.assertEqual(pem_bytes, f.read())
        os.unlink(path)

    def test_missing_contents_raises(self):
        state = PipelineState(raw={})
        step = TransformStep(
            type="tmp_file_write",
            input={"file_suffix": ".pem"},
            output={"path": "ssl_ca_path"},
        )
        with self.assertRaises(CtpPipelineError):
            TmpFileWriteTransform().execute(step, state)


from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.hazmat.primitives.serialization import (
    BestAvailableEncryption,
    Encoding,
    NoEncryption,
    PrivateFormat,
)

from apollo.integrations.ctp.transforms.load_private_key import LoadPrivateKeyTransform


def _generate_pem(passphrase: bytes | None = None) -> bytes:
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    encryption = BestAvailableEncryption(passphrase) if passphrase else NoEncryption()
    return key.private_bytes(
        encoding=Encoding.PEM,
        format=PrivateFormat.PKCS8,
        encryption_algorithm=encryption,
    )


def _make_load_step(pem_template, password_template=None):
    inp = {"pem": pem_template}
    if password_template is not None:
        inp["password"] = password_template
    return TransformStep(
        type="load_private_key",
        input=inp,
        output={"private_key": "private_key_der"},
    )


class TestLoadPrivateKeyTransform(TestCase):
    def test_loads_unencrypted_pem_string(self):
        pem = _generate_pem()
        state = PipelineState(raw={"private_key_pem": pem.decode()})
        step = _make_load_step("{{ raw.private_key_pem }}")
        LoadPrivateKeyTransform().execute(step, state)
        self.assertIn("private_key_der", state.derived)
        self.assertIsInstance(state.derived["private_key_der"], bytes)

    def test_loads_unencrypted_pem_bytes(self):
        pem = _generate_pem()
        state = PipelineState(raw={"private_key_pem": pem})
        step = _make_load_step("{{ raw.private_key_pem }}")
        LoadPrivateKeyTransform().execute(step, state)
        self.assertIsInstance(state.derived["private_key_der"], bytes)

    def test_loads_encrypted_pem_with_string_passphrase(self):
        passphrase = b"s3cr3t"
        pem = _generate_pem(passphrase=passphrase)
        state = PipelineState(
            raw={"private_key_pem": pem.decode(), "private_key_passphrase": "s3cr3t"}
        )
        step = _make_load_step(
            "{{ raw.private_key_pem }}", "{{ raw.private_key_passphrase }}"
        )
        LoadPrivateKeyTransform().execute(step, state)
        self.assertIsInstance(state.derived["private_key_der"], bytes)

    def test_wrong_passphrase_raises_ctp_error(self):
        pem = _generate_pem(passphrase=b"correct")
        state = PipelineState(
            raw={"private_key_pem": pem.decode(), "private_key_passphrase": "wrong"}
        )
        step = _make_load_step(
            "{{ raw.private_key_pem }}", "{{ raw.private_key_passphrase }}"
        )
        with self.assertRaises(CtpPipelineError) as ctx:
            LoadPrivateKeyTransform().execute(step, state)
        self.assertIn("load_private_key", str(ctx.exception))

    def test_invalid_pem_raises_ctp_error(self):
        state = PipelineState(raw={"private_key_pem": "not-a-pem"})
        step = _make_load_step("{{ raw.private_key_pem }}")
        with self.assertRaises(CtpPipelineError):
            LoadPrivateKeyTransform().execute(step, state)

    def test_missing_pem_input_raises(self):
        state = PipelineState(raw={})
        step = TransformStep(
            type="load_private_key", input={}, output={"private_key": "private_key_der"}
        )
        with self.assertRaises(CtpPipelineError):
            LoadPrivateKeyTransform().execute(step, state)

    def test_missing_output_key_raises(self):
        pem = _generate_pem()
        state = PipelineState(raw={"private_key_pem": pem.decode()})
        step = TransformStep(
            type="load_private_key",
            input={"pem": "{{ raw.private_key_pem }}"},
            output={},
        )
        with self.assertRaises(CtpPipelineError):
            LoadPrivateKeyTransform().execute(step, state)

    def test_registered(self):
        self.assertIsNotNone(TransformRegistry.get("load_private_key"))


import base64
from unittest.mock import ANY, MagicMock, patch

from apollo.integrations.ctp.transforms.oauth import OAuthTransform

_CC_CONFIG = {
    "client_id": "my-client",
    "client_secret": "my-secret",
    "access_token_endpoint": "https://auth.example.com/token",
    "grant_type": "client_credentials",
}

_PW_CONFIG = {
    **_CC_CONFIG,
    "grant_type": "password",
    "username": "alice",
    "password": "hunter2",
}


def _make_oauth_step(oauth_template="{{ raw.oauth }}", token_key="oauth_token"):
    return TransformStep(
        type="oauth",
        input={"oauth": oauth_template},
        output={"token": token_key},
    )


def _mock_token_response(token="tok_abc123"):
    mock_resp = MagicMock()
    mock_resp.json.return_value = {"access_token": token}
    mock_resp.raise_for_status.return_value = None
    return mock_resp


class TestOAuthTransform(TestCase):
    # ── Client credentials grant ──────────────────────────────────────

    @patch("apollo.integrations.ctp.transforms.oauth.safe_request")
    def test_client_credentials_stores_token(self, mock_post):
        mock_post.return_value = _mock_token_response("tok_cc")
        state = PipelineState(raw={"oauth": _CC_CONFIG})
        OAuthTransform().execute(_make_oauth_step(), state)
        self.assertEqual("tok_cc", state.derived["oauth_token"])

    @patch("apollo.integrations.ctp.transforms.oauth.safe_request")
    def test_client_credentials_sends_basic_auth_header(self, mock_post):
        mock_post.return_value = _mock_token_response()
        state = PipelineState(raw={"oauth": _CC_CONFIG})
        OAuthTransform().execute(_make_oauth_step(), state)

        _, kwargs = mock_post.call_args
        expected = base64.b64encode(b"my-client:my-secret").decode()
        self.assertEqual(f"Basic {expected}", kwargs["headers"]["Authorization"])

    @patch("apollo.integrations.ctp.transforms.oauth.safe_request")
    def test_client_credentials_sends_grant_type_in_body(self, mock_post):
        mock_post.return_value = _mock_token_response()
        state = PipelineState(raw={"oauth": _CC_CONFIG})
        OAuthTransform().execute(_make_oauth_step(), state)

        _, kwargs = mock_post.call_args
        self.assertEqual("client_credentials", kwargs["data"]["grant_type"])

    @patch("apollo.integrations.ctp.transforms.oauth.safe_request")
    def test_client_credentials_with_scope(self, mock_post):
        mock_post.return_value = _mock_token_response()
        config = {**_CC_CONFIG, "scope": "read:data"}
        state = PipelineState(raw={"oauth": config})
        OAuthTransform().execute(_make_oauth_step(), state)

        _, kwargs = mock_post.call_args
        self.assertEqual("read:data", kwargs["data"]["scope"])

    # ── Password grant ────────────────────────────────────────────────

    @patch("apollo.integrations.ctp.transforms.oauth.safe_request")
    def test_password_grant_stores_token(self, mock_post):
        mock_post.return_value = _mock_token_response("tok_pw")
        state = PipelineState(raw={"oauth": _PW_CONFIG})
        OAuthTransform().execute(_make_oauth_step(), state)
        self.assertEqual("tok_pw", state.derived["oauth_token"])

    @patch("apollo.integrations.ctp.transforms.oauth.safe_request")
    def test_password_grant_sends_username_and_password(self, mock_post):
        mock_post.return_value = _mock_token_response()
        state = PipelineState(raw={"oauth": _PW_CONFIG})
        OAuthTransform().execute(_make_oauth_step(), state)

        _, kwargs = mock_post.call_args
        self.assertEqual("alice", kwargs["data"]["username"])
        self.assertEqual("hunter2", kwargs["data"]["password"])

    # ── Error handling ────────────────────────────────────────────────

    @patch("apollo.integrations.ctp.transforms.oauth.safe_request")
    def test_http_error_raises_ctp_error(self, mock_post):
        error_resp = MagicMock()
        error_resp.status_code = 401
        mock_post.return_value = error_resp
        mock_post.return_value.raise_for_status.side_effect = requests.HTTPError(
            response=error_resp
        )
        state = PipelineState(raw={"oauth": _CC_CONFIG})
        with self.assertRaises(CtpPipelineError) as ctx:
            OAuthTransform().execute(_make_oauth_step(), state)
        self.assertIn("401", str(ctx.exception))

    @patch("apollo.integrations.ctp.transforms.oauth.safe_request")
    def test_missing_access_token_in_response_raises(self, mock_post):
        mock_resp = MagicMock()
        mock_resp.json.return_value = {"error": "invalid_client"}
        mock_resp.raise_for_status.return_value = None
        mock_post.return_value = mock_resp
        state = PipelineState(raw={"oauth": _CC_CONFIG})
        with self.assertRaises(CtpPipelineError) as ctx:
            OAuthTransform().execute(_make_oauth_step(), state)
        self.assertIn("access_token", str(ctx.exception))

    def test_missing_oauth_input_raises(self):
        step = TransformStep(type="oauth", input={}, output={"token": "t"})
        with self.assertRaises(CtpPipelineError):
            OAuthTransform().execute(step, PipelineState(raw={}))

    def test_missing_token_output_raises(self):
        step = TransformStep(
            type="oauth", input={"oauth": "{{ raw.oauth }}"}, output={}
        )
        state = PipelineState(raw={"oauth": _CC_CONFIG})
        with self.assertRaises(CtpPipelineError):
            OAuthTransform().execute(step, state)

    def test_missing_required_oauth_key_raises(self):
        config = {k: v for k, v in _CC_CONFIG.items() if k != "client_secret"}
        state = PipelineState(raw={"oauth": config})
        with self.assertRaises(CtpPipelineError) as ctx:
            OAuthTransform().execute(_make_oauth_step(), state)
        self.assertIn("client_secret", str(ctx.exception))

    def test_unsupported_grant_type_raises(self):
        config = {**_CC_CONFIG, "grant_type": "authorization_code"}
        state = PipelineState(raw={"oauth": config})
        with self.assertRaises(CtpPipelineError) as ctx:
            OAuthTransform().execute(_make_oauth_step(), state)
        self.assertIn("authorization_code", str(ctx.exception))

    def test_password_grant_missing_username_raises(self):
        config = {**_PW_CONFIG}
        del config["username"]
        state = PipelineState(raw={"oauth": config})
        with self.assertRaises(CtpPipelineError) as ctx:
            OAuthTransform().execute(_make_oauth_step(), state)
        self.assertIn("username", str(ctx.exception))

    def test_registered(self):
        self.assertIsNotNone(TransformRegistry.get("oauth"))


import prestodb

from apollo.integrations.ctp.transforms.resolve_presto_auth import (
    ResolvePrestoAuthTransform,
)


def _make_presto_auth_step(
    auth_template="{{ raw.auth }}", output_key="presto_auth_obj"
):
    return TransformStep(
        type="resolve_presto_auth",
        input={"auth": auth_template},
        output={"auth": output_key},
    )


class TestResolvePrestoAuthTransform(TestCase):
    def test_produces_basic_authentication_object(self):
        state = PipelineState(raw={"auth": {"username": "alice", "password": "secret"}})
        ResolvePrestoAuthTransform().execute(_make_presto_auth_step(), state)
        self.assertIsInstance(
            state.derived["presto_auth_obj"], prestodb.auth.BasicAuthentication
        )

    def test_missing_username_raises(self):
        state = PipelineState(raw={"auth": {"password": "secret"}})
        with self.assertRaises(CtpPipelineError) as ctx:
            ResolvePrestoAuthTransform().execute(_make_presto_auth_step(), state)
        self.assertIn("username", str(ctx.exception))

    def test_missing_password_raises(self):
        state = PipelineState(raw={"auth": {"username": "alice"}})
        with self.assertRaises(CtpPipelineError) as ctx:
            ResolvePrestoAuthTransform().execute(_make_presto_auth_step(), state)
        self.assertIn("password", str(ctx.exception))

    def test_missing_auth_input_raises(self):
        step = TransformStep(type="resolve_presto_auth", input={}, output={"auth": "k"})
        with self.assertRaises(CtpPipelineError):
            ResolvePrestoAuthTransform().execute(step, PipelineState(raw={}))

    def test_missing_auth_output_raises(self):
        step = TransformStep(
            type="resolve_presto_auth",
            input={"auth": "{{ raw.auth }}"},
            output={},
        )
        state = PipelineState(raw={"auth": {"username": "u", "password": "p"}})
        with self.assertRaises(CtpPipelineError):
            ResolvePrestoAuthTransform().execute(step, state)

    def test_non_dict_auth_raises(self):
        state = PipelineState(raw={"auth": "not-a-dict"})
        with self.assertRaises(CtpPipelineError) as ctx:
            ResolvePrestoAuthTransform().execute(_make_presto_auth_step(), state)
        self.assertIn("dict", str(ctx.exception))

    def test_registered(self):
        self.assertIsNotNone(TransformRegistry.get("resolve_presto_auth"))


# ── WriteIniFileTransform ─────────────────────────────────────────────────────

import configparser

from apollo.integrations.ctp.transforms.write_ini_file import WriteIniFileTransform


def _make_ini_step(section="Looker", extra_input=None, output_key="ini_path"):
    inp = {"section": section, **(extra_input or {})}
    return TransformStep(
        type="write_ini_file",
        input=inp,
        output={"path": output_key},
    )


class TestWriteIniFileTransform(TestCase):
    def test_writes_ini_file(self):
        state = PipelineState(
            raw={
                "base_url": "https://looker.example.com",
                "client_id": "cid",
                "client_secret": "csec",
            }
        )
        step = _make_ini_step(
            extra_input={
                "base_url": "{{ raw.base_url }}",
                "client_id": "{{ raw.client_id }}",
                "client_secret": "{{ raw.client_secret }}",
            }
        )
        WriteIniFileTransform().execute(step, state)

        path = state.derived["ini_path"]
        self.assertTrue(os.path.exists(path))
        config = configparser.ConfigParser()
        config.read(path)
        self.assertIn("Looker", config)
        self.assertEqual("https://looker.example.com", config["Looker"]["base_url"])
        self.assertEqual("cid", config["Looker"]["client_id"])
        # Path is recorded for cleanup on client close.
        self.assertEqual([path], state.temp_files)
        os.unlink(path)

    def test_output_path_stored_in_derived(self):
        state = PipelineState(raw={})
        step = _make_ini_step(extra_input={"key": "value"})
        WriteIniFileTransform().execute(step, state)
        self.assertIn("ini_path", state.derived)
        os.unlink(state.derived["ini_path"])

    def test_none_values_omitted(self):
        state = PipelineState(raw={})
        step = _make_ini_step(extra_input={"present": "yes", "absent": "{{ none }}"})
        WriteIniFileTransform().execute(step, state)
        config = configparser.ConfigParser()
        config.read(state.derived["ini_path"])
        self.assertIn("present", config["Looker"])
        self.assertNotIn("absent", config["Looker"])
        os.unlink(state.derived["ini_path"])

    def test_missing_section_raises(self):
        step = TransformStep(
            type="write_ini_file", input={"key": "val"}, output={"path": "p"}
        )
        with self.assertRaises(CtpPipelineError):
            WriteIniFileTransform().execute(step, PipelineState(raw={}))

    def test_missing_path_output_raises(self):
        step = TransformStep(type="write_ini_file", input={"section": "S"}, output={})
        with self.assertRaises(CtpPipelineError):
            WriteIniFileTransform().execute(step, PipelineState(raw={}))

    def test_registered(self):
        self.assertIsNotNone(TransformRegistry.get("write_ini_file"))


# ── GenerateJwtTransform ──────────────────────────────────────────────────────

import jwt as pyjwt

from apollo.integrations.ctp.transforms.generate_jwt import GenerateJwtTransform

_JWT_RAW = {
    "username": "alice",
    "client_id": "client-uuid",
    "secret_id": "secret-uuid",
    "secret_value": "my-secret",
}


def _make_jwt_step(expiration_seconds=None):
    inp = {
        "username": "{{ raw.username }}",
        "client_id": "{{ raw.client_id }}",
        "secret_id": "{{ raw.secret_id }}",
        "secret_value": "{{ raw.secret_value }}",
    }
    if expiration_seconds is not None:
        inp["expiration_seconds"] = str(expiration_seconds)
    return TransformStep(
        type="generate_jwt", input=inp, output={"token": "tableau_jwt"}
    )


class TestGenerateJwtTransform(TestCase):
    def test_produces_string_token(self):
        state = PipelineState(raw=_JWT_RAW)
        GenerateJwtTransform().execute(_make_jwt_step(), state)
        self.assertIsInstance(state.derived["tableau_jwt"], str)

    def test_token_decodes_with_correct_claims(self):
        state = PipelineState(raw=_JWT_RAW)
        GenerateJwtTransform().execute(_make_jwt_step(), state)
        token = state.derived["tableau_jwt"]
        payload = pyjwt.decode(
            token,
            key="my-secret",
            algorithms=["HS256"],
            audience="tableau",
        )
        self.assertEqual("alice", payload["sub"])
        self.assertEqual("client-uuid", payload["iss"])
        self.assertIn("tableau:content:read", payload["scp"])

    def test_token_headers_contain_kid_and_iss(self):
        state = PipelineState(raw=_JWT_RAW)
        GenerateJwtTransform().execute(_make_jwt_step(), state)
        token = state.derived["tableau_jwt"]
        headers = pyjwt.get_unverified_header(token)
        self.assertEqual("client-uuid", headers["iss"])
        self.assertEqual("secret-uuid", headers["kid"])

    def test_expiration_seconds_respected(self):
        state = PipelineState(raw=_JWT_RAW)
        GenerateJwtTransform().execute(_make_jwt_step(expiration_seconds=10), state)
        token = state.derived["tableau_jwt"]
        payload = pyjwt.decode(
            token, key="my-secret", algorithms=["HS256"], audience="tableau"
        )
        remaining = payload["exp"] - time.time()
        self.assertLessEqual(remaining, 10)
        self.assertGreater(remaining, 0)

    def test_missing_required_input_raises(self):
        for missing_key in ("username", "client_id", "secret_id", "secret_value"):
            inp = {
                k: "{{ raw." + k + " }}"
                for k in ("username", "client_id", "secret_id", "secret_value")
                if k != missing_key
            }
            step = TransformStep(type="generate_jwt", input=inp, output={"token": "t"})
            with self.assertRaises(CtpPipelineError) as ctx:
                GenerateJwtTransform().execute(step, PipelineState(raw=_JWT_RAW))
            self.assertIn(missing_key, str(ctx.exception))

    def test_missing_token_output_raises(self):
        step = TransformStep(
            type="generate_jwt",
            input={
                k: "{{ raw." + k + " }}"
                for k in ("username", "client_id", "secret_id", "secret_value")
            },
            output={},
        )
        with self.assertRaises(CtpPipelineError):
            GenerateJwtTransform().execute(step, PipelineState(raw=_JWT_RAW))

    def test_registered(self):
        self.assertIsNotNone(TransformRegistry.get("generate_jwt"))


# ── ResolveDatabricksOauthTransform ───────────────────────────────────────────

from apollo.integrations.ctp.transforms.resolve_databricks_oauth import (
    ResolveDatabricksOauthTransform,
)

_DATABRICKS_RAW = {
    "server_hostname": "myworkspace.azuredatabricks.net",
    "client_id": "cid",
    "client_secret": "csec",
}

_DATABRICKS_AZURE_RAW = {
    **_DATABRICKS_RAW,
    "azure_tenant_id": "tid",
    "azure_workspace_resource_id": "/subscriptions/xxx/resourceGroups/rg/providers/Microsoft.Databricks/workspaces/ws",
}


def _make_databricks_step(raw_keys, output_key="databricks_provider"):
    return TransformStep(
        type="resolve_databricks_oauth",
        input={k: "{{ raw." + k + " }}" for k in raw_keys},
        output={"credentials_provider": output_key},
    )


class TestResolveDatabricksOauthTransform(TestCase):
    @patch("databricks.sdk.core.oauth_service_principal")
    @patch("databricks.sdk.core.Config")
    def test_databricks_managed_oauth_produces_callable(
        self, mock_config, mock_provider
    ):
        state = PipelineState(raw=_DATABRICKS_RAW)
        ResolveDatabricksOauthTransform().execute(
            _make_databricks_step(_DATABRICKS_RAW), state
        )
        provider = state.derived["databricks_provider"]
        self.assertTrue(callable(provider))

    @patch("databricks.sdk.core.azure_service_principal")
    @patch("databricks.sdk.core.Config")
    def test_azure_managed_oauth_uses_azure_service_principal(
        self, mock_config, mock_azure_provider
    ):
        state = PipelineState(raw=_DATABRICKS_AZURE_RAW)
        ResolveDatabricksOauthTransform().execute(
            _make_databricks_step(_DATABRICKS_AZURE_RAW), state
        )
        # Config should be called with azure-specific params
        call_kwargs = mock_config.call_args.kwargs
        self.assertEqual("tid", call_kwargs["azure_tenant_id"])

    @patch("databricks.sdk.core.oauth_service_principal")
    @patch("databricks.sdk.core.Config")
    def test_databricks_managed_config_uses_client_id_client_secret(
        self, mock_config, mock_provider
    ):
        state = PipelineState(raw=_DATABRICKS_RAW)
        ResolveDatabricksOauthTransform().execute(
            _make_databricks_step(_DATABRICKS_RAW), state
        )
        call_kwargs = mock_config.call_args.kwargs
        self.assertEqual("cid", call_kwargs["client_id"])
        self.assertEqual("csec", call_kwargs["client_secret"])
        self.assertNotIn("azure_client_id", call_kwargs)

    def test_missing_required_input_raises(self):
        for missing in ("server_hostname", "client_id", "client_secret"):
            keys = [k for k in _DATABRICKS_RAW if k != missing]
            step = TransformStep(
                type="resolve_databricks_oauth",
                input={k: "{{ raw." + k + " }}" for k in keys},
                output={"credentials_provider": "p"},
            )
            with self.assertRaises(CtpPipelineError) as ctx:
                ResolveDatabricksOauthTransform().execute(
                    step, PipelineState(raw=_DATABRICKS_RAW)
                )
            self.assertIn(missing, str(ctx.exception))

    def test_missing_credentials_provider_output_raises(self):
        step = TransformStep(
            type="resolve_databricks_oauth",
            input={k: "{{ raw." + k + " }}" for k in _DATABRICKS_RAW},
            output={},
        )
        with self.assertRaises(CtpPipelineError):
            ResolveDatabricksOauthTransform().execute(
                step, PipelineState(raw=_DATABRICKS_RAW)
            )

    def test_registered(self):
        self.assertIsNotNone(TransformRegistry.get("resolve_databricks_oauth"))


# ── ResolveRedshiftCredentialsTransform ───────────────────────────────────────

import botocore.exceptions

from apollo.integrations.aws.aws_utils import AwsSession
from apollo.integrations.ctp.transforms.resolve_redshift_credentials import (
    ResolveRedshiftCredentialsTransform,
)

_REDSHIFT_RAW = {
    "cluster_identifier": "fake-cluster",
    "db_user": "fake_db_user",
    "db_name": "fakedb",
    "aws_region": "us-east-1",
}

_FAKE_CREDENTIALS = {
    "DbUser": "IAM:fake_db_user",
    "DbPassword": "fake-temp-password",
    "Expiration": "2099-01-01T00:00:00Z",
}

_FAKE_IAM_IDENTITY_CREDENTIALS = {
    "DbUser": "IAMR:fake-role",
    "DbPassword": "fake-iam-identity-password",
    "Expiration": "2099-01-01T00:00:00Z",
}

_FAKE_SERVERLESS_CREDENTIALS = {
    "dbUser": "IAMR:fake-role",
    "dbPassword": "fake-serverless-password",
    "expiration": "2099-01-01T00:00:00Z",
}

_FAKE_ROLE = "arn:aws:iam::000000000000:role/fake-role"
_FAKE_ASSUMED = AwsSession("fake-access-key", "fake-secret-key", "fake-session-token")
_MODULE = "apollo.integrations.ctp.transforms.resolve_redshift_credentials"


def _client_error(code: str, operation: str) -> botocore.exceptions.ClientError:
    # AWS echoes the identity, role ARN, user and cluster in the message.
    return botocore.exceptions.ClientError(
        {
            "Error": {
                "Code": code,
                "Message": f"User: {_FAKE_ROLE} is not authorized for fake_db_user "
                "on fake-cluster",
            }
        },
        operation,
    )


def _make_redshift_step(
    extra_input=None,
    user_key="federated_user",
    password_key="federated_password",
    raw=None,
):
    inp = {k: "{{ raw." + k + " }}" for k in (raw or _REDSHIFT_RAW)}
    if extra_input:
        inp.update(extra_input)
    return TransformStep(
        type="resolve_redshift_credentials",
        input=inp,
        output={"user": user_key, "password": password_key},
    )


@patch(f"{_MODULE}.assume_role")
@patch(f"{_MODULE}.boto3")
class TestResolveRedshiftCredentialsTransform(TestCase):
    def _mock_clients(self, mock_boto3):
        """Mock the session's clients; returns (redshift, redshift-serverless)."""
        redshift = MagicMock()
        redshift.get_cluster_credentials.return_value = _FAKE_CREDENTIALS
        redshift.get_cluster_credentials_with_iam.return_value = (
            _FAKE_IAM_IDENTITY_CREDENTIALS
        )
        serverless = MagicMock()
        serverless.get_credentials.return_value = _FAKE_SERVERLESS_CREDENTIALS
        mock_boto3.Session.return_value.client.side_effect = lambda service, **_: {
            "redshift": redshift,
            "redshift-serverless": serverless,
        }[service]
        return redshift, serverless

    def _execute(self, raw, extra_input=None, **kwargs):
        state = PipelineState(raw=raw)
        step = _make_redshift_step(extra_input=extra_input, raw=raw, **kwargs)
        ResolveRedshiftCredentialsTransform().execute(step, state)
        return state

    # ── provisioned cluster ──

    def test_stores_db_user_and_password_in_derived(self, mock_boto3, mock_assume):
        self._mock_clients(mock_boto3)
        state = self._execute(_REDSHIFT_RAW)
        self.assertEqual("IAM:fake_db_user", state.derived["federated_user"])
        self.assertEqual("fake-temp-password", state.derived["federated_password"])

    def test_calls_get_cluster_credentials_with_required_params(
        self, mock_boto3, mock_assume
    ):
        redshift, serverless = self._mock_clients(mock_boto3)
        self._execute(_REDSHIFT_RAW)
        redshift.get_cluster_credentials.assert_called_once_with(
            DbUser="fake_db_user",
            DbName="fakedb",
            ClusterIdentifier="fake-cluster",
        )
        serverless.get_credentials.assert_not_called()

    def test_duration_seconds_passed_when_provided(self, mock_boto3, mock_assume):
        redshift, _ = self._mock_clients(mock_boto3)
        self._execute({**_REDSHIFT_RAW, "duration_seconds": 1800})
        call_kwargs = redshift.get_cluster_credentials.call_args.kwargs
        self.assertEqual(1800, call_kwargs["DurationSeconds"])

    def test_invalid_duration_seconds_raises_ctp_error(self, mock_boto3, mock_assume):
        with self.assertRaises(CtpPipelineError) as ctx:
            self._execute({**_REDSHIFT_RAW, "duration_seconds": "abc"})
        self.assertIn("duration_seconds", str(ctx.exception))

    def test_duration_seconds_below_minimum_raises(self, mock_boto3, mock_assume):
        with self.assertRaises(CtpPipelineError) as ctx:
            self._execute({**_REDSHIFT_RAW, "duration_seconds": 899})
        self.assertIn("899", str(ctx.exception))

    def test_duration_seconds_above_maximum_raises(self, mock_boto3, mock_assume):
        with self.assertRaises(CtpPipelineError) as ctx:
            self._execute({**_REDSHIFT_RAW, "duration_seconds": 3601})
        self.assertIn("3601", str(ctx.exception))

    def test_ambient_session_uses_region_and_no_sts(self, mock_boto3, mock_assume):
        self._mock_clients(mock_boto3)
        self._execute(_REDSHIFT_RAW)
        mock_boto3.Session.assert_called_once_with(
            botocore_session=ANY, region_name="us-east-1"
        )
        mock_assume.assert_not_called()

    def test_client_has_a_connect_timeout(self, mock_boto3, mock_assume):
        self._mock_clients(mock_boto3)
        self._execute(_REDSHIFT_RAW)
        config = mock_boto3.Session.return_value.client.call_args.kwargs["config"]
        self.assertEqual(10, config.connect_timeout)

    def test_aws_errors_do_not_leak_in_tracebacks(self, mock_boto3, mock_assume):
        # The factory logs failures with logger.exception: the formatted traceback,
        # chained causes included, must not carry AWS's message either.
        no_user = {k: v for k, v in _REDSHIFT_RAW.items() if k != "db_user"}
        serverless = {
            "workgroup_name": "fake-workgroup",
            "db_name": "fakedb",
            "aws_region": "us-east-1",
        }
        cases = (
            ("get_cluster_credentials", _REDSHIFT_RAW),
            ("get_cluster_credentials_with_iam", {**no_user, "auth_type": "iam"}),
            ("get_credentials", serverless),
            ("assume_role", {**_REDSHIFT_RAW, "assumable_role": _FAKE_ROLE}),
        )
        for operation, raw in cases:
            mock_boto3.reset_mock()
            mock_assume.reset_mock()
            redshift, serverless_client = self._mock_clients(mock_boto3)
            mock_assume.return_value = _FAKE_ASSUMED
            error = _client_error("AccessDenied", operation)
            if operation == "assume_role":
                mock_assume.side_effect = error
            elif operation == "get_credentials":
                serverless_client.get_credentials.side_effect = error
            else:
                getattr(redshift, operation).side_effect = error
            with self.assertRaises(CtpPipelineError) as ctx:
                self._execute(raw)
            formatted = "".join(traceback.format_exception(ctx.exception))
            self.assertIn("AccessDenied", formatted, operation)
            for secret in (_FAKE_ROLE, "fake_db_user", "is not authorized"):
                self.assertNotIn(secret, formatted, operation)
            mock_assume.side_effect = None

    def test_api_error_raises_ctp_error_without_leaking(self, mock_boto3, mock_assume):
        redshift, _ = self._mock_clients(mock_boto3)
        redshift.get_cluster_credentials.side_effect = _client_error(
            "AccessDenied", "GetClusterCredentials"
        )
        with self.assertRaises(CtpPipelineError) as ctx:
            self._execute(_REDSHIFT_RAW)
        error_str = str(ctx.exception)
        self.assertIn("redshift:GetClusterCredentials failed: AccessDenied", error_str)
        self.assertIn("IAM permissions", error_str)
        for secret in ("fake_db_user", "fakedb", "fake-cluster", _FAKE_ROLE):
            self.assertNotIn(secret, error_str)

    def test_non_client_error_uses_exception_type(self, mock_boto3, mock_assume):
        redshift, _ = self._mock_clients(mock_boto3)
        redshift.get_cluster_credentials.side_effect = (
            botocore.exceptions.NoCredentialsError()
        )
        with self.assertRaises(CtpPipelineError) as ctx:
            self._execute(_REDSHIFT_RAW)
        self.assertIn("NoCredentialsError", str(ctx.exception))
        self.assertNotIn("IAM permissions", str(ctx.exception))

    def test_custom_output_keys_used(self, mock_boto3, mock_assume):
        self._mock_clients(mock_boto3)
        state = self._execute(_REDSHIFT_RAW, user_key="rs_user", password_key="rs_pass")
        self.assertIn("rs_user", state.derived)
        self.assertIn("rs_pass", state.derived)

    def test_missing_required_input_key_raises(self, mock_boto3, mock_assume):
        for missing in ("db_name", "aws_region"):
            inp = {k: "{{ raw." + k + " }}" for k in _REDSHIFT_RAW if k != missing}
            step = TransformStep(
                type="resolve_redshift_credentials",
                input=inp,
                output={"user": "u", "password": "p"},
            )
            with self.assertRaises(CtpPipelineError) as ctx:
                ResolveRedshiftCredentialsTransform().execute(
                    step, PipelineState(raw=_REDSHIFT_RAW)
                )
            self.assertIn(missing, str(ctx.exception))

    def test_missing_target_raises(self, mock_boto3, mock_assume):
        # Neither cluster_identifier nor workgroup_name: a clear error, no AWS call.
        raw = {k: v for k, v in _REDSHIFT_RAW.items() if k != "cluster_identifier"}
        with self.assertRaises(CtpPipelineError) as ctx:
            self._execute(raw)
        self.assertIn("cluster_identifier", str(ctx.exception))
        self.assertIn("workgroup_name", str(ctx.exception))
        mock_boto3.Session.assert_not_called()

    def test_both_targets_raise(self, mock_boto3, mock_assume):
        with self.assertRaises(CtpPipelineError) as ctx:
            self._execute({**_REDSHIFT_RAW, "workgroup_name": "fake-workgroup"})
        self.assertIn("exactly one", str(ctx.exception))
        self.assertNotIn("fake-workgroup", str(ctx.exception))

    def test_cluster_without_db_user_uses_iam_identity(self, mock_boto3, mock_assume):
        # With an IAM auth_type, no db_user means GetClusterCredentialsWithIAM: the
        # database user is the IAM identity's (IAMR:<role-name>).
        no_user = {k: v for k, v in _REDSHIFT_RAW.items() if k != "db_user"}
        for raw in (
            {**no_user, "auth_type": "iam"},
            {**_REDSHIFT_RAW, "db_user": "", "auth_type": "iam"},
        ):
            redshift, _ = self._mock_clients(mock_boto3)
            state = self._execute(raw)
            redshift.get_cluster_credentials_with_iam.assert_called_once_with(
                ClusterIdentifier="fake-cluster", DbName="fakedb"
            )
            redshift.get_cluster_credentials.assert_not_called()
            self.assertEqual("IAMR:fake-role", state.derived["federated_user"])
            self.assertEqual(
                "fake-iam-identity-password", state.derived["federated_password"]
            )

    def test_iam_identity_with_assumed_role_and_duration(self, mock_boto3, mock_assume):
        mock_assume.return_value = _FAKE_ASSUMED
        redshift, _ = self._mock_clients(mock_boto3)
        raw = {k: v for k, v in _REDSHIFT_RAW.items() if k != "db_user"}
        self._execute(
            {
                **raw,
                "auth_type": "iam_assume_role",
                "assumable_role": _FAKE_ROLE,
                "duration_seconds": 1200,
            }
        )
        mock_assume.assert_called_once()
        redshift.get_cluster_credentials_with_iam.assert_called_once_with(
            ClusterIdentifier="fake-cluster", DbName="fakedb", DurationSeconds=1200
        )

    def test_iam_identity_error_without_leaking(self, mock_boto3, mock_assume):
        redshift, _ = self._mock_clients(mock_boto3)
        redshift.get_cluster_credentials_with_iam.side_effect = _client_error(
            "AccessDenied", "GetClusterCredentialsWithIAM"
        )
        raw = {k: v for k, v in _REDSHIFT_RAW.items() if k != "db_user"}
        with self.assertRaises(CtpPipelineError) as ctx:
            self._execute({**raw, "auth_type": "iam"})
        error_str = str(ctx.exception)
        self.assertIn(
            "redshift:GetClusterCredentialsWithIAM failed: AccessDenied", error_str
        )
        for secret in ("fakedb", "fake-cluster", _FAKE_ROLE):
            self.assertNotIn(secret, error_str)

    def test_missing_db_user_for_cluster_raises(self, mock_boto3, mock_assume):
        # Without auth_type (custom CTP configs) db_user stays required.
        for raw in (
            {k: v for k, v in _REDSHIFT_RAW.items() if k != "db_user"},
            {**_REDSHIFT_RAW, "db_user": ""},
        ):
            with self.assertRaises(CtpPipelineError) as ctx:
                self._execute(raw)
            self.assertIn("db_user", str(ctx.exception))

    def test_empty_required_values_raise(self, mock_boto3, mock_assume):
        for key in ("db_name", "aws_region"):
            with self.assertRaises(CtpPipelineError) as ctx:
                self._execute({**_REDSHIFT_RAW, key: ""})
            self.assertIn(key, str(ctx.exception))

    def test_missing_user_output_raises(self, mock_boto3, mock_assume):
        step = TransformStep(
            type="resolve_redshift_credentials",
            input={k: "{{ raw." + k + " }}" for k in _REDSHIFT_RAW},
            output={"password": "p"},
        )
        with self.assertRaises(CtpPipelineError) as ctx:
            ResolveRedshiftCredentialsTransform().execute(
                step, PipelineState(raw=_REDSHIFT_RAW)
            )
        self.assertIn("user", str(ctx.exception))

    def test_missing_password_output_raises(self, mock_boto3, mock_assume):
        step = TransformStep(
            type="resolve_redshift_credentials",
            input={k: "{{ raw." + k + " }}" for k in _REDSHIFT_RAW},
            output={"user": "u"},
        )
        with self.assertRaises(CtpPipelineError) as ctx:
            ResolveRedshiftCredentialsTransform().execute(
                step, PipelineState(raw=_REDSHIFT_RAW)
            )
        self.assertIn("password", str(ctx.exception))

    # ── role assumption ──

    def test_assumes_role_when_provided(self, mock_boto3, mock_assume):
        # No auth_type (custom CTP configs): assumable_role is assumed when present.
        mock_assume.return_value = _FAKE_ASSUMED
        self._mock_clients(mock_boto3)
        self._execute({**_REDSHIFT_RAW, "assumable_role": _FAKE_ROLE})
        mock_assume.assert_called_once()
        self.assertEqual(_FAKE_ROLE, mock_assume.call_args.args[0])
        mock_boto3.Session.assert_called_once_with(
            aws_access_key_id="fake-access-key",
            aws_secret_access_key="fake-secret-key",
            aws_session_token="fake-session-token",
            region_name="us-east-1",
        )

    def test_assume_role_uses_regional_sts_and_external_id(
        self, mock_boto3, mock_assume
    ):
        mock_assume.return_value = _FAKE_ASSUMED
        self._mock_clients(mock_boto3)
        self._execute(
            {
                **_REDSHIFT_RAW,
                "aws_region": "ca-central-1",
                "auth_type": "iam_assume_role",
                "assumable_role": _FAKE_ROLE,
                "external_id": "fake-external-id",
            }
        )
        kwargs = mock_assume.call_args.kwargs
        self.assertEqual("ca-central-1", kwargs["region_name"])
        self.assertEqual("fake-external-id", kwargs["external_id"])
        self.assertEqual(10, kwargs["config"].connect_timeout)

    def test_no_auth_type_keeps_global_sts(self, mock_boto3, mock_assume):
        # Custom CTP configs (no auth_type) keep the global STS endpoint they have
        # always used; their network may only allow that one.
        mock_assume.return_value = _FAKE_ASSUMED
        self._mock_clients(mock_boto3)
        self._execute({**_REDSHIFT_RAW, "assumable_role": _FAKE_ROLE})
        self.assertIsNone(mock_assume.call_args.kwargs["region_name"])
        # The Redshift client itself is still regional.
        self.assertEqual(
            "us-east-1", mock_boto3.Session.call_args.kwargs["region_name"]
        )

    def test_auth_type_iam_assume_role_assumes_role(self, mock_boto3, mock_assume):
        mock_assume.return_value = _FAKE_ASSUMED
        self._mock_clients(mock_boto3)
        self._execute(
            {
                **_REDSHIFT_RAW,
                "auth_type": "iam_assume_role",
                "assumable_role": _FAKE_ROLE,
            }
        )
        mock_assume.assert_called_once()

    def test_auth_type_iam_assume_role_requires_role(self, mock_boto3, mock_assume):
        for raw in (
            {**_REDSHIFT_RAW, "auth_type": "iam_assume_role"},
            {**_REDSHIFT_RAW, "auth_type": "iam_assume_role", "assumable_role": ""},
        ):
            with self.assertRaises(CtpPipelineError) as ctx:
                self._execute(raw)
            self.assertIn("assumable_role", str(ctx.exception))
        mock_assume.assert_not_called()

    def test_unsupported_auth_type_raises(self, mock_boto3, mock_assume):
        with self.assertRaises(CtpPipelineError) as ctx:
            self._execute({**_REDSHIFT_RAW, "auth_type": "password"})
        self.assertIn("auth_type", str(ctx.exception))

    def test_sts_error_raises_ctp_error_without_role_arn(self, mock_boto3, mock_assume):
        mock_assume.side_effect = _client_error("AccessDenied", "AssumeRole")
        with self.assertRaises(CtpPipelineError) as ctx:
            self._execute({**_REDSHIFT_RAW, "assumable_role": _FAKE_ROLE})
        error_str = str(ctx.exception)
        self.assertIn("sts:AssumeRole failed: AccessDenied", error_str)
        self.assertNotIn(_FAKE_ROLE, error_str)
        self.assertNotIn("000000000000", error_str)
        mock_boto3.Session.assert_not_called()

    # ── Redshift Serverless ──

    def test_serverless_calls_get_credentials(self, mock_boto3, mock_assume):
        redshift, serverless = self._mock_clients(mock_boto3)
        raw = {
            "workgroup_name": "fake-workgroup",
            "db_name": "fakedb",
            "aws_region": "us-east-1",
            "duration_seconds": 1200,
        }
        state = self._execute(raw)
        serverless.get_credentials.assert_called_once_with(
            workgroupName="fake-workgroup", dbName="fakedb", durationSeconds=1200
        )
        redshift.get_cluster_credentials.assert_not_called()
        self.assertEqual("IAMR:fake-role", state.derived["federated_user"])
        self.assertEqual(
            "fake-serverless-password", state.derived["federated_password"]
        )

    def test_serverless_ignores_db_user(self, mock_boto3, mock_assume):
        _, serverless = self._mock_clients(mock_boto3)
        self._execute(
            {
                "workgroup_name": "fake-workgroup",
                "db_user": "fake_db_user",
                "db_name": "fakedb",
                "aws_region": "us-east-1",
            }
        )
        serverless.get_credentials.assert_called_once_with(
            workgroupName="fake-workgroup", dbName="fakedb"
        )

    def test_serverless_error_without_leaking(self, mock_boto3, mock_assume):
        _, serverless = self._mock_clients(mock_boto3)
        serverless.get_credentials.side_effect = _client_error(
            "AccessDeniedException", "GetCredentials"
        )
        with self.assertRaises(CtpPipelineError) as ctx:
            self._execute(
                {
                    "workgroup_name": "fake-workgroup",
                    "db_name": "fakedb",
                    "aws_region": "us-east-1",
                }
            )
        error_str = str(ctx.exception)
        self.assertIn(
            "redshift-serverless:GetCredentials failed: AccessDeniedException",
            error_str,
        )
        self.assertNotIn("fake-workgroup", error_str)
        self.assertNotIn(_FAKE_ROLE, error_str)

    def test_registered(self, mock_boto3, mock_assume):
        self.assertIsNotNone(TransformRegistry.get("resolve_redshift_credentials"))

    # ── ordering and auth_type ──

    def test_unsupported_auth_type_is_reported_first(self, mock_boto3, mock_assume):
        # A password-shaped payload must not fail on aws_region / db_name first.
        raw = {
            "host": "h",
            "dbname": "fakedb",
            "user": "u",
            "password": "fake-pw",
            "auth_type": "Password",
        }
        step = TransformStep(
            type="resolve_redshift_credentials",
            input={
                "auth_type": "{{ raw.auth_type }}",
                "db_name": "{{ raw.db_name | default(none) }}",
                "aws_region": "{{ raw.aws_region | default(none) }}",
                "cluster_identifier": "{{ raw.cluster_identifier | default(none) }}",
            },
            output={"user": "u", "password": "p"},
        )
        with self.assertRaises(CtpPipelineError) as ctx:
            ResolveRedshiftCredentialsTransform().execute(step, PipelineState(raw=raw))
        self.assertIn("unsupported 'auth_type'", str(ctx.exception))
        self.assertNotIn("aws_region", str(ctx.exception))

    def test_missing_role_is_reported_before_region(self, mock_boto3, mock_assume):
        raw = {k: v for k, v in _REDSHIFT_RAW.items() if k != "aws_region"}
        step = _make_redshift_step(
            raw=raw,
            extra_input={
                "auth_type": "iam_assume_role",
                "aws_region": "{{ raw.aws_region | default(none) }}",
            },
        )
        with self.assertRaises(CtpPipelineError) as ctx:
            ResolveRedshiftCredentialsTransform().execute(step, PipelineState(raw=raw))
        self.assertIn("assumable_role", str(ctx.exception))
        self.assertNotIn("aws_region", str(ctx.exception))

    def test_auth_type_iam_rejects_assumable_role(self, mock_boto3, mock_assume):
        # Connecting as the agent's own (wider) identity while a role is configured
        # would silently stop using the role: fail instead.
        for role in (_FAKE_ROLE,):
            with self.assertRaises(CtpPipelineError) as ctx:
                self._execute(
                    {**_REDSHIFT_RAW, "auth_type": "iam", "assumable_role": role}
                )
            self.assertIn("assumable_role", str(ctx.exception))
            self.assertIn("iam_assume_role", str(ctx.exception))
            self.assertNotIn(_FAKE_ROLE, str(ctx.exception))
        mock_assume.assert_not_called()
        mock_boto3.Session.assert_not_called()

    def test_auth_type_iam_ignores_external_id_and_empty_role(
        self, mock_boto3, mock_assume
    ):
        self._mock_clients(mock_boto3)
        self._execute(
            {
                **_REDSHIFT_RAW,
                "auth_type": "iam",
                "assumable_role": "",
                "external_id": "fake-external-id",
            }
        )
        mock_assume.assert_not_called()


# ── botocore Stubber: real request validation against the service models ──

import botocore.session
from botocore.stub import Stubber

from apollo.integrations.aws import aws_utils

_ALL_DIGITS = {
    "cluster_identifier": "1234567890",
    "workgroup_name": "2345678901",
    "db_user": "3456789012",
    "db_name": "4567890123",
    "external_id": "5678901234",
}


def _real_client(service: str):
    return botocore.session.get_session().create_client(
        service,
        region_name="us-east-1",
        aws_access_key_id="fake-access-key",
        aws_secret_access_key="fake-secret-key",
    )


class TestResolveRedshiftCredentialsStubbed(TestCase):
    """Each AWS call goes through a real botocore client with a Stubber, so parameter
    names, types (all-digit values must stay strings) and response keys are checked
    against botocore's own service models, not a MagicMock."""

    def _run(self, raw, service, operation, response, expected_params):
        client = _real_client(service)
        stubber = Stubber(client)
        stubber.add_response(operation, response, expected_params)
        with stubber, patch(f"{_MODULE}.boto3") as mock_boto3:
            self.mock_session = mock_boto3.Session
            mock_boto3.Session.return_value.client.return_value = client
            state = PipelineState(raw=raw)
            step = TransformStep(
                type="resolve_redshift_credentials",
                input={k: "{{ raw." + k + " }}" for k in raw},
                output={"user": "u", "password": "p"},
            )
            ResolveRedshiftCredentialsTransform().execute(step, state)
            stubber.assert_no_pending_responses()
        return state

    def test_get_cluster_credentials(self):
        raw = {
            "auth_type": "iam",
            "aws_region": "us-east-1",
            "cluster_identifier": _ALL_DIGITS["cluster_identifier"],
            "db_user": _ALL_DIGITS["db_user"],
            "db_name": _ALL_DIGITS["db_name"],
        }
        state = self._run(
            raw,
            "redshift",
            "get_cluster_credentials",
            {"DbUser": "IAM:3456789012", "DbPassword": "fake-temp-password"},
            {
                "DbUser": "3456789012",
                "DbName": "4567890123",
                "ClusterIdentifier": "1234567890",
            },
        )
        self.assertEqual("IAM:3456789012", state.derived["u"])
        self.assertEqual("fake-temp-password", state.derived["p"])

    def test_get_cluster_credentials_with_iam(self):
        raw = {
            "auth_type": "iam",
            "aws_region": "us-east-1",
            "cluster_identifier": _ALL_DIGITS["cluster_identifier"],
            "db_name": _ALL_DIGITS["db_name"],
            "duration_seconds": "1200",
        }
        state = self._run(
            raw,
            "redshift",
            "get_cluster_credentials_with_iam",
            {"DbUser": "IAMR:fake-role", "DbPassword": "fake-iam-identity-password"},
            {
                "ClusterIdentifier": "1234567890",
                "DbName": "4567890123",
                "DurationSeconds": 1200,
            },
        )
        self.assertEqual("IAMR:fake-role", state.derived["u"])

    def test_serverless_get_credentials(self):
        raw = {
            "auth_type": "iam",
            "aws_region": "us-east-1",
            "workgroup_name": _ALL_DIGITS["workgroup_name"],
            "db_name": _ALL_DIGITS["db_name"],
        }
        state = self._run(
            raw,
            "redshift-serverless",
            "get_credentials",
            {"dbUser": "IAMR:fake-role", "dbPassword": "fake-serverless-password"},
            {"workgroupName": "2345678901", "dbName": "4567890123"},
        )
        self.assertEqual("fake-serverless-password", state.derived["p"])

    def _run_with_assumed_role(
        self, target, service, operation, response, expected_params
    ):
        """STS through the real aws_utils.assume_role, then `operation` with the assumed
        role's temporary credentials."""
        sts = _real_client("sts")
        sts_stubber = Stubber(sts)
        sts_stubber.add_response(
            "assume_role",
            {
                "Credentials": {
                    "AccessKeyId": "fake-access-key-id",
                    "SecretAccessKey": "fake-secret-key",
                    "SessionToken": "fake-session-token",
                    "Expiration": "2099-01-01T00:00:00Z",
                }
            },
            {
                "RoleArn": _FAKE_ROLE,
                "RoleSessionName": botocore.stub.ANY,
                "ExternalId": "5678901234",
            },
        )
        raw = {
            "auth_type": "iam_assume_role",
            "aws_region": "us-east-1",
            "assumable_role": _FAKE_ROLE,
            "external_id": _ALL_DIGITS["external_id"],
            "db_name": _ALL_DIGITS["db_name"],
            **target,
        }
        with sts_stubber, patch.object(aws_utils, "get_sts_client", return_value=sts):
            state = self._run(raw, service, operation, response, expected_params)
            sts_stubber.assert_no_pending_responses()
        self.mock_session.assert_called_once_with(
            aws_access_key_id="fake-access-key-id",
            aws_secret_access_key="fake-secret-key",
            aws_session_token="fake-session-token",
            region_name="us-east-1",
        )
        return state

    def test_assume_role_with_all_digit_external_id(self):
        # The external ID is often an AWS account ID, i.e. all digits.
        state = self._run_with_assumed_role(
            {
                "cluster_identifier": _ALL_DIGITS["cluster_identifier"],
                "db_user": _ALL_DIGITS["db_user"],
            },
            "redshift",
            "get_cluster_credentials",
            {"DbUser": "IAM:3456789012", "DbPassword": "fake-temp-password"},
            {
                "DbUser": "3456789012",
                "DbName": "4567890123",
                "ClusterIdentifier": "1234567890",
            },
        )
        self.assertEqual("fake-temp-password", state.derived["p"])

    def test_assume_role_serverless(self):
        state = self._run_with_assumed_role(
            {"workgroup_name": _ALL_DIGITS["workgroup_name"]},
            "redshift-serverless",
            "get_credentials",
            {"dbUser": "IAMR:fake-role", "dbPassword": "fake-serverless-password"},
            {"workgroupName": "2345678901", "dbName": "4567890123"},
        )
        self.assertEqual("IAMR:fake-role", state.derived["u"])
        self.assertEqual("fake-serverless-password", state.derived["p"])
