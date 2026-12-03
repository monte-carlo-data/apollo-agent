"""End-to-end tests for POST /api/v1/self-hosted-credentials/validate/<connection_type>.

Exercises the wiring between the Flask route, the CredentialsFactory fetch
path (with mocked providers), and the schema validator. Every test goes
through the self-hosted-credentials wrapper because the endpoint rejects
inline credentials — that path-rejection itself is covered by a dedicated
test below.
"""

from __future__ import annotations

import json
import logging
from typing import Any
from unittest.mock import patch

import pytest


@pytest.fixture(scope="module")
def client():
    """Build a Flask test client, isolating the side effects of importing
    ``apollo.interfaces.generic.main``.

    The module mutates the root logger's handler formatters at import time
    (wrapping them with ``RedactFormatterWrapper``). pytest installs its
    own handlers for log capture; if we wrap them, subsequent test modules
    that emit ``logger.error("...%s", args)`` blow up inside pytest's
    log capture path. We snapshot and restore handler formatters around
    the import so the wrap doesn't leak past this test module.
    """
    root = logging.getLogger()
    saved = [(h, h.formatter) for h in root.handlers]
    try:
        from apollo.interfaces.generic.main import app  # noqa: PLC0415

        yield app.test_client()
    finally:
        for handler, formatter in saved:
            handler.setFormatter(formatter)


def _asm_envelope() -> dict[str, Any]:
    """Build a minimal AWS Secrets Manager wrapper around an arbitrary ARN.

    Tests pair this with ``patch("apollo.credentials.asm.SecretsManagerProxyClient")``
    to drive the mocked ``get_secret_string`` return / raise behavior.
    """
    return {
        "self_hosted_credentials_type": "aws_secrets_manager",
        "aws_secret": "arn:aws:secretsmanager:us-east-1:123:secret:foo",
    }


def _post_validate(client, connection_type: str, secret_payload: dict[str, Any]) -> Any:
    """Run the validate endpoint with the secret store returning ``secret_payload``.

    Stubs out the ASM proxy client; the request envelope is fixed. Returns
    the parsed JSON response (with ``__mcd_result__`` unwrapped).
    """
    body = {"credentials": _asm_envelope()}
    with patch("apollo.credentials.asm.SecretsManagerProxyClient") as mock_client:
        mock_client.return_value.get_secret_string.return_value = json.dumps(
            secret_payload
        )
        r = client.post(
            f"/api/v1/self-hosted-credentials/validate/{connection_type}", json=body
        )
    assert r.status_code == 200, r.get_data(as_text=True)
    return r.get_json()["__mcd_result__"]


def test_valid_snowflake_credentials(client):
    payload = _post_validate(
        client,
        "snowflake",
        {
            "connect_args": {
                "user": "USER",
                "account": "acct.us-east-1",
                "password": "secret",
            }
        },
    )
    assert payload["valid"] is True
    assert payload["connection_type"] == "snowflake"
    assert payload["errors"] == {}


def test_missing_required_field_returns_errors_at_200(client):
    payload = _post_validate(
        client,
        "snowflake",
        {"connect_args": {"user": "USER"}},
    )
    assert payload["valid"] is False
    assert "connect_args" in payload["errors"]


def test_unknown_connection_type_returns_400(client):
    r = client.post(
        "/api/v1/self-hosted-credentials/validate/bogus-connector",
        json={"credentials": _asm_envelope()},
    )
    assert r.status_code == 400


def test_malformed_body_returns_400(client):
    r = client.post(
        "/api/v1/self-hosted-credentials/validate/snowflake",
        data="not json",
        content_type="text/plain",
    )
    assert r.status_code == 400


def test_inline_credentials_without_wrapper_returns_400(client):
    # The endpoint is specifically for self-hosted credentials. Inline
    # credentials (no `self_hosted_credentials_type`) are rejected to
    # prevent the schema check from silently running outside the real
    # production fetch flow.
    body = {
        "credentials": {"connect_args": {"user": "u", "account": "a", "password": "p"}}
    }
    r = client.post("/api/v1/self-hosted-credentials/validate/snowflake", json=body)
    assert r.status_code == 400
    payload = r.get_json()
    assert "__mcd_error__" in payload
    assert "self_hosted_credentials_type" in payload["__mcd_error__"]


def test_aws_secrets_manager_fetch_failure_surfaces_as_400(client):
    # Simulate the customer's IAM role lacking GetSecretValue on the ARN.
    # The CredentialsFactory's ASM service wraps the underlying error into a
    # ValueError; the route catches it and returns the same __mcd_error__
    # envelope as execute_agent_operation.
    body = {"credentials": _asm_envelope()}
    with patch("apollo.credentials.asm.SecretsManagerProxyClient") as mock_client:
        mock_client.return_value.get_secret_string.side_effect = Exception(
            "AccessDeniedException: User is not authorized to perform: secretsmanager:GetSecretValue"
        )
        r = client.post("/api/v1/self-hosted-credentials/validate/snowflake", json=body)
    assert r.status_code == 400
    payload = r.get_json()
    assert "__mcd_error__" in payload
    assert "Failed to read self-hosted credentials" in payload["__mcd_error__"]
    assert "AccessDeniedException" in payload["__mcd_error__"]


def test_motherduck_string_form_accepted(client):
    # Docs document Motherduck connect_args as a string (DuckDB connection
    # string). The validator must accept it without parsing the string.
    payload = _post_validate(
        client,
        "motherduck",
        {"connect_args": "md:my_db?motherduck_token=abc123"},
    )
    assert payload["valid"] is True


def test_motherduck_dict_form_accepted(client):
    # The CTP also accepts a structured dict — validator covers both.
    payload = _post_validate(
        client,
        "motherduck",
        {"connect_args": {"db_name": "my_db", "token": "abc123"}},
    )
    assert payload["valid"] is True


def test_salesforce_crm_token_variant_only(client):
    payload = _post_validate(
        client,
        "salesforce-crm",
        {
            "connect_args": {
                "user": "user@example.com",
                "password": "pwd",
                "security_token": "tok",
            }
        },
    )
    assert payload["valid"] is True


def test_salesforce_crm_oauth_variant_only(client):
    payload = _post_validate(
        client,
        "salesforce-crm",
        {
            "connect_args": {
                "consumer_key": "ck",
                "consumer_secret": "cs",
                "domain": "myorg",
            }
        },
    )
    assert payload["valid"] is True


def test_salesforce_crm_no_variant_fails(client):
    payload = _post_validate(
        client,
        "salesforce-crm",
        {"connect_args": {"user": "user@example.com"}},
    )
    assert payload["valid"] is False
    # cerberus's oneof_schema flags the dict — every candidate variant is
    # listed under the connect_args error so the customer can see the choices.
    assert "connect_args" in payload["errors"]


def test_redshift_password_variant(client):
    # Monte Carlo-managed / username+password auth.
    payload = _post_validate(
        client,
        "redshift",
        {
            "connect_args": {
                "host": "cluster.abc.eu-west-1.redshift.amazonaws.com",
                "port": "5439",
                "dbname": "analytics",
                "user": "mc_user",
                "password": "pwd",
            }
        },
    )
    assert payload["valid"] is True
    assert payload["connection_type"] == "redshift"
    assert payload["errors"] == {}


def test_redshift_federated_variant_no_password(client):
    # IAM-federated (Connection Auth Rules): no static password — the agent
    # mints temporary credentials via GetClusterCredentials. Uses db_name
    # (the documented key) rather than dbname. This is the SUP-532 shape that
    # previously failed validation.
    payload = _post_validate(
        client,
        "redshift",
        {
            "connect_args": {
                "host": "cluster.abc.eu-west-1.redshift.amazonaws.com",
                "port": "5439",
                "db_name": "analytics",
                "cluster_identifier": "mc-cluster",
                "db_user": "mc_user",
                "aws_region": "eu-west-1",
            }
        },
    )
    assert payload["valid"] is True
    assert payload["errors"] == {}


def test_redshift_no_auth_variant_fails(client):
    # Neither a password nor the federated fields — matches no variant.
    payload = _post_validate(
        client,
        "redshift",
        {"connect_args": {"host": "cluster.abc.eu-west-1.redshift.amazonaws.com"}},
    )
    assert payload["valid"] is False
    assert "connect_args" in payload["errors"]


def test_redshift_ambiguous_both_variants_fails(client):
    # A secret carrying BOTH a static password and the federated fields matches
    # both oneof_schema variants — cerberus rejects it as ambiguous rather than
    # silently picking one. Pins the invariant documented on the schema.
    payload = _post_validate(
        client,
        "redshift",
        {
            "connect_args": {
                "host": "cluster.abc.eu-west-1.redshift.amazonaws.com",
                "port": "5439",
                "db_name": "analytics",
                "password": "pwd",
                "cluster_identifier": "mc-cluster",
                "db_user": "mc_user",
                "aws_region": "eu-west-1",
            }
        },
    )
    assert payload["valid"] is False
    assert "connect_args" in payload["errors"]


@pytest.mark.parametrize("db_key", ["db_name", "dbname", "database"])
def test_redshift_db_name_aliases_password_variant(client, db_key):
    # All three db-name aliases are accepted in the password variant.
    payload = _post_validate(
        client,
        "redshift",
        {
            "connect_args": {
                "host": "cluster.abc.eu-west-1.redshift.amazonaws.com",
                "port": "5439",
                db_key: "analytics",
                "user": "mc_user",
                "password": "pwd",
            }
        },
    )
    assert payload["valid"] is True
    assert payload["errors"] == {}


@pytest.mark.parametrize("db_key", ["db_name", "dbname", "database"])
def test_redshift_db_name_aliases_federated_variant(client, db_key):
    # All three db-name aliases are accepted in the federated variant too.
    payload = _post_validate(
        client,
        "redshift",
        {
            "connect_args": {
                "host": "cluster.abc.eu-west-1.redshift.amazonaws.com",
                "port": "5439",
                db_key: "analytics",
                "cluster_identifier": "mc-cluster",
                "db_user": "mc_user",
                "aws_region": "eu-west-1",
            }
        },
    )
    assert payload["valid"] is True
    assert payload["errors"] == {}


def test_redshift_federated_variant_optional_fields(client):
    # The optional IAM-role fields on the federated variant validate and don't
    # trip the schema (guards against a field-name typo in the schema).
    payload = _post_validate(
        client,
        "redshift",
        {
            "connect_args": {
                "host": "cluster.abc.eu-west-1.redshift.amazonaws.com",
                "port": "5439",
                "db_name": "analytics",
                "cluster_identifier": "mc-cluster",
                "db_user": "mc_user",
                "aws_region": "eu-west-1",
                "assumable_role": "arn:aws:iam::123456789012:role/mc-redshift",
                "external_id": "ext-123",
                "duration_seconds": 3600,
            }
        },
    )
    assert payload["valid"] is True
    assert payload["errors"] == {}


_RS_IAM_PROVISIONED = {
    "host": "cluster.abc.eu-west-1.redshift.amazonaws.com",
    "port": "5439",
    "dbname": "analytics",
    "auth_type": "iam",
    "db_user": "mc_user",
    "aws_region": "eu-west-1",
    "cluster_identifier": "mc-cluster",
}
_RS_IAM_SERVERLESS = {
    "host": "wg.000000000000.eu-west-1.redshift-serverless.amazonaws.com",
    "port": 5439,
    "dbname": "analytics",
    "auth_type": "iam",
    "aws_region": "eu-west-1",
    "workgroup_name": "mc-wg",
}


@pytest.mark.parametrize(
    "connect_args",
    [
        _RS_IAM_PROVISIONED,
        _RS_IAM_SERVERLESS,
        {
            **_RS_IAM_PROVISIONED,
            "auth_type": "iam_assume_role",
            "assumable_role": "arn:aws:iam::000000000000:role/fake-role",
            "external_id": "fake-external-id",
        },
        {
            **_RS_IAM_SERVERLESS,
            "auth_type": "iam_assume_role",
            "assumable_role": "arn:aws:iam::000000000000:role/fake-role",
        },
        # Provisioned without db_user: the IAM identity is the database user.
        {k: v for k, v in _RS_IAM_PROVISIONED.items() if k != "db_user"},
        {**_RS_IAM_PROVISIONED, "db_user": ""},
        # Serverless may carry a db_user; it is ignored.
        {**_RS_IAM_SERVERLESS, "db_user": "mc_user"},
        # Connect timeout / keepalive keys are accepted as unknown keys.
        {**_RS_IAM_PROVISIONED, "connect_timeout": 30, "keepalives_idle": 30},
        # auth_type "password" is the explicit password variant.
        {
            "host": "cluster.abc.eu-west-1.redshift.amazonaws.com",
            "dbname": "analytics",
            "user": "mc_user",
            "password": "fake-pwd",
            "auth_type": "password",
        },
        # A null or empty auth_type means password auth, as in the default CTP.
        {
            "host": "cluster.abc.eu-west-1.redshift.amazonaws.com",
            "dbname": "analytics",
            "user": "mc_user",
            "password": "fake-pwd",
            "auth_type": None,
        },
        {
            "host": "cluster.abc.eu-west-1.redshift.amazonaws.com",
            "dbname": "analytics",
            "user": "mc_user",
            "password": "fake-pwd",
            "auth_type": "",
        },
        # Any other auth_type with a password connects with the password, as on main.
        {
            "host": "cluster.abc.eu-west-1.redshift.amazonaws.com",
            "dbname": "analytics",
            "user": "mc_user",
            "password": "fake-pwd",
            "auth_type": "Password",
        },
        {**_RS_IAM_PROVISIONED, "duration_seconds": 900},
        {**_RS_IAM_PROVISIONED, "duration_seconds": "3600"},
    ],
    ids=[
        "iam-provisioned",
        "iam-serverless",
        "assume-role-provisioned",
        "assume-role-serverless",
        "provisioned-no-db-user",
        "provisioned-empty-db-user",
        "serverless-db-user",
        "timeouts",
        "password-auth-type",
        "password-null-auth-type",
        "password-empty-auth-type",
        "password-unknown-auth-type",
        "duration-min-int",
        "duration-max-string",
    ],
)
def test_redshift_iam_variants_valid(client, connect_args):
    payload = _post_validate(client, "redshift", {"connect_args": connect_args})
    assert payload["valid"] is True, payload["errors"]
    assert payload["errors"] == {}


@pytest.mark.parametrize(
    "connect_args",
    [
        # Both a cluster and a workgroup: ambiguous.
        {**_RS_IAM_PROVISIONED, "workgroup_name": "mc-wg"},
        # Serverless needs an explicit IAM auth_type.
        {k: v for k, v in _RS_IAM_SERVERLESS.items() if k != "auth_type"},
        # Serverless needs a region.
        {k: v for k, v in _RS_IAM_SERVERLESS.items() if k != "aws_region"},
        # Without auth_type (custom CTP configs) provisioned IAM needs db_user.
        {
            k: v
            for k, v in _RS_IAM_PROVISIONED.items()
            if k not in ("db_user", "auth_type")
        },
        # Unknown auth_type.
        {**_RS_IAM_PROVISIONED, "auth_type": "kerberos"},
        # iam connects as the agent's own role: a configured role is an error.
        {
            **_RS_IAM_PROVISIONED,
            "assumable_role": "arn:aws:iam::000000000000:role/fake",
        },
        {
            **{k: v for k, v in _RS_IAM_PROVISIONED.items() if k != "db_user"},
            "assumable_role": "arn:aws:iam::000000000000:role/fake",
        },
        {**_RS_IAM_SERVERLESS, "assumable_role": "arn:aws:iam::000000000000:role/fake"},
        # iam_assume_role needs the role.
        {**_RS_IAM_PROVISIONED, "auth_type": "iam_assume_role"},
        {**_RS_IAM_SERVERLESS, "auth_type": "iam_assume_role", "assumable_role": ""},
        # duration_seconds is 900-3600, as an integer or its string form.
        {**_RS_IAM_PROVISIONED, "duration_seconds": 1},
        {**_RS_IAM_PROVISIONED, "duration_seconds": 99999},
        {**_RS_IAM_PROVISIONED, "duration_seconds": "99999"},
        {**_RS_IAM_PROVISIONED, "duration_seconds": "abc"},
        {**_RS_IAM_PROVISIONED, "duration_seconds": True},
        # auth_type "password" without a password.
        {**_RS_IAM_PROVISIONED, "auth_type": "password"},
    ],
    ids=[
        "cluster-and-workgroup",
        "serverless-no-auth-type",
        "serverless-no-region",
        "provisioned-no-db-user-no-auth-type",
        "unknown-auth-type",
        "iam-provisioned-with-role",
        "iam-identity-with-role",
        "iam-serverless-with-role",
        "assume-role-without-role",
        "assume-role-empty-role",
        "duration-too-small",
        "duration-too-large",
        "duration-too-large-string",
        "duration-not-a-number",
        "duration-bool",
        "password-auth-type-no-password",
    ],
)
def test_redshift_iam_variants_invalid(client, connect_args):
    payload = _post_validate(client, "redshift", {"connect_args": connect_args})
    assert payload["valid"] is False
    assert "connect_args" in payload["errors"]


# -- custom connector tests ------------------------------------------------


def _custom_connector_schema() -> dict[str, Any]:
    """Schema returned by the platform for a hypothetical custom connector."""
    return {
        "connect_args": {
            "type": "dict",
            "required": True,
            "schema": {
                "host": {"type": "string", "required": True},
                "port": {"type": "integer", "required": True},
            },
        }
    }


def test_custom_connector_valid_credentials(client):
    with patch(
        "apollo.agent.agent.get_credentials_schema_for_connection_type",
        return_value=_custom_connector_schema(),
    ):
        payload = _post_validate(
            client,
            "custom-connector-abc1234",
            {"connect_args": {"host": "db.example.com", "port": 5432}},
        )
    assert payload["valid"] is True
    assert payload["connection_type"] == "custom-connector-abc1234"
    assert payload["errors"] == {}


def test_custom_connector_invalid_credentials(client):
    with patch(
        "apollo.agent.agent.get_credentials_schema_for_connection_type",
        return_value=_custom_connector_schema(),
    ):
        payload = _post_validate(
            client,
            "custom-connector-abc1234",
            {"connect_args": {"host": "db.example.com"}},
        )
    assert payload["valid"] is False
    assert "connect_args" in payload["errors"]
