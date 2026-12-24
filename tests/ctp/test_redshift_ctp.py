# tests/ctp/test_redshift_ctp.py
from unittest import TestCase
from unittest.mock import ANY, MagicMock, patch

import botocore.exceptions

from apollo.integrations.aws.aws_utils import AwsSession
from apollo.integrations.ctp.errors import CtpPipelineError

from apollo.integrations.ctp.defaults.redshift import REDSHIFT_DEFAULT_CTP
from apollo.integrations.ctp.pipeline import CtpPipeline
from apollo.integrations.ctp.registry import CtpRegistry


class TestRedshiftCtp(TestCase):
    def test_registered(self):
        self.assertIsNotNone(CtpRegistry.get("redshift"))

    def test_resolve_flat_credentials(self):
        result = CtpPipeline().execute(
            REDSHIFT_DEFAULT_CTP,
            {
                "host": "cluster.abc123.us-east-1.redshift.amazonaws.com",
                "port": "5439",
                "db_name": "dev",
                "user": "admin",
                "password": "secret",
            },
        )
        self.assertEqual(
            "cluster.abc123.us-east-1.redshift.amazonaws.com", result["host"]
        )
        self.assertEqual(5439, result["port"])
        self.assertEqual("dev", result["dbname"])
        self.assertEqual("admin", result["user"])
        self.assertEqual("secret", result["password"])
        # DC hardcoded keepalives
        self.assertEqual(1, result["keepalives"])
        self.assertEqual(30, result["keepalives_idle"])
        self.assertEqual(10, result["keepalives_interval"])
        self.assertEqual(5, result["keepalives_count"])

    def test_port_coerced_to_int(self):
        result = CtpPipeline().execute(
            REDSHIFT_DEFAULT_CTP,
            {"host": "h", "port": "5439", "db_name": "d", "user": "u", "password": "p"},
        )
        self.assertIsInstance(result["port"], int)

    def test_default_user_awsuser(self):
        result = CtpPipeline().execute(
            REDSHIFT_DEFAULT_CTP,
            {"host": "h", "port": 5439, "db_name": "d", "password": "p"},
        )
        self.assertEqual("awsuser", result["user"])

    def test_default_port_5439(self):
        result = CtpPipeline().execute(
            REDSHIFT_DEFAULT_CTP,
            {"host": "h", "db_name": "d", "user": "u", "password": "p"},
        )
        self.assertEqual(5439, result["port"])

    def test_statement_timeout_from_query_timeout(self):
        result = CtpPipeline().execute(
            REDSHIFT_DEFAULT_CTP,
            {
                "host": "h",
                "db_name": "d",
                "user": "u",
                "password": "p",
                "query_timeout_in_seconds": 30,
            },
        )
        self.assertEqual("-c statement_timeout=30000", result["options"])

    def test_no_options_without_query_timeout(self):
        result = CtpPipeline().execute(
            REDSHIFT_DEFAULT_CTP,
            {"host": "h", "db_name": "d", "user": "u", "password": "p"},
        )
        self.assertNotIn("options", result)

    def test_dbname_fallback_variants(self):
        # Accepts db_name, dbname, or database
        for key in ("db_name", "dbname", "database"):
            result = CtpPipeline().execute(
                REDSHIFT_DEFAULT_CTP,
                {"host": "h", "port": 5439, key: "mydb", "user": "u", "password": "p"},
            )
            self.assertEqual("mydb", result["dbname"], f"failed for key={key}")


_TRANSFORM = "apollo.integrations.ctp.transforms.resolve_redshift_credentials"

# DC -> agent wire for IAM auth (contract C4): no password, no custom ctp_config.
_IAM_PROVISIONED = {
    "host": "fake-cluster.abc123.us-east-1.redshift.amazonaws.com",
    "port": 5439,
    "dbname": "fakedb",
    "auth_type": "iam",
    "db_user": "fake_db_user",
    "aws_region": "us-east-1",
    "cluster_identifier": "fake-cluster",
    "connect_timeout": 15,
}
_IAM_SERVERLESS = {
    "host": "fake-wg.000000000000.us-east-1.redshift-serverless.amazonaws.com",
    "port": 5439,
    "dbname": "fakedb",
    "auth_type": "iam",
    "aws_region": "us-east-1",
    "workgroup_name": "fake-wg",
}
_FAKE_ROLE = "arn:aws:iam::000000000000:role/fake-role"


class TestRedshiftCtpIam(TestCase):
    def setUp(self):
        boto3_patch = patch(f"{_TRANSFORM}.boto3")
        assume_patch = patch(f"{_TRANSFORM}.assume_role")
        self.mock_boto3 = boto3_patch.start()
        self.mock_assume = assume_patch.start()
        self.addCleanup(boto3_patch.stop)
        self.addCleanup(assume_patch.stop)
        self.mock_assume.return_value = AwsSession(
            "fake-access-key", "fake-secret-key", "fake-session-token"
        )
        self.redshift = MagicMock()
        self.redshift.get_cluster_credentials.return_value = {
            "DbUser": "IAM:fake_db_user",
            "DbPassword": "fake-temp-password",
        }
        self.redshift.get_cluster_credentials_with_iam.return_value = {
            "DbUser": "IAMR:fake-role",
            "DbPassword": "fake-iam-identity-password",
        }
        self.serverless = MagicMock()
        self.serverless.get_credentials.return_value = {
            "dbUser": "IAMR:fake-role",
            "dbPassword": "fake-serverless-password",
        }
        self.mock_boto3.Session.return_value.client.side_effect = lambda service, **_: {
            "redshift": self.redshift,
            "redshift-serverless": self.serverless,
        }[service]

    def _resolve(self, connect_args, **kwargs):
        return CtpRegistry.resolve(
            "redshift", {"connect_args": connect_args, "autocommit": True}, **kwargs
        )["connect_args"]

    def test_iam_provisioned(self):
        result = self._resolve(_IAM_PROVISIONED)
        self.redshift.get_cluster_credentials.assert_called_once_with(
            DbUser="fake_db_user", DbName="fakedb", ClusterIdentifier="fake-cluster"
        )
        self.mock_boto3.Session.assert_called_once_with(
            botocore_session=ANY, region_name="us-east-1"
        )
        self.mock_assume.assert_not_called()
        self.assertEqual("IAM:fake_db_user", result["user"])
        self.assertEqual("fake-temp-password", result["password"])
        self.assertEqual(
            "fake-cluster.abc123.us-east-1.redshift.amazonaws.com", result["host"]
        )
        self.assertEqual("fakedb", result["dbname"])
        self.assertEqual(15, result["connect_timeout"])
        self.assertEqual(1, result["keepalives"])
        # IAM-only inputs are not passed to psycopg2.
        for key in ("auth_type", "db_user", "aws_region", "cluster_identifier"):
            self.assertNotIn(key, result)

    def test_iam_provisioned_without_db_user(self):
        # db_user is optional (C4): the IAM identity becomes the database user.
        for auth_type, extra in (
            ("iam", {}),
            ("iam_assume_role", {"assumable_role": _FAKE_ROLE}),
        ):
            self.redshift.reset_mock()
            connect_args = {k: v for k, v in _IAM_PROVISIONED.items() if k != "db_user"}
            result = self._resolve({**connect_args, "auth_type": auth_type, **extra})
            self.redshift.get_cluster_credentials_with_iam.assert_called_once_with(
                ClusterIdentifier="fake-cluster", DbName="fakedb"
            )
            self.redshift.get_cluster_credentials.assert_not_called()
            self.assertEqual("IAMR:fake-role", result["user"])
            self.assertEqual("fake-iam-identity-password", result["password"])

    def test_iam_provisioned_with_db_user_unchanged(self):
        self._resolve(_IAM_PROVISIONED)
        self.redshift.get_cluster_credentials.assert_called_once()
        self.redshift.get_cluster_credentials_with_iam.assert_not_called()

    def test_iam_serverless(self):
        result = self._resolve(_IAM_SERVERLESS)
        self.serverless.get_credentials.assert_called_once_with(
            workgroupName="fake-wg", dbName="fakedb"
        )
        self.redshift.get_cluster_credentials.assert_not_called()
        self.assertEqual("IAMR:fake-role", result["user"])
        self.assertEqual("fake-serverless-password", result["password"])
        self.assertNotIn("workgroup_name", result)

    def test_iam_assume_role(self):
        result = self._resolve(
            {
                **_IAM_PROVISIONED,
                "auth_type": "iam_assume_role",
                "assumable_role": _FAKE_ROLE,
                "external_id": "fake-external-id",
            }
        )
        self.mock_assume.assert_called_once()
        self.assertEqual(_FAKE_ROLE, self.mock_assume.call_args.args[0])
        kwargs = self.mock_assume.call_args.kwargs
        self.assertEqual("fake-external-id", kwargs["external_id"])
        self.assertEqual("us-east-1", kwargs["region_name"])
        self.assertEqual("fake-temp-password", result["password"])
        for key in ("assumable_role", "external_id"):
            self.assertNotIn(key, result)

    def test_iam_assume_role_without_role_fails_clearly(self):
        with self.assertRaises(CtpPipelineError) as ctx:
            self._resolve({**_IAM_PROVISIONED, "auth_type": "iam_assume_role"})
        self.assertIn("assumable_role", str(ctx.exception))

    def test_iam_without_region_fails_clearly(self):
        connect_args = {k: v for k, v in _IAM_PROVISIONED.items() if k != "aws_region"}
        with self.assertRaises(CtpPipelineError) as ctx:
            self._resolve(connect_args)
        self.assertIn("aws_region", str(ctx.exception))

    def test_iam_db_name_aliases(self):
        for key in ("db_name", "dbname", "database"):
            self.redshift.reset_mock()
            connect_args = {k: v for k, v in _IAM_PROVISIONED.items() if k != "dbname"}
            result = self._resolve({**connect_args, key: "otherdb"})
            self.assertEqual("otherdb", result["dbname"])
            self.assertEqual(
                "otherdb",
                self.redshift.get_cluster_credentials.call_args.kwargs["DbName"],
            )

    def test_iam_ignores_a_static_password(self):
        result = self._resolve({**_IAM_PROVISIONED, "password": "fake-static"})
        self.assertEqual("fake-temp-password", result["password"])

    def test_password_auth_type_uses_static_password(self):
        result = self._resolve(
            {
                "host": "h",
                "dbname": "d",
                "user": "u",
                "password": "fake-pw",
                "auth_type": "password",
            }
        )
        self.assertEqual("fake-pw", result["password"])
        self.assertEqual("u", result["user"])
        self.mock_boto3.Session.assert_not_called()

    def test_unknown_auth_type_fails_clearly(self):
        # A typo or wrong case must not fall back to "'password' is undefined".
        for auth_type in ("IAM", "kerberos"):
            with self.assertRaises(CtpPipelineError) as ctx:
                self._resolve({**_IAM_PROVISIONED, "auth_type": auth_type})
            self.assertIn("unsupported 'auth_type'", str(ctx.exception))
        self.mock_boto3.Session.assert_not_called()

    def test_unknown_auth_type_with_password_resolves_as_on_main(self):
        # main ignored auth_type, so a password payload with any other value connected
        # with its password; keep that (the collector itself only sends known values).
        result = self._resolve(
            {
                "host": "h",
                "dbname": "d",
                "user": "u",
                "password": "fake-pw",
                "auth_type": "Password",
            }
        )
        self.assertEqual("fake-pw", result["password"])
        self.assertEqual("u", result["user"])
        self.mock_boto3.Session.assert_not_called()

    def test_unknown_auth_type_without_password_names_auth_type(self):
        with self.assertRaises(CtpPipelineError) as ctx:
            self._resolve({"host": "h", "dbname": "d", "auth_type": "Password"})
        self.assertIn("unsupported 'auth_type'", str(ctx.exception))

    def test_iam_with_assumable_role_is_rejected(self):
        with self.assertRaises(CtpPipelineError) as ctx:
            self._resolve({**_IAM_PROVISIONED, "assumable_role": _FAKE_ROLE})
        self.assertIn("assumable_role", str(ctx.exception))
        self.mock_boto3.Session.assert_not_called()
        self.mock_assume.assert_not_called()

    def test_all_digit_values_reach_aws_as_strings(self):
        self._resolve(
            {
                **_IAM_PROVISIONED,
                "auth_type": "iam_assume_role",
                "assumable_role": _FAKE_ROLE,
                "external_id": "123456789012",
                "db_user": "12345",
                "cluster_identifier": "67890",
                "dbname": "2024",
            }
        )
        self.assertEqual(
            "123456789012", self.mock_assume.call_args.kwargs["external_id"]
        )
        self.redshift.get_cluster_credentials.assert_called_once_with(
            DbUser="12345", DbName="2024", ClusterIdentifier="67890"
        )

    def test_null_or_empty_auth_type_uses_static_password(self):
        for auth_type in (None, ""):
            result = self._resolve(
                {
                    "host": "h",
                    "dbname": "d",
                    "password": "fake-pw",
                    "auth_type": auth_type,
                }
            )
            self.assertEqual("fake-pw", result["password"])
        self.mock_boto3.Session.assert_not_called()

    def test_no_auth_type_uses_static_password(self):
        # Older collectors: no auth_type, behavior unchanged and no AWS call.
        result = self._resolve({"host": "h", "dbname": "d", "password": "fake-pw"})
        self.assertEqual("fake-pw", result["password"])
        self.assertEqual("awsuser", result["user"])
        self.mock_boto3.Session.assert_not_called()

    def test_no_auth_type_without_password_still_fails(self):
        # Unchanged: without auth_type the default CTP needs a password.
        with self.assertRaises(Exception):
            self._resolve(
                {k: v for k, v in _IAM_PROVISIONED.items() if k != "auth_type"}
            )
        self.mock_boto3.Session.assert_not_called()

    def test_custom_ctp_config_unchanged(self):
        # Connection Auth Rules: a custom ctp_config replaces the default steps, so
        # the default IAM step doesn't run even with auth_type present.
        ctp_config = {
            "steps": [
                {
                    "type": "resolve_redshift_credentials",
                    "input": {
                        "cluster_identifier": "{{ raw.cluster_identifier }}",
                        "db_user": "{{ raw.db_user }}",
                        "db_name": "{{ raw.dbname }}",
                        "aws_region": "{{ raw.aws_region }}",
                        "assumable_role": "{{ raw.assumable_role }}",
                    },
                    "output": {"user": "fed_user", "password": "fed_password"},
                }
            ],
            "mapper": {
                "host": "{{ raw.host }}",
                "port": "{{ raw.port }}",
                "dbname": "{{ raw.dbname }}",
                "user": "{{ derived.fed_user }}",
                "password": "{{ derived.fed_password }}",
            },
        }
        connect_args = {k: v for k, v in _IAM_PROVISIONED.items() if k != "auth_type"}
        result = CtpRegistry.resolve_custom(
            "redshift",
            {"connect_args": {**connect_args, "assumable_role": _FAKE_ROLE}},
            ctp_config,
        )["connect_args"]
        self.redshift.get_cluster_credentials.assert_called_once()
        self.mock_assume.assert_called_once()
        self.assertEqual("fake-temp-password", result["password"])
        self.assertEqual("IAM:fake_db_user", result["user"])

    def test_access_denied_does_not_leak(self):
        error = botocore.exceptions.ClientError(
            {
                "Error": {
                    "Code": "AccessDenied",
                    "Message": f"{_FAKE_ROLE} fake_db_user",
                }
            },
            "GetClusterCredentials",
        )
        self.redshift.get_cluster_credentials.side_effect = error
        with self.assertRaises(CtpPipelineError) as ctx:
            self._resolve(_IAM_PROVISIONED)
        self.assertIn("AccessDenied", str(ctx.exception))
        self.assertNotIn(_FAKE_ROLE, str(ctx.exception))
        self.assertNotIn("fake_db_user", str(ctx.exception))
