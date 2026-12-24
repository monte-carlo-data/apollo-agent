import os
import tempfile
from datetime import timedelta
from unittest import TestCase
from unittest.mock import Mock, patch

from botocore.config import Config
from botocore.httpsession import URLLib3Session
from botocore.session import Session

from apollo.common.agent.env_vars import STORAGE_BUCKET_NAME_ENV_VAR
from apollo.integrations.aws.aws_utils import (
    AwsSession,
    assume_role,
    create_botocore_session,
    default_aws_session,
    get_sts_client,
)
from apollo.integrations.aws.base_aws_proxy_client import BaseAwsProxyClient
from apollo.integrations.ctp.transforms.resolve_redshift_credentials import (
    _create_session,
)
from apollo.integrations.s3.s3_reader_writer import S3ReaderWriter

_ROLE = "arn:aws:iam::123456789012:role/narrow"
_STS_RESPONSE = {
    "Credentials": {
        "AccessKeyId": "AKIA_TEST",
        "SecretAccessKey": "secret",
        "SessionToken": "token",
    }
}


_GLOBAL_STS = "https://sts.amazonaws.com"
# STS endpoint without an explicit region, by ambient region, as botocore 1.35.99 resolved it.
_DEFAULT_STS_ENDPOINTS = {
    None: _GLOBAL_STS,
    **{
        region: _GLOBAL_STS
        for region in (
            "ap-northeast-1",
            "ap-south-1",
            "ap-southeast-1",
            "ap-southeast-2",
            "ca-central-1",
            "eu-central-1",
            "eu-north-1",
            "eu-west-1",
            "eu-west-2",
            "eu-west-3",
            "sa-east-1",
            "us-east-1",
            "us-east-2",
            "us-west-1",
            "us-west-2",
        )
    },
    "ap-northeast-2": "https://sts.ap-northeast-2.amazonaws.com",
    "eu-south-1": "https://sts.eu-south-1.amazonaws.com",
    "us-gov-west-1": "https://sts.us-gov-west-1.amazonaws.com",
    "cn-north-1": "https://sts.cn-north-1.amazonaws.com.cn",
}


@patch("apollo.integrations.aws.aws_utils.default_aws_session")
class TestAssumeRole(TestCase):
    def _sts(self, mock_session: Mock) -> Mock:
        sts = Mock()
        sts.assume_role.return_value = _STS_RESPONSE
        mock_session.return_value.client.return_value = sts
        return sts

    def test_returns_session_credentials(self, mock_session: Mock):
        self._sts(mock_session)

        session = assume_role(_ROLE)

        self.assertEqual(AwsSession("AKIA_TEST", "secret", "token"), session)
        mock_session.return_value.client.assert_called_once_with("sts", config=None)

    def test_config_is_passed_to_the_sts_client(self, mock_session: Mock):
        self._sts(mock_session)
        config = Config(connect_timeout=3, read_timeout=3)

        assume_role(_ROLE, config=config)

        mock_session.return_value.client.assert_called_once_with("sts", config=config)

    def test_explicit_session_name_and_external_id(self, mock_session: Mock):
        sts = self._sts(mock_session)

        assume_role(_ROLE, external_id="ext", session_name="mcd_mcp_abc")

        sts.assume_role.assert_called_once_with(
            RoleArn=_ROLE, RoleSessionName="mcd_mcp_abc", ExternalId="ext"
        )

    def test_default_session_name_is_unique_and_external_id_omitted(
        self, mock_session: Mock
    ):
        sts = self._sts(mock_session)

        assume_role(_ROLE)
        assume_role(_ROLE)

        first, second = [c.kwargs for c in sts.assume_role.call_args_list]
        self.assertNotIn("ExternalId", first)
        self.assertTrue(first["RoleSessionName"].startswith("mcd_"))
        self.assertNotEqual(first["RoleSessionName"], second["RoleSessionName"])

    def test_sts_errors_propagate(self, mock_session: Mock):
        sts = self._sts(mock_session)
        sts.assume_role.side_effect = RuntimeError("AccessDenied")

        with self.assertRaises(RuntimeError):
            assume_role(_ROLE)

    def test_base_aws_proxy_client_delegates(self, mock_session: Mock):
        sts = self._sts(mock_session)

        session = BaseAwsProxyClient._assume_role(
            assumable_role=_ROLE, external_id="ext"
        )

        self.assertEqual(AwsSession("AKIA_TEST", "secret", "token"), session)
        kwargs = sts.assume_role.call_args.kwargs
        self.assertEqual("ext", kwargs["ExternalId"])
        self.assertTrue(kwargs["RoleSessionName"].startswith("mcd_"))


# Fake static credentials: client construction resolves credentials, and without
# these a runner with no AWS credentials would probe instance metadata.
_AWS_ENV = {
    "AWS_ACCESS_KEY_ID": "fake-access-key",
    "AWS_SECRET_ACCESS_KEY": "fake-secret-key",
    "AWS_SESSION_TOKEN": "fake-session-token",
    "AWS_EC2_METADATA_DISABLED": "true",
    "AWS_CONFIG_FILE": os.devnull,
    "AWS_SHARED_CREDENTIALS_FILE": os.devnull,
}


def _aws_env(**extra: str | None):
    """os.environ with only our AWS_* variables, plus `extra` (None values are dropped)."""
    env = {k: v for k, v in os.environ.items() if not k.startswith("AWS_")}
    env.update(_AWS_ENV)
    env.update({k: v for k, v in extra.items() if v is not None})
    return patch.dict(os.environ, env, clear=True)


class TestGetStsClient(TestCase):
    def setUp(self):
        default_aws_session.cache_clear()
        self.addCleanup(default_aws_session.cache_clear)

    def test_without_region_keeps_the_botocore_1_35_endpoint(self):
        for setting in (None, "legacy"):
            for region, endpoint in _DEFAULT_STS_ENDPOINTS.items():
                with self.subTest(setting=setting, region=region), _aws_env(
                    AWS_DEFAULT_REGION=region, AWS_STS_REGIONAL_ENDPOINTS=setting
                ):
                    self.assertEqual(endpoint, get_sts_client().meta.endpoint_url)

    def test_without_region_the_regional_env_var_wins(self):
        for region, endpoint in (
            (None, _GLOBAL_STS),
            ("us-east-1", "https://sts.us-east-1.amazonaws.com"),
            ("ca-central-1", "https://sts.ca-central-1.amazonaws.com"),
        ):
            with self.subTest(region=region), _aws_env(
                AWS_DEFAULT_REGION=region, AWS_STS_REGIONAL_ENDPOINTS="regional"
            ):
                self.assertEqual(endpoint, get_sts_client().meta.endpoint_url)

    def test_without_region_the_shared_config_setting_wins(self):
        with tempfile.NamedTemporaryFile("w", suffix="_aws_config") as config_file:
            config_file.write("[default]\nsts_regional_endpoints = regional\n")
            config_file.flush()
            with _aws_env(
                AWS_DEFAULT_REGION="ca-central-1", AWS_CONFIG_FILE=config_file.name
            ):
                self.assertEqual(
                    "https://sts.ca-central-1.amazonaws.com",
                    get_sts_client().meta.endpoint_url,
                )

    def test_with_region_uses_the_regional_endpoint(self):
        # The global sts.amazonaws.com isn't reachable over PrivateLink, so an explicit
        # region is regional whatever the setting says.
        for setting in (None, "legacy", "regional"):
            for region, endpoint in (
                ("us-east-1", "https://sts.us-east-1.amazonaws.com"),
                ("ca-central-1", "https://sts.ca-central-1.amazonaws.com"),
                ("cn-north-1", "https://sts.cn-north-1.amazonaws.com.cn"),
            ):
                with self.subTest(setting=setting, region=region), _aws_env(
                    AWS_STS_REGIONAL_ENDPOINTS=setting
                ):
                    client = get_sts_client(region, config=Config(connect_timeout=3))
                    self.assertEqual(endpoint, client.meta.endpoint_url)
                    self.assertEqual(3, client.meta.config.connect_timeout)

    def test_explicit_region_does_not_change_the_default_client(self):
        with _aws_env(AWS_DEFAULT_REGION="ca-central-1"):
            self.assertEqual(
                "https://sts.ca-central-1.amazonaws.com",
                get_sts_client("ca-central-1").meta.endpoint_url,
            )
            self.assertEqual(_GLOBAL_STS, get_sts_client().meta.endpoint_url)

    def test_assume_role_with_region(self):
        with patch("apollo.integrations.aws.aws_utils.get_sts_client") as mock_get:
            mock_get.return_value.assume_role.return_value = _STS_RESPONSE
            assume_role(_ROLE, region_name="ca-central-1")
        mock_get.assert_called_once_with("ca-central-1", config=None)


class TestCreateBotocoreSession(TestCase):
    def test_settings_this_botocore_lacks_are_skipped(self):
        # mcd-agent is also installed as a library, where botocore can be older than 1.36
        name = "request_checksum_calculation"
        known = {k: v for k, v in Session.SESSION_VARIABLES.items() if k != name}
        with _aws_env(), patch.object(Session, "SESSION_VARIABLES", known):
            session = create_botocore_session(**{name: "when_required"})
            self.assertNotIn(name, session.session_var_map)
            self.assertEqual(
                "legacy", session.get_config_variable("sts_regional_endpoints")
            )


class TestAmbientCredentialsStsEndpoint(TestCase):
    """
    With a web identity token (EKS IAM roles for service accounts), boto3 itself calls
    STS to get the agent's credentials. Those calls keep the global endpoint too.
    """

    def setUp(self):
        default_aws_session.cache_clear()
        self.addCleanup(default_aws_session.cache_clear)

    def _sts_urls(self, call, setting: str | None = None) -> set[str]:
        urls: list[str] = []

        def send(_, request):
            urls.append(request.url)
            raise RuntimeError("no network in tests")

        with tempfile.NamedTemporaryFile("w") as token_file:
            token_file.write("fake-web-identity-token")
            token_file.flush()
            with _aws_env(
                AWS_DEFAULT_REGION="ca-central-1",
                AWS_ROLE_ARN=_ROLE,
                AWS_WEB_IDENTITY_TOKEN_FILE=token_file.name,
                AWS_STS_REGIONAL_ENDPOINTS=setting,
                **{STORAGE_BUCKET_NAME_ENV_VAR: "fake-bucket"},
            ), patch.object(URLLib3Session, "send", send):
                for key in (
                    "AWS_ACCESS_KEY_ID",
                    "AWS_SECRET_ACCESS_KEY",
                    "AWS_SESSION_TOKEN",
                ):
                    del os.environ[key]
                with self.assertRaises(RuntimeError):
                    call()
        return set(urls)

    @staticmethod
    def _calls():
        return {
            "storage": lambda: S3ReaderWriter().s3_client.list_buckets(),
            # with an endpoint of its own, so only the regional client gets credentials
            "storage presigned url": lambda: S3ReaderWriter().generate_presigned_url(
                "key", timedelta(seconds=60)
            ),
            "storage resource": lambda: S3ReaderWriter().s3_resource.meta.client.list_buckets(),
            "storage check": lambda: S3ReaderWriter().check_storage_access(),
            "aws connection": lambda: BaseAwsProxyClient(
                "s3", {"connect_args": {"aws_region": "ca-central-1"}}
            ).wrapped_client.list_buckets(),
            "redshift": lambda: _create_session(
                "ca-central-1", None, None, False, "step"
            )
            .client("redshift")
            .describe_clusters(),
        }

    def test_global_by_default(self):
        for name, call in self._calls().items():
            with self.subTest(name):
                default_aws_session.cache_clear()
                self.assertEqual({f"{_GLOBAL_STS}/"}, self._sts_urls(call))

    def test_regional_env_var_wins(self):
        for name, call in self._calls().items():
            with self.subTest(name):
                default_aws_session.cache_clear()
                self.assertEqual(
                    {"https://sts.ca-central-1.amazonaws.com/"},
                    self._sts_urls(call, "regional"),
                )
