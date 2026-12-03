import os
from unittest import TestCase
from unittest.mock import Mock, patch

from botocore.config import Config

from apollo.integrations.aws.aws_utils import AwsSession, assume_role, get_sts_client
from apollo.integrations.aws.base_aws_proxy_client import BaseAwsProxyClient

_ROLE = "arn:aws:iam::123456789012:role/narrow"
_STS_RESPONSE = {
    "Credentials": {
        "AccessKeyId": "AKIA_TEST",
        "SecretAccessKey": "secret",
        "SessionToken": "token",
    }
}


@patch("apollo.integrations.aws.aws_utils.boto3.client")
class TestAssumeRole(TestCase):
    def _sts(self, mock_client: Mock) -> Mock:
        sts = Mock()
        sts.assume_role.return_value = _STS_RESPONSE
        mock_client.return_value = sts
        return sts

    def test_returns_session_credentials(self, mock_client: Mock):
        self._sts(mock_client)

        session = assume_role(_ROLE)

        self.assertEqual(AwsSession("AKIA_TEST", "secret", "token"), session)
        mock_client.assert_called_once_with("sts", config=None)

    def test_config_is_passed_to_the_sts_client(self, mock_client: Mock):
        self._sts(mock_client)
        config = Config(connect_timeout=3, read_timeout=3)

        assume_role(_ROLE, config=config)

        mock_client.assert_called_once_with("sts", config=config)

    def test_explicit_session_name_and_external_id(self, mock_client: Mock):
        sts = self._sts(mock_client)

        assume_role(_ROLE, external_id="ext", session_name="mcd_mcp_abc")

        sts.assume_role.assert_called_once_with(
            RoleArn=_ROLE, RoleSessionName="mcd_mcp_abc", ExternalId="ext"
        )

    def test_default_session_name_is_unique_and_external_id_omitted(
        self, mock_client: Mock
    ):
        sts = self._sts(mock_client)

        assume_role(_ROLE)
        assume_role(_ROLE)

        first, second = [c.kwargs for c in sts.assume_role.call_args_list]
        self.assertNotIn("ExternalId", first)
        self.assertTrue(first["RoleSessionName"].startswith("mcd_"))
        self.assertNotEqual(first["RoleSessionName"], second["RoleSessionName"])

    def test_sts_errors_propagate(self, mock_client: Mock):
        sts = self._sts(mock_client)
        sts.assume_role.side_effect = RuntimeError("AccessDenied")

        with self.assertRaises(RuntimeError):
            assume_role(_ROLE)

    def test_base_aws_proxy_client_delegates(self, mock_client: Mock):
        sts = self._sts(mock_client)

        session = BaseAwsProxyClient._assume_role(
            assumable_role=_ROLE, external_id="ext"
        )

        self.assertEqual(AwsSession("AKIA_TEST", "secret", "token"), session)
        kwargs = sts.assume_role.call_args.kwargs
        self.assertEqual("ext", kwargs["ExternalId"])
        self.assertTrue(kwargs["RoleSessionName"].startswith("mcd_"))


# Fake static credentials: client construction resolves credentials, and without
# these a runner with no AWS credentials would probe instance metadata.
@patch.dict(
    os.environ,
    {
        "AWS_ACCESS_KEY_ID": "fake-access-key",
        "AWS_SECRET_ACCESS_KEY": "fake-secret-key",
        "AWS_SESSION_TOKEN": "fake-session-token",
        "AWS_EC2_METADATA_DISABLED": "true",
    },
)
class TestGetStsClient(TestCase):
    def test_without_region_uses_the_default_client(self):
        with patch("apollo.integrations.aws.aws_utils.boto3.client") as mock_client:
            get_sts_client()
        mock_client.assert_called_once_with("sts", config=None)

    def test_with_region_uses_the_regional_endpoint(self):
        # botocore's legacy default resolves STS to the global sts.amazonaws.com even
        # with a region, which isn't reachable over PrivateLink.
        for region, endpoint in (
            ("us-east-1", "https://sts.us-east-1.amazonaws.com"),
            ("ca-central-1", "https://sts.ca-central-1.amazonaws.com"),
            ("cn-north-1", "https://sts.cn-north-1.amazonaws.com.cn"),
        ):
            client = get_sts_client(region, config=Config(connect_timeout=3))
            self.assertEqual(endpoint, client.meta.endpoint_url)
            self.assertEqual(3, client.meta.config.connect_timeout)

    def test_regional_setting_does_not_leak_to_other_clients(self):
        import boto3

        before = boto3.client("sts", region_name="ca-central-1").meta.endpoint_url
        get_sts_client("ca-central-1")
        after = boto3.client("sts", region_name="ca-central-1").meta.endpoint_url
        self.assertEqual(before, after)

    def test_assume_role_with_region(self):
        with patch("apollo.integrations.aws.aws_utils.get_sts_client") as mock_get:
            mock_get.return_value.assume_role.return_value = _STS_RESPONSE
            assume_role(_ROLE, region_name="ca-central-1")
        mock_get.assert_called_once_with("ca-central-1", config=None)
