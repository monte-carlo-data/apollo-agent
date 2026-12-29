import datetime
import os
from unittest import TestCase
from unittest.mock import patch, create_autospec, Mock, mock_open, ANY

from box import Box
from google.cloud.storage import Client, Bucket, Blob

from apollo.agent.agent import Agent
from apollo.common.agent.constants import (
    PLATFORM_GCP,
    ATTRIBUTE_NAME_RESULT,
    ATTRIBUTE_NAME_ERROR,
)
from apollo.common.agent.env_vars import (
    STORAGE_BUCKET_NAME_ENV_VAR,
    STORAGE_PREFIX_ENV_VAR,
    STORAGE_PREFIX_DEFAULT_VALUE,
    STORAGE_TYPE_ENV_VAR,
)
from apollo.agent.logging_utils import LoggingUtils
from apollo.agent.utils import AgentUtils
from apollo.integrations.aws.aws_utils import default_aws_session, get_boto_config
from apollo.integrations.s3.s3_reader_writer import S3ReaderWriter
from apollo.interfaces.cloudrun.metadata_service import (
    GCP_PLATFORM_INFO_KEY_SERVICE_NAME,
    GCP_PLATFORM_INFO_KEY_PROJECT_ID,
    GCP_PLATFORM_INFO_KEY_REGION,
)
from apollo.interfaces.cloudrun.platform import CloudRunPlatformProvider

_TEST_BUCKET_NAME = "test_bucket"


class StorageS3Tests(TestCase):
    def setUp(self) -> None:
        self._agent = Agent(LoggingUtils())

    @patch.dict(
        os.environ,
        {
            STORAGE_BUCKET_NAME_ENV_VAR: _TEST_BUCKET_NAME,
            STORAGE_PREFIX_ENV_VAR: "",
            STORAGE_TYPE_ENV_VAR: "S3",
        },
    )
    @patch.object(S3ReaderWriter, "s3_client")
    def test_list_objects(self, mock_s3_client):
        result = self._agent.execute_operation(
            "storage",
            "list_objects",
            {
                "trace_id": "1234",
                "skip_cache": True,
                "commands": [{"method": "list_objects"}],
            },
            credentials={},
        )
        self.assertIsNone(result.result.get(ATTRIBUTE_NAME_ERROR))

        mock_s3_client.list_objects_v2.assert_called_with(Bucket=_TEST_BUCKET_NAME)

    @patch.dict(
        os.environ,
        {
            STORAGE_BUCKET_NAME_ENV_VAR: _TEST_BUCKET_NAME,
            STORAGE_PREFIX_ENV_VAR: "",
            STORAGE_TYPE_ENV_VAR: "S3",
        },
    )
    @patch.object(S3ReaderWriter, "s3_client")
    def test_write(self, mock_s3_client):
        file_key = "test_file"
        result = self._agent.execute_operation(
            "storage",
            "write",
            {
                "trace_id": "1234",
                "skip_cache": True,
                "commands": [
                    {
                        "method": "write",
                        "kwargs": {"key": file_key, "obj_to_write": "test"},
                    }
                ],
            },
            credentials={},
        )
        self.assertIsNone(result.result.get(ATTRIBUTE_NAME_ERROR))

        mock_s3_client.put_object.assert_called_with(
            Bucket=_TEST_BUCKET_NAME,
            Key=file_key,
            Body="test",
        )

    @patch.dict(
        os.environ,
        {
            STORAGE_BUCKET_NAME_ENV_VAR: _TEST_BUCKET_NAME,
            STORAGE_PREFIX_ENV_VAR: "",
            STORAGE_TYPE_ENV_VAR: "S3",
        },
    )
    @patch("apollo.integrations.s3.s3_reader_writer.default_aws_session")
    def test_regional_client(self, mock_session):
        mock_boto_client = mock_session.return_value.client
        rw = S3ReaderWriter()
        _ = rw.s3_regional_client
        mock_boto_client.assert_called_with(
            "s3",
            endpoint_url=ANY,
            config=ANY,
        )
        self.assertEqual(
            "s3v4", mock_boto_client.call_args[1]["config"].signature_version
        )

    def test_clients_keep_the_sdk_checksum_defaults(self):
        # S3 needs a checksum or a Content-MD5 to upload under an Object Lock retention.
        env = {k: v for k, v in os.environ.items() if not k.startswith("AWS_")}
        env.update(
            {
                STORAGE_BUCKET_NAME_ENV_VAR: _TEST_BUCKET_NAME,
                "AWS_ACCESS_KEY_ID": "fake-access-key",
                "AWS_SECRET_ACCESS_KEY": "fake-secret-key",
                "AWS_DEFAULT_REGION": "us-east-1",
                "AWS_CONFIG_FILE": os.devnull,
                "AWS_SHARED_CREDENTIALS_FILE": os.devnull,
            }
        )
        default_aws_session.cache_clear()
        self.addCleanup(default_aws_session.cache_clear)
        with patch.dict(os.environ, env, clear=True):
            rw = S3ReaderWriter()
            clients = {
                "s3_client": rw.s3_client,
                "s3_regional_client": rw.s3_regional_client,
                "s3_resource": rw.s3_resource.meta.client,
                "with_config": rw._get_s3_client_with_config(
                    get_boto_config(connect_timeout=1, max_attempts=1)
                ),
            }
        for name, client in clients.items():
            with self.subTest(name):
                config = client.meta.config
                self.assertEqual("when_supported", config.request_checksum_calculation)
                self.assertEqual("when_supported", config.response_checksum_validation)
