import os
from functools import cached_property, lru_cache
from typing import Optional

import boto3
from botocore.config import Config

from apollo.common.agent.env_vars import (
    STORAGE_BUCKET_NAME_ENV_VAR,
    STORAGE_ENDPOINT_URL_ENV_VAR,
    STORAGE_ACCESS_KEY_ENV_VAR,
    STORAGE_SECRET_KEY_ENV_VAR,
)
from apollo.common.agent.models import AgentConfigurationError
from apollo.integrations.aws.aws_utils import create_botocore_session
from apollo.integrations.s3.s3_base_reader_writer import (
    S3BaseReaderWriter,
    convert_s3_errors,
)

# Read the key from a file instead of the env var, e.g. a mounted Kubernetes Secret.
STORAGE_ACCESS_KEY_FILE_ENV_VAR = f"{STORAGE_ACCESS_KEY_ENV_VAR}_FILE"
STORAGE_SECRET_KEY_FILE_ENV_VAR = f"{STORAGE_SECRET_KEY_ENV_VAR}_FILE"


@lru_cache(maxsize=1)
def _aws_session() -> boto3.Session:
    """
    boto3 1.36+ adds a CRC32 to every upload by default, over HTTPS as an aws-chunked trailer,
    and asks for a checksum on every read. Some S3-compatible storage rejects those requests,
    so by default send checksums only where the API requires one. The SigV4 signature still
    covers the body. `AWS_REQUEST_CHECKSUM_CALCULATION` and `AWS_RESPONSE_CHECKSUM_VALIDATION`
    (or the shared AWS config) win over this default.
    """
    return boto3.Session(
        botocore_session=create_botocore_session(
            request_checksum_calculation="when_required",
            response_checksum_validation="when_required",
        )
    )


class S3CompatibleReaderWriter(S3BaseReaderWriter):
    """
    The implementation of S3-compatible storage client used in the agent. This class
    supports any S3-compatible storage backend (MinIO, Ceph, DigitalOcean Spaces, etc.)
    by extending S3BaseReaderWriter and configuring boto3 clients with a custom endpoint
    URL and credentials from environment variables or the files they name (see `_read_key`).
    """

    def __init__(self, prefix: Optional[str] = None):
        bucket_name = os.getenv(STORAGE_BUCKET_NAME_ENV_VAR)
        if not bucket_name:
            raise AgentConfigurationError(
                f"Bucket not configured, {STORAGE_BUCKET_NAME_ENV_VAR} env var expected"
            )

        endpoint_url = os.getenv(STORAGE_ENDPOINT_URL_ENV_VAR)
        if not endpoint_url:
            raise AgentConfigurationError(
                f"S3-compatible storage endpoint not configured, {STORAGE_ENDPOINT_URL_ENV_VAR} env var expected"
            )

        access_key = _read_key(
            "access key", STORAGE_ACCESS_KEY_ENV_VAR, STORAGE_ACCESS_KEY_FILE_ENV_VAR
        )
        secret_key = _read_key(
            "secret key", STORAGE_SECRET_KEY_ENV_VAR, STORAGE_SECRET_KEY_FILE_ENV_VAR
        )

        self._endpoint_url = endpoint_url
        self._access_key = access_key
        self._secret_key = secret_key

        super().__init__(bucket_name=bucket_name, prefix=prefix)

    @cached_property
    def s3_client(self):
        """
        Creates a new S3-compatible client configured with the custom endpoint URL
        and the storage keys.
        """
        return _aws_session().client(
            "s3",
            endpoint_url=self._endpoint_url,
            aws_access_key_id=self._access_key,
            aws_secret_access_key=self._secret_key,
        )

    @cached_property
    def s3_regional_client(self):
        """
        Creates a new S3-compatible client initialized with the custom endpoint URL,
        required for pre-signed urls. S3-compatible storage uses the same endpoint for all operations.
        """
        config = Config(signature_version="s3v4")
        return _aws_session().client(
            "s3",
            endpoint_url=self._endpoint_url,
            aws_access_key_id=self._access_key,
            aws_secret_access_key=self._secret_key,
            config=config,
        )

    @cached_property
    def s3_resource(self):
        """
        Creates a new S3-compatible resource configured with the custom endpoint URL
        and the storage keys.
        """
        return _aws_session().resource(
            "s3",
            endpoint_url=self._endpoint_url,
            aws_access_key_id=self._access_key,
            aws_secret_access_key=self._secret_key,
        )

    @convert_s3_errors
    def download_file(self, key: str, download_path: str) -> None:
        if self._is_empty(key):
            _write_empty_file(download_path)
        else:
            super().download_file(key, download_path)

    @convert_s3_errors
    def managed_download(self, key: str, download_path: str):
        if self._is_empty(key):
            _write_empty_file(download_path)
        else:
            super().managed_download(key, download_path)

    def _is_empty(self, key: str) -> bool:
        """
        Without response checksum validation, s3transfer starts every download with a ranged
        GET. A range on an empty object is a 416, which s3transfer accepts only with AWS's own
        error code (`InvalidRange`), so empty objects must not get that far.
        """
        response = self.s3_client.head_object(
            Bucket=self._bucket_name, Key=self._apply_prefix(key)
        )
        return response["ContentLength"] == 0

    def is_bucket_private(self) -> bool:
        """
        For S3-compatible storage, we skip the check and assume the bucket is private.
        """
        return True

    def _get_s3_client_with_config(self, config: Config):
        """
        Returns a client for S3-compatible storage with the provided configuration, used to create clients
        with a different connect_timeout and max_attempts when testing connectivity to
        S3-compatible storage endpoints.
        """
        return _aws_session().client(
            "s3",
            endpoint_url=self._endpoint_url,
            aws_access_key_id=self._access_key,
            aws_secret_access_key=self._secret_key,
            config=config,
        )


def _write_empty_file(path: str) -> None:
    with open(path, "wb"):
        pass


def _read_key(name: str, env_var: str, file_env_var: str) -> str:
    """
    Key from the file named by file_env_var (whitespace stripped), else from env_var.
    Setting both is an error.
    """
    path = os.getenv(file_env_var)
    if path:
        if os.getenv(env_var):
            raise AgentConfigurationError(
                f"S3-compatible storage {name}: set {env_var} or {file_env_var}, not both"
            )
        try:
            with open(path, encoding="utf-8") as f:
                key = f.read().strip()
        except OSError as exc:
            raise AgentConfigurationError(
                f"S3-compatible storage {name} file from {file_env_var} could not be read: {exc}"
            ) from exc
        except UnicodeDecodeError:
            # The exception text quotes file bytes, so leave it out.
            raise AgentConfigurationError(
                f"S3-compatible storage {name} file from {file_env_var} is not valid UTF-8"
            ) from None
        if not key:
            raise AgentConfigurationError(
                f"S3-compatible storage {name} file from {file_env_var} is empty"
            )
        return key

    key = os.getenv(env_var)
    if not key:
        raise AgentConfigurationError(
            f"S3-compatible storage {name} not configured, {env_var} or {file_env_var} env var expected"
        )
    return key
