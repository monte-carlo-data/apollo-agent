import hashlib
import io
import os
import tempfile
from unittest import TestCase
from unittest.mock import patch, ANY, Mock
from urllib.parse import urlparse

from botocore.awsrequest import AWSResponse, HeadersDict
from botocore.httpsession import URLLib3Session

from apollo.agent.agent import Agent
from apollo.common.agent.constants import (
    ATTRIBUTE_NAME_RESULT,
    ATTRIBUTE_NAME_ERROR,
)
from apollo.common.agent.env_vars import (
    STORAGE_BUCKET_NAME_ENV_VAR,
    STORAGE_PREFIX_ENV_VAR,
    STORAGE_TYPE_ENV_VAR,
    STORAGE_ENDPOINT_URL_ENV_VAR,
    STORAGE_ACCESS_KEY_ENV_VAR,
    STORAGE_SECRET_KEY_ENV_VAR,
)
from apollo.agent.logging_utils import LoggingUtils
from apollo.common.agent.models import AgentConfigurationError
from apollo.integrations.aws.aws_utils import default_aws_session, get_boto_config
from apollo.integrations.s3.s3_base_reader_writer import S3BaseReaderWriter
from apollo.integrations.s3.s3_reader_writer import S3ReaderWriter
from apollo.integrations.storage.base_storage_client import BaseStorageClient
from apollo.integrations.s3_compatible.s3_compatible_reader_writer import (
    STORAGE_ACCESS_KEY_FILE_ENV_VAR,
    STORAGE_SECRET_KEY_FILE_ENV_VAR,
    S3CompatibleReaderWriter,
    _aws_session,
)

_TEST_BUCKET_NAME = "test_bucket"
_TEST_ENDPOINT_URL = "http://localhost:9000"
_TEST_ACCESS_KEY = "minioadmin"
_TEST_SECRET_KEY = "minioadmin"


class StorageS3CompatibleTests(TestCase):
    def setUp(self) -> None:
        self._agent = Agent(LoggingUtils())

    @patch.dict(
        os.environ,
        {
            STORAGE_BUCKET_NAME_ENV_VAR: _TEST_BUCKET_NAME,
            STORAGE_PREFIX_ENV_VAR: "",
            STORAGE_TYPE_ENV_VAR: "S3_COMPATIBLE",
            STORAGE_ENDPOINT_URL_ENV_VAR: _TEST_ENDPOINT_URL,
            STORAGE_ACCESS_KEY_ENV_VAR: _TEST_ACCESS_KEY,
            STORAGE_SECRET_KEY_ENV_VAR: _TEST_SECRET_KEY,
        },
    )
    @patch.object(S3CompatibleReaderWriter, "s3_client")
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
            STORAGE_TYPE_ENV_VAR: "S3_COMPATIBLE",
            STORAGE_ENDPOINT_URL_ENV_VAR: _TEST_ENDPOINT_URL,
            STORAGE_ACCESS_KEY_ENV_VAR: _TEST_ACCESS_KEY,
            STORAGE_SECRET_KEY_ENV_VAR: _TEST_SECRET_KEY,
        },
    )
    @patch.object(S3CompatibleReaderWriter, "s3_client")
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
            STORAGE_TYPE_ENV_VAR: "S3_COMPATIBLE",
            STORAGE_ENDPOINT_URL_ENV_VAR: _TEST_ENDPOINT_URL,
            STORAGE_ACCESS_KEY_ENV_VAR: _TEST_ACCESS_KEY,
            STORAGE_SECRET_KEY_ENV_VAR: _TEST_SECRET_KEY,
        },
    )
    @patch("apollo.integrations.s3_compatible.s3_compatible_reader_writer._aws_session")
    def test_client_configured_with_endpoint_and_credentials(self, mock_session):
        rw = S3CompatibleReaderWriter()
        _ = rw.s3_client
        mock_session.return_value.client.assert_called_with(
            "s3",
            endpoint_url=_TEST_ENDPOINT_URL,
            aws_access_key_id=_TEST_ACCESS_KEY,
            aws_secret_access_key=_TEST_SECRET_KEY,
        )

    @patch.dict(
        os.environ,
        {
            STORAGE_BUCKET_NAME_ENV_VAR: _TEST_BUCKET_NAME,
            STORAGE_PREFIX_ENV_VAR: "",
            STORAGE_TYPE_ENV_VAR: "S3_COMPATIBLE",
            STORAGE_ENDPOINT_URL_ENV_VAR: _TEST_ENDPOINT_URL,
            STORAGE_ACCESS_KEY_ENV_VAR: _TEST_ACCESS_KEY,
            STORAGE_SECRET_KEY_ENV_VAR: _TEST_SECRET_KEY,
        },
    )
    @patch("apollo.integrations.s3_compatible.s3_compatible_reader_writer._aws_session")
    def test_regional_client(self, mock_session):
        rw = S3CompatibleReaderWriter()
        _ = rw.s3_regional_client
        mock_session.return_value.client.assert_called_with(
            "s3",
            endpoint_url=_TEST_ENDPOINT_URL,
            aws_access_key_id=_TEST_ACCESS_KEY,
            aws_secret_access_key=_TEST_SECRET_KEY,
            config=ANY,
        )
        self.assertEqual(
            "s3v4",
            mock_session.return_value.client.call_args[1]["config"].signature_version,
        )

    @patch.dict(
        os.environ,
        {
            STORAGE_BUCKET_NAME_ENV_VAR: _TEST_BUCKET_NAME,
            STORAGE_PREFIX_ENV_VAR: "",
            STORAGE_TYPE_ENV_VAR: "S3_COMPATIBLE",
            STORAGE_ENDPOINT_URL_ENV_VAR: _TEST_ENDPOINT_URL,
            STORAGE_ACCESS_KEY_ENV_VAR: _TEST_ACCESS_KEY,
            STORAGE_SECRET_KEY_ENV_VAR: _TEST_SECRET_KEY,
        },
    )
    @patch("apollo.integrations.s3_compatible.s3_compatible_reader_writer._aws_session")
    def test_resource_configured_with_endpoint_and_credentials(self, mock_session):
        rw = S3CompatibleReaderWriter()
        _ = rw.s3_resource
        mock_session.return_value.resource.assert_called_with(
            "s3",
            endpoint_url=_TEST_ENDPOINT_URL,
            aws_access_key_id=_TEST_ACCESS_KEY,
            aws_secret_access_key=_TEST_SECRET_KEY,
        )

    def test_missing_bucket_name(self):
        with patch.dict(
            os.environ,
            {
                STORAGE_PREFIX_ENV_VAR: "",
                STORAGE_TYPE_ENV_VAR: "S3_COMPATIBLE",
                STORAGE_ENDPOINT_URL_ENV_VAR: _TEST_ENDPOINT_URL,
                STORAGE_ACCESS_KEY_ENV_VAR: _TEST_ACCESS_KEY,
                STORAGE_SECRET_KEY_ENV_VAR: _TEST_SECRET_KEY,
            },
            clear=False,
        ):
            with self.assertRaises(AgentConfigurationError) as context:
                S3CompatibleReaderWriter()
            self.assertIn(STORAGE_BUCKET_NAME_ENV_VAR, str(context.exception))

    def test_missing_endpoint_url(self):
        with patch.dict(
            os.environ,
            {
                STORAGE_BUCKET_NAME_ENV_VAR: _TEST_BUCKET_NAME,
                STORAGE_PREFIX_ENV_VAR: "",
                STORAGE_TYPE_ENV_VAR: "S3_COMPATIBLE",
                STORAGE_ACCESS_KEY_ENV_VAR: _TEST_ACCESS_KEY,
                STORAGE_SECRET_KEY_ENV_VAR: _TEST_SECRET_KEY,
            },
            clear=False,
        ):
            with self.assertRaises(AgentConfigurationError) as context:
                S3CompatibleReaderWriter()
            self.assertIn(STORAGE_ENDPOINT_URL_ENV_VAR, str(context.exception))

    def test_missing_access_key(self):
        with patch.dict(
            os.environ,
            {
                STORAGE_BUCKET_NAME_ENV_VAR: _TEST_BUCKET_NAME,
                STORAGE_PREFIX_ENV_VAR: "",
                STORAGE_TYPE_ENV_VAR: "S3_COMPATIBLE",
                STORAGE_ENDPOINT_URL_ENV_VAR: _TEST_ENDPOINT_URL,
                STORAGE_SECRET_KEY_ENV_VAR: _TEST_SECRET_KEY,
            },
            clear=False,
        ):
            with self.assertRaises(AgentConfigurationError) as context:
                S3CompatibleReaderWriter()
            self.assertIn(STORAGE_ACCESS_KEY_ENV_VAR, str(context.exception))

    def test_missing_secret_key(self):
        with patch.dict(
            os.environ,
            {
                STORAGE_BUCKET_NAME_ENV_VAR: _TEST_BUCKET_NAME,
                STORAGE_PREFIX_ENV_VAR: "",
                STORAGE_TYPE_ENV_VAR: "S3_COMPATIBLE",
                STORAGE_ENDPOINT_URL_ENV_VAR: _TEST_ENDPOINT_URL,
                STORAGE_ACCESS_KEY_ENV_VAR: _TEST_ACCESS_KEY,
            },
            clear=False,
        ):
            with self.assertRaises(AgentConfigurationError) as context:
                S3CompatibleReaderWriter()
            self.assertIn(STORAGE_SECRET_KEY_ENV_VAR, str(context.exception))


class S3CompatibleKeysFromFilesTests(TestCase):
    def setUp(self) -> None:
        self._dir = tempfile.TemporaryDirectory()
        self._access_key_file = os.path.join(self._dir.name, "access-key")
        self._secret_key_file = os.path.join(self._dir.name, "secret-key")
        self._write(self._access_key_file, "file-access-key\n")
        self._write(self._secret_key_file, "file-secret-key\n")
        self._env = {
            STORAGE_BUCKET_NAME_ENV_VAR: _TEST_BUCKET_NAME,
            STORAGE_ENDPOINT_URL_ENV_VAR: _TEST_ENDPOINT_URL,
            STORAGE_ACCESS_KEY_FILE_ENV_VAR: self._access_key_file,
            STORAGE_SECRET_KEY_FILE_ENV_VAR: self._secret_key_file,
        }

    def tearDown(self) -> None:
        self._dir.cleanup()

    @staticmethod
    def _write(path: str, content: str) -> None:
        with open(path, "w") as f:
            f.write(content)

    def _env_without_key_vars(self) -> dict:
        env = {
            k: v
            for k, v in os.environ.items()
            if k not in (STORAGE_ACCESS_KEY_ENV_VAR, STORAGE_SECRET_KEY_ENV_VAR)
        }
        env.update(self._env)
        return env

    @patch("apollo.integrations.s3_compatible.s3_compatible_reader_writer._aws_session")
    def test_keys_read_from_files(self, mock_session):
        with patch.dict(os.environ, self._env_without_key_vars(), clear=True):
            S3CompatibleReaderWriter().s3_client
        mock_session.return_value.client.assert_called_with(
            "s3",
            endpoint_url=_TEST_ENDPOINT_URL,
            aws_access_key_id="file-access-key",
            aws_secret_access_key="file-secret-key",
        )

    @patch("apollo.integrations.s3_compatible.s3_compatible_reader_writer._aws_session")
    def test_new_reader_reads_current_file(self, mock_session):
        with patch.dict(os.environ, self._env_without_key_vars(), clear=True):
            S3CompatibleReaderWriter().s3_client
            self._write(self._secret_key_file, "rotated-secret-key")
            S3CompatibleReaderWriter().s3_client
        self.assertEqual(
            "rotated-secret-key",
            mock_session.return_value.client.call_args.kwargs["aws_secret_access_key"],
        )

    def test_missing_file(self):
        os.remove(self._secret_key_file)
        with patch.dict(os.environ, self._env_without_key_vars(), clear=True):
            with self.assertRaises(AgentConfigurationError) as context:
                S3CompatibleReaderWriter()
        self.assertIn(STORAGE_SECRET_KEY_FILE_ENV_VAR, str(context.exception))

    def test_empty_file(self):
        self._write(self._access_key_file, "\n")
        with patch.dict(os.environ, self._env_without_key_vars(), clear=True):
            with self.assertRaises(AgentConfigurationError) as context:
                S3CompatibleReaderWriter()
        self.assertIn(STORAGE_ACCESS_KEY_FILE_ENV_VAR, str(context.exception))

    def test_file_not_utf8(self):
        with open(self._secret_key_file, "wb") as f:
            f.write(b"\xff\xfe\x00not-utf8")
        with patch.dict(os.environ, self._env_without_key_vars(), clear=True):
            with self.assertRaises(AgentConfigurationError) as context:
                S3CompatibleReaderWriter()
        self.assertIn(STORAGE_SECRET_KEY_FILE_ENV_VAR, str(context.exception))
        self.assertNotIn("not-utf8", str(context.exception))

    def test_file_and_env_var_both_set(self):
        env = self._env_without_key_vars()
        env[STORAGE_ACCESS_KEY_ENV_VAR] = _TEST_ACCESS_KEY
        with patch.dict(os.environ, env, clear=True):
            with self.assertRaises(AgentConfigurationError) as context:
                S3CompatibleReaderWriter()
        self.assertIn(STORAGE_ACCESS_KEY_FILE_ENV_VAR, str(context.exception))
        self.assertIn(STORAGE_ACCESS_KEY_ENV_VAR, str(context.exception))


_MB = 1024 * 1024
_CHECKSUM_CONFIG_ENV = "AWS_REQUEST_CHECKSUM_CALCULATION"
_VALIDATION_CONFIG_ENV = "AWS_RESPONSE_CHECKSUM_VALIDATION"
_DOWNLOAD_METHODS = ("download_file", "managed_download")


class _RawBody(io.BytesIO):
    def stream(self, *_, **__):
        yield self.read()


class _FakeStore:
    """
    Answers botocore's HTTP requests from `objects` and records them. Like some S3-compatible
    storage, it refuses a range on an empty object with a 416 whose code isn't AWS's
    `InvalidRange`.
    """

    def __init__(self, objects: dict[str, bytes] | None = None):
        self._objects = objects or {}
        self.requests = []

    def send(self, request) -> AWSResponse:
        self.requests.append(request)
        headers = {"ETag": '"etag"'}
        status, body = 200, b""
        if request.method in ("GET", "HEAD"):
            key = urlparse(request.url).path.removeprefix("/test-bucket/")
            if key not in self._objects:
                status, body = 404, b"<Error><Code>NoSuchKey</Code></Error>"
            else:
                status, body = self._get(self._objects[key], request, headers)
        headers["Content-Length"] = str(len(body))
        if request.method == "HEAD":
            body = b""
        return AWSResponse(request.url, status, HeadersDict(headers), _RawBody(body))

    @staticmethod
    def _get(content: bytes, request, headers: dict[str, str]) -> tuple[int, bytes]:
        range_header = _headers(request).get("range")
        if not range_header:
            return 200, content
        first, last = range_header.removeprefix("bytes=").split("-")
        start = int(first)
        if start >= len(content):
            return 416, b"<Error><Code>RangeNotSatisfiable</Code></Error>"
        part = content[start : int(last) + 1 if last else None]
        end = start + len(part) - 1
        headers["Content-Range"] = f"bytes {start}-{end}/{len(content)}"
        return 206, part


def _headers(request) -> dict[str, str]:
    return {
        k.lower(): v.decode() if isinstance(v, bytes) else v
        for k, v in request.headers.items()
    }


class _S3RequestsTestCase(TestCase):
    """Builds real clients: a mocked boto3 can't show what goes on the wire."""

    reader_class: type[S3BaseReaderWriter]
    env: dict[str, str]

    def setUp(self):
        env = {k: v for k, v in os.environ.items() if not k.startswith("AWS_")}
        env.update(
            {
                STORAGE_BUCKET_NAME_ENV_VAR: "test-bucket",
                "AWS_DEFAULT_REGION": "us-east-1",
                "AWS_CONFIG_FILE": os.devnull,
                "AWS_SHARED_CREDENTIALS_FILE": os.devnull,
                **self.env,
            }
        )
        env_patch = patch.dict(os.environ, env, clear=True)
        env_patch.start()
        self.addCleanup(env_patch.stop)
        for session in (_aws_session, default_aws_session):
            session.cache_clear()
            self.addCleanup(session.cache_clear)
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self._path = os.path.join(tmp.name, "file")

    def _run(self, call, store: _FakeStore) -> list:
        with patch.object(
            URLLib3Session, "send", lambda _, request: store.send(request)
        ):
            call(self.reader_class())
        return store.requests

    def _download(self, method: str, content: bytes) -> list[tuple]:
        """
        Downloads an object with `content`, checks the file, and returns the method, Range
        and checksum mode of each request (sorted: parts are fetched in parallel).
        """
        requests = self._run(
            lambda rw: getattr(rw, method)("key", self._path),
            _FakeStore({"key": content}),
        )
        with open(self._path, "rb") as f:
            self.assertEqual(content, f.read())
        return sorted(
            (
                request.method,
                _headers(request).get("range", ""),
                _headers(request).get("x-amz-checksum-mode", ""),
            )
            for request in requests
        )


class S3CompatibleRequestsTests(_S3RequestsTestCase):
    """
    boto3 1.36+ sends a CRC32 with every upload, over HTTPS as an aws-chunked trailer, and
    some S3-compatible storage rejects it.
    """

    reader_class = S3CompatibleReaderWriter
    env = {
        STORAGE_ENDPOINT_URL_ENV_VAR: "https://storage.example.test",
        STORAGE_ACCESS_KEY_ENV_VAR: "fake-access-key",
        STORAGE_SECRET_KEY_ENV_VAR: "fake-secret-key",
    }

    @staticmethod
    def _clients() -> dict:
        rw = S3CompatibleReaderWriter()
        return {
            "s3_client": rw.s3_client,
            "s3_regional_client": rw.s3_regional_client,
            "s3_resource": rw.s3_resource.meta.client,
            "with_config": rw._get_s3_client_with_config(
                get_boto_config(connect_timeout=1, max_attempts=1)
            ),
        }

    def _assert_checksum_settings(self, calculation: str, validation: str):
        for name, client in self._clients().items():
            with self.subTest(name):
                config = client.meta.config
                self.assertEqual(calculation, config.request_checksum_calculation)
                self.assertEqual(validation, config.response_checksum_validation)

    def test_every_client_uses_checksums_only_when_required(self):
        self._assert_checksum_settings("when_required", "when_required")

    def test_clients_keep_their_own_config(self):
        clients = self._clients()
        self.assertEqual(
            "s3v4", clients["s3_regional_client"].meta.config.signature_version
        )
        self.assertEqual(1, clients["with_config"].meta.config.connect_timeout)
        self.assertEqual("standard", clients["with_config"].meta.config.retries["mode"])

    def test_checksum_env_vars_win(self):
        with patch.dict(os.environ, {_CHECKSUM_CONFIG_ENV: "when_supported"}):
            self._assert_checksum_settings("when_supported", "when_required")
        with patch.dict(os.environ, {_VALIDATION_CONFIG_ENV: "when_supported"}):
            self._assert_checksum_settings("when_required", "when_supported")

    def test_checksum_shared_config_wins(self):
        with open(self._path, "w") as f:
            f.write(
                "[default]\n"
                "request_checksum_calculation = when_supported\n"
                "response_checksum_validation = when_supported\n"
            )
        with patch.dict(os.environ, {"AWS_CONFIG_FILE": self._path}):
            self._assert_checksum_settings("when_supported", "when_supported")

    def _assert_plain_upload(self, request, content: bytes):
        headers = _headers(request)
        self.assertNotIn("content-encoding", headers)
        self.assertNotIn("transfer-encoding", headers)
        self.assertEqual([], [k for k in headers if k.startswith("x-amz-checksum")])
        self.assertNotIn("x-amz-trailer", headers)
        self.assertNotIn("x-amz-sdk-checksum-algorithm", headers)
        # without a checksum, the signature is what covers the body
        self.assertEqual(
            hashlib.sha256(content).hexdigest(), headers["x-amz-content-sha256"]
        )

    def test_write_sends_a_plain_body(self):
        (request,) = self._run(lambda rw: rw.write("key", b"content"), _FakeStore())
        self.assertEqual("PUT", request.method)
        self._assert_plain_upload(request, b"content")

    def test_upload_file_sends_a_plain_body(self):
        with open(self._path, "wb") as f:
            f.write(b"content")
        (request,) = self._run(
            lambda rw: rw.upload_file("key", self._path), _FakeStore()
        )
        self.assertEqual("PUT", request.method)
        self._assert_plain_upload(request, b"content")

    def test_write_sends_a_checksum_when_the_customer_asks(self):
        with patch.dict(os.environ, {_CHECKSUM_CONFIG_ENV: "when_supported"}):
            (request,) = self._run(lambda rw: rw.write("key", b"content"), _FakeStore())
        self.assertEqual("CRC32", _headers(request)["x-amz-sdk-checksum-algorithm"])

    def test_read_does_not_ask_for_a_checksum(self):
        (request,) = self._run(lambda rw: rw.read("key"), _FakeStore({"key": b"x"}))
        self.assertNotIn("x-amz-checksum-mode", _headers(request))

    def test_downloads(self):
        for method in _DOWNLOAD_METHODS:
            with self.subTest(method):
                self.assertEqual([("HEAD", "", "")], self._download(method, b""))
                self.assertEqual(
                    [("GET", "bytes=0-8388607", ""), ("HEAD", "", "")],
                    self._download(method, b"content"),
                )
                self.assertEqual(
                    [
                        ("GET", "bytes=0-8388607", ""),
                        ("GET", "bytes=16777216-", ""),
                        ("GET", "bytes=8388608-16777215", ""),
                        ("HEAD", "", ""),
                    ],
                    self._download(method, os.urandom(17 * _MB)),
                )

    def test_downloads_with_validation_leave_the_head_to_s3transfer(self):
        with patch.dict(os.environ, {_VALIDATION_CONFIG_ENV: "when_supported"}):
            for method in _DOWNLOAD_METHODS:
                for content in (b"", b"content"):
                    with self.subTest(method=method, content=content):
                        self.assertEqual(
                            [("GET", "", "ENABLED"), ("HEAD", "", "")],
                            self._download(method, content),
                        )

    def test_empty_download_uses_the_prefix(self):
        store = _FakeStore({"mcd/key": b""})
        with patch.object(
            self, "reader_class", lambda: S3CompatibleReaderWriter("mcd")
        ):
            for method in _DOWNLOAD_METHODS:
                with self.subTest(method):
                    self._run(lambda rw: getattr(rw, method)("key", self._path), store)
                    self.assertEqual(0, os.path.getsize(self._path))

    def test_empty_download_replaces_an_existing_file(self):
        with open(self._path, "wb") as f:
            f.write(b"old content")
        self._run(
            lambda rw: rw.download_file("key", self._path), _FakeStore({"key": b""})
        )
        self.assertEqual(0, os.path.getsize(self._path))

    def test_download_of_a_missing_object(self):
        for method in _DOWNLOAD_METHODS:
            with self.subTest(method), self.assertRaises(
                BaseStorageClient.NotFoundError
            ):
                self._run(
                    lambda rw: getattr(rw, method)("key", self._path), _FakeStore()
                )


class S3RequestsTests(_S3RequestsTestCase):
    """`MCD_STORAGE=S3`, which can also point at other storage through AWS_ENDPOINT_URL."""

    reader_class = S3ReaderWriter
    env = {
        "AWS_ENDPOINT_URL": "https://storage.example.test",
        "AWS_ACCESS_KEY_ID": "fake-access-key",
        "AWS_SECRET_ACCESS_KEY": "fake-secret-key",
    }

    def test_downloads_are_boto3s_own_by_default(self):
        for method in _DOWNLOAD_METHODS:
            with self.subTest(method):
                for content in (b"", b"content"):
                    self.assertEqual(
                        [("GET", "", "ENABLED"), ("HEAD", "", "")],
                        self._download(method, content),
                    )
                self.assertEqual(
                    [
                        ("GET", "bytes=0-8388607", "ENABLED"),
                        ("GET", "bytes=16777216-", "ENABLED"),
                        ("GET", "bytes=8388608-16777215", "ENABLED"),
                        ("HEAD", "", ""),
                    ],
                    self._download(method, os.urandom(17 * _MB)),
                )

    def test_downloads_with_a_botocore_without_checksum_settings(self):
        # mcd-agent is also installed as a library, where botocore can be older than 1.36
        client = Mock()
        client.meta.config = Mock(spec=["connect_timeout"])
        rw = S3ReaderWriter()
        with patch.object(S3ReaderWriter, "s3_client", client), patch.object(
            S3ReaderWriter, "s3_resource", Mock(meta=Mock(client=client))
        ):
            rw.download_file("key", self._path)
            rw.managed_download("key", self._path)
        client.head_object.assert_not_called()
        client.download_file.assert_called_once()
        client.download_fileobj.assert_called_once()

    def test_empty_download_without_validation(self):
        with patch.dict(os.environ, {_VALIDATION_CONFIG_ENV: "when_required"}):
            for method in _DOWNLOAD_METHODS:
                with self.subTest(method):
                    self.assertEqual([("HEAD", "", "")], self._download(method, b""))
