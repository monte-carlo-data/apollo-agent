"""A custom image serves only the credential backends and storage types of its own cloud."""

import os
import tempfile
from pathlib import Path
from unittest import TestCase
from unittest.mock import patch

from apollo.agent.agent import Agent
from apollo.agent.clouds import (
    NO_CLOUD,
    CloudNotAvailableError,
    check_cloud_allowed,
    check_credentials_backend_allowed,
    get_image_cloud,
)
from apollo.agent.integrations import (
    INTEGRATION_NOT_AVAILABLE_ERROR_TYPE,
    IntegrationNotAvailableError,
    get_manifest,
    parse_manifest,
)
from apollo.agent.logging_utils import LoggingUtils
from apollo.common.agent.constants import (
    ATTRIBUTE_NAME_ERROR,
    ATTRIBUTE_NAME_ERROR_ATTRS,
    ATTRIBUTE_NAME_ERROR_TYPE,
    STORAGE_TYPE_AZURE,
    STORAGE_TYPE_GCS,
    STORAGE_TYPE_S3,
    STORAGE_TYPE_S3_COMPATIBLE,
)
from apollo.common.agent.env_vars import STORAGE_TYPE_ENV_VAR
from apollo.credentials.factory import (
    SELF_HOSTED_CREDENTIALS_AKV,
    SELF_HOSTED_CREDENTIALS_ASM,
    SELF_HOSTED_CREDENTIALS_ENV_VAR,
    SELF_HOSTED_CREDENTIALS_FILE,
    SELF_HOSTED_CREDENTIALS_GSM,
    SELF_HOSTED_CREDENTIALS_TYPE,
    SELF_HOSTED_CREDENTIALS_TYPES,
    CredentialsFactory,
)
from apollo.integrations.ctp.models import PipelineState, TransformStep
from apollo.integrations.ctp.transforms.resolve_azure_managed_identity_token import (
    ResolveAzureManagedIdentityTokenTransform,
)
from apollo.integrations.storage.factory import get_storage_client
from apollo.interfaces.generic.main import execute_agent_operation
from tests.platform_provider import TestPlatformProvider

_MARKER_PATH = "apollo.agent.clouds.CLOUD_MARKER_PATH"
_CUSTOM_BUILD_MARKER_PATH = "apollo.agent.custom_build.CUSTOM_BUILD_MARKER_PATH"
_NEUTRAL_CREDENTIALS = {SELF_HOSTED_CREDENTIALS_ENV_VAR, SELF_HOSTED_CREDENTIALS_FILE}
_STORAGE_TYPES = {
    STORAGE_TYPE_S3,
    STORAGE_TYPE_GCS,
    STORAGE_TYPE_AZURE,
    STORAGE_TYPE_S3_COMPATIBLE,
}
_NEUTRAL_STORAGE = {STORAGE_TYPE_S3_COMPATIBLE}


class _MarkerTestCase(TestCase):
    """Runs each test with a cloud marker file of its own (absent until `_write`)."""

    def setUp(self) -> None:
        self._dir = tempfile.TemporaryDirectory()
        self.addCleanup(self._dir.cleanup)
        self._marker = Path(self._dir.name) / "custom_build_cloud"
        self._custom_build = Path(self._dir.name) / "custom_build"
        for target, path in (
            (_MARKER_PATH, self._marker),
            (_CUSTOM_BUILD_MARKER_PATH, self._custom_build),
        ):
            patcher = patch(target, path)
            patcher.start()
            self.addCleanup(patcher.stop)

    def _write(self, content: str) -> None:
        """A custom image built for cloud `content`: both markers, as the build writes them."""
        self._custom_build.write_text("snowflake\n")
        self._marker.write_text(content)


class CloudManifestTests(TestCase):
    def test_clouds(self):
        self.assertEqual(["aws", "gcp", "azure"], list(get_manifest().clouds))

    def test_every_cloud_credentials_backend_has_one_owner(self):
        owners: dict[str, str] = {}
        for cloud in get_manifest().clouds.values():
            for credentials_type in cloud.credentials:
                self.assertNotIn(credentials_type, owners)
                owners[credentials_type] = cloud.name
        self.assertEqual(
            set(SELF_HOSTED_CREDENTIALS_TYPES) - _NEUTRAL_CREDENTIALS, set(owners)
        )
        self.assertEqual("azure", owners[SELF_HOSTED_CREDENTIALS_AKV])
        self.assertEqual("gcp", owners[SELF_HOSTED_CREDENTIALS_GSM])
        self.assertEqual("aws", owners[SELF_HOSTED_CREDENTIALS_ASM])

    def test_every_cloud_storage_type_has_one_owner(self):
        owners = [s for cloud in get_manifest().clouds.values() for s in cloud.storage]
        self.assertEqual(len(owners), len(set(owners)))
        self.assertEqual(_STORAGE_TYPES - _NEUTRAL_STORAGE, set(owners))

    def test_aws_runs_on_core(self):
        self.assertEqual((), get_manifest().clouds["aws"].imports)

    def test_parse_manifest_without_clouds(self):
        manifest = parse_manifest('[core]\nconnection_types = ["http"]\n')
        self.assertEqual({}, manifest.clouds)


class ImageCloudTests(_MarkerTestCase):
    def test_full_image_has_no_cloud(self):
        self.assertIsNone(get_image_cloud())

    def test_marker(self):
        for value in ("aws", "gcp", "azure", NO_CLOUD, " Azure\n"):
            with self.subTest(value=value):
                self._write(value)
                cloud = get_image_cloud()
                assert cloud is not None
                self.assertEqual(value.strip().lower(), cloud.name)
                self.assertEqual((), cloud.problems)

    def test_unknown_cloud_serves_none_and_is_reported(self):
        self._write("aws,gcp")
        cloud = get_image_cloud()
        assert cloud is not None
        self.assertEqual(NO_CLOUD, cloud.name)
        self.assertIn("unknown cloud", cloud.problems[0])

    def test_unreadable_marker_serves_none(self):
        self._custom_build.write_text("snowflake\n")
        self._marker.mkdir()
        cloud = get_image_cloud()
        assert cloud is not None
        self.assertEqual(NO_CLOUD, cloud.name)
        self.assertIn("Failed to read", cloud.problems[0])


class CredentialsBackendTests(_MarkerTestCase):
    def _service(self, credentials_type: str):
        return CredentialsFactory.get_credentials_service(
            {SELF_HOSTED_CREDENTIALS_TYPE: credentials_type}
        )

    def test_full_image_serves_every_backend(self):
        for credentials_type in SELF_HOSTED_CREDENTIALS_TYPES:
            with self.subTest(credentials_type=credentials_type):
                self.assertIsNotNone(self._service(credentials_type))

    def test_aws_image_refuses_azure_key_vault(self):
        self._write("aws")
        with self.assertRaises(CloudNotAvailableError) as context:
            self._service(SELF_HOSTED_CREDENTIALS_AKV)
        error = context.exception
        self.assertIsInstance(error, IntegrationNotAvailableError)
        self.assertEqual(
            "This agent image was built without Azure support (cloud-azure), so it cannot "
            "use self-hosted credentials of type azure_key_vault. A custom agent image serves "
            "only the cloud it was built for, here AWS. To use it, use a full agent image, or a "
            "proxied custom image built with MCD_CLOUD=azure.",
            str(error),
        )
        self.assertEqual(
            {
                "integration": "cloud-azure",
                "cloud": "azure",
                "image_cloud": "aws",
            },
            error.error_attrs,
        )

    def test_refused_before_the_sdk_is_imported(self):
        self._write("aws")
        with patch(
            "apollo.credentials.factory._azure_key_vault_service"
        ) as azure_key_vault_service:
            with patch.dict(
                SELF_HOSTED_CREDENTIALS_TYPES,
                {SELF_HOSTED_CREDENTIALS_AKV: azure_key_vault_service},
            ):
                with self.assertRaises(CloudNotAvailableError):
                    self._service(SELF_HOSTED_CREDENTIALS_AKV)
        azure_key_vault_service.assert_not_called()

    def test_each_cloud_serves_its_own_and_the_neutral_backends(self):
        allowed = {
            "aws": {SELF_HOSTED_CREDENTIALS_ASM},
            "gcp": {SELF_HOSTED_CREDENTIALS_GSM},
            "azure": {SELF_HOSTED_CREDENTIALS_AKV},
            NO_CLOUD: set(),
        }
        for cloud, own in allowed.items():
            self._write(cloud)
            for credentials_type in SELF_HOSTED_CREDENTIALS_TYPES:
                with self.subTest(cloud=cloud, credentials_type=credentials_type):
                    if credentials_type in own | _NEUTRAL_CREDENTIALS:
                        self.assertIsNotNone(self._service(credentials_type))
                    else:
                        with self.assertRaises(CloudNotAvailableError):
                            self._service(credentials_type)

    def test_missing_sdk_without_marker_becomes_the_clear_error(self):
        def missing_sdk():
            raise ModuleNotFoundError("No module named 'azure'", name="azure")

        with patch.dict(
            SELF_HOSTED_CREDENTIALS_TYPES, {SELF_HOSTED_CREDENTIALS_AKV: missing_sdk}
        ):
            with self.assertRaises(CloudNotAvailableError) as context:
                self._service(SELF_HOSTED_CREDENTIALS_AKV)
        self.assertEqual("azure", context.exception.missing_module)
        self.assertNotIn("here", str(context.exception))

    def test_missing_sdk_of_the_images_own_cloud_does_not_claim_another_cloud(self):
        # An azure image without its own Azure SDK is broken, not built for another cloud.
        def missing_sdk():
            raise ModuleNotFoundError("No module named 'azure'", name="azure")

        self._write("azure")
        with patch.dict(
            SELF_HOSTED_CREDENTIALS_TYPES, {SELF_HOSTED_CREDENTIALS_AKV: missing_sdk}
        ):
            with self.assertRaises(CloudNotAvailableError) as context:
                self._service(SELF_HOSTED_CREDENTIALS_AKV)
        self.assertNotIn("serves only the cloud", str(context.exception))
        self.assertIn("is missing the Azure SDK", str(context.exception))

    def test_missing_agent_module_is_not_rewritten(self):
        def broken():
            raise ModuleNotFoundError("No module named 'apollo.x'", name="apollo.x")

        with patch.dict(
            SELF_HOSTED_CREDENTIALS_TYPES, {SELF_HOSTED_CREDENTIALS_AKV: broken}
        ):
            with self.assertRaises(ModuleNotFoundError) as context:
                self._service(SELF_HOSTED_CREDENTIALS_AKV)
        self.assertNotIsInstance(context.exception, CloudNotAvailableError)

    def test_operation_response_has_the_refusal_error_type(self):
        # Without the "Failed to read self-hosted credentials:" prefix: the redactor reads
        # "credentials: <word>" as a secret and would replace the message's first word.
        self._write("aws")
        response = execute_agent_operation(
            "snowflake",
            "test",
            {
                "credentials": {
                    SELF_HOSTED_CREDENTIALS_TYPE: SELF_HOSTED_CREDENTIALS_AKV,
                    "vault_name": "fake-vault",
                    "secret_name": "fake-secret",
                },
                "operation": {"trace_id": "1", "commands": []},
            },
        )
        self.assertEqual(400, response.status_code)
        self.assertEqual(
            INTEGRATION_NOT_AVAILABLE_ERROR_TYPE,
            response.result[ATTRIBUTE_NAME_ERROR_TYPE],
        )
        self.assertEqual(
            "cloud-azure", response.result[ATTRIBUTE_NAME_ERROR_ATTRS]["integration"]
        )
        self.assertTrue(
            response.result[ATTRIBUTE_NAME_ERROR].startswith(
                "This agent image was built without Azure support (cloud-azure)"
            ),
            response.result[ATTRIBUTE_NAME_ERROR],
        )

    def test_validate_response_has_the_refusal_error_type(self):
        self._write("gcp")
        agent = Agent(LoggingUtils())
        response = agent.validate_self_hosted_credentials(
            "snowflake",
            {SELF_HOSTED_CREDENTIALS_TYPE: SELF_HOSTED_CREDENTIALS_ASM},
        )
        self.assertEqual(400, response.status_code)
        self.assertEqual(
            INTEGRATION_NOT_AVAILABLE_ERROR_TYPE,
            response.result[ATTRIBUTE_NAME_ERROR_TYPE],
        )
        self.assertTrue(
            response.result[ATTRIBUTE_NAME_ERROR].startswith(
                "This agent image was built without AWS support, so it cannot use"
            ),
            response.result[ATTRIBUTE_NAME_ERROR],
        )


class StorageTypeTests(_MarkerTestCase):
    def _client(self, storage_type: str):
        with patch.dict(os.environ, {STORAGE_TYPE_ENV_VAR: storage_type}):
            with patch(
                "apollo.integrations.storage.factory._storage_class"
            ) as storage_class:
                get_storage_client()
        return storage_class

    def test_each_cloud_serves_its_own_and_the_neutral_storage(self):
        allowed = {
            "aws": {STORAGE_TYPE_S3},
            "gcp": {STORAGE_TYPE_GCS},
            "azure": {STORAGE_TYPE_AZURE},
            NO_CLOUD: set(),
        }
        for cloud, own in allowed.items():
            self._write(cloud)
            for storage_type in _STORAGE_TYPES:
                with self.subTest(cloud=cloud, storage_type=storage_type):
                    if storage_type in own | _NEUTRAL_STORAGE:
                        self._client(storage_type).assert_called_once_with(storage_type)
                    else:
                        with self.assertRaises(CloudNotAvailableError) as context:
                            self._client(storage_type)
                        self.assertIn(
                            f"cannot use storage type {storage_type}",
                            str(context.exception),
                        )

    def test_refused_before_the_storage_sdk_is_imported(self):
        self._write("aws")
        with patch.dict(os.environ, {STORAGE_TYPE_ENV_VAR: STORAGE_TYPE_GCS}):
            with patch(
                "apollo.integrations.storage.factory._storage_class",
                side_effect=ModuleNotFoundError(
                    "No module named 'google'", name="google"
                ),
            ) as storage_class:
                with self.assertRaises(CloudNotAvailableError) as context:
                    get_storage_client()
        storage_class.assert_not_called()
        self.assertIsNone(context.exception.missing_module)

    def test_a_cloud_marker_without_the_custom_build_marker_is_ignored(self):
        # A stray cloud marker (a local file that reached a full image's build context) must
        # not turn a full image into a one-cloud one: only the build writes both markers.
        self._marker.write_text("aws")
        self._client(STORAGE_TYPE_GCS).assert_called_once_with(STORAGE_TYPE_GCS)

    def test_full_image_serves_every_storage_type(self):
        for storage_type in _STORAGE_TYPES:
            with self.subTest(storage_type=storage_type):
                self._client(storage_type).assert_called_once_with(storage_type)

    def test_missing_sdk_becomes_the_clear_error(self):
        with patch.dict(os.environ, {STORAGE_TYPE_ENV_VAR: STORAGE_TYPE_GCS}):
            with patch(
                "apollo.integrations.storage.factory._storage_class",
                side_effect=ModuleNotFoundError(
                    "No module named 'google'", name="google"
                ),
            ):
                with self.assertRaises(CloudNotAvailableError) as context:
                    get_storage_client()
        self.assertEqual("cloud-gcp", context.exception.integration)


class CloudFeatureTests(_MarkerTestCase):
    def test_check_cloud_allowed(self):
        check_cloud_allowed("azure", "a feature")  # full image
        self._write("azure")
        check_cloud_allowed("azure", "a feature")
        self._write("none")
        with self.assertRaises(CloudNotAvailableError) as context:
            check_cloud_allowed("azure", "a feature")
        self.assertIn("here no cloud", str(context.exception))

    def test_azure_managed_identity_is_refused_off_azure(self):
        self._write("aws")
        step = TransformStep(
            type="resolve_azure_managed_identity_token",
            input={"host": "srv.postgres.database.azure.com"},
            output={"password": "token"},
        )
        with patch("azure.identity.ManagedIdentityCredential") as credential:
            with self.assertRaises(CloudNotAvailableError) as context:
                ResolveAzureManagedIdentityTokenTransform().execute(
                    step, PipelineState(raw={}, context={})
                )
        credential.assert_not_called()
        self.assertIn("Azure managed identity authentication", str(context.exception))

    def test_azure_managed_identity_is_refused_before_the_sdk_import(self):
        # With the SDK import failing, a refusal raised before it has no missing module.
        self._write("aws")
        step = TransformStep(
            type="resolve_azure_managed_identity_token",
            input={"host": "srv.postgres.database.azure.com"},
            output={"password": "token"},
        )
        with patch.dict("sys.modules", {"azure.identity": None}):
            with self.assertRaises(CloudNotAvailableError) as context:
                ResolveAzureManagedIdentityTokenTransform().execute(
                    step, PipelineState(raw={}, context={})
                )
        self.assertIsNone(context.exception.missing_module)
        self.assertEqual("aws", context.exception.image_cloud)

    def test_azure_managed_identity_without_the_sdk_is_the_clear_error(self):
        # No marker (a full install that left cloud-azure out): the missing SDK is reported as
        # the cloud's refusal, not as a bare ModuleNotFoundError.
        step = TransformStep(
            type="resolve_azure_managed_identity_token",
            input={"host": "srv.postgres.database.azure.com"},
            output={"password": "token"},
        )
        with patch.dict("sys.modules", {"azure.identity": None}):
            with self.assertRaises(CloudNotAvailableError) as context:
                ResolveAzureManagedIdentityTokenTransform().execute(
                    step, PipelineState(raw={}, context={})
                )
        self.assertEqual("azure.identity", context.exception.missing_module)
        # Not a custom image: the remedy is the cloud's extra, not a rebuild.
        self.assertIn("install mcd-agent[cloud-azure]", str(context.exception))
        self.assertTrue(
            str(context.exception).startswith(
                "This agent image was built without Azure support (cloud-azure)"
            )
        )


class RefusalWordingTests(_MarkerTestCase):
    def test_aws_has_no_extra_and_names_the_remedy(self):
        # AWS runs on core (boto3): there is no cloud-aws extra to name.
        self._write("gcp")
        with self.assertRaises(CloudNotAvailableError) as context:
            check_credentials_backend_allowed(SELF_HOSTED_CREDENTIALS_ASM)
        message = str(context.exception)
        self.assertTrue(
            message.startswith("This agent image was built without AWS support,")
        )
        self.assertNotIn("cloud-aws", message)
        self.assertIn("MCD_CLOUD=aws", message)
        self.assertIn("full agent image", message)

    def test_cloud_with_an_extra_names_it_and_the_remedy(self):
        self._write("none")
        with self.assertRaises(CloudNotAvailableError) as context:
            check_credentials_backend_allowed(SELF_HOSTED_CREDENTIALS_AKV)
        message = str(context.exception)
        self.assertTrue(
            message.startswith(
                "This agent image was built without Azure support (cloud-azure),"
            )
        )
        self.assertIn("MCD_CLOUD=azure", message)


class CloudHealthTests(_MarkerTestCase):
    def test_health_reports_the_cloud_of_a_custom_image(self):
        self._write("gcp")
        agent = Agent(LoggingUtils())
        agent.platform_provider = TestPlatformProvider("test", {"key": "value"})
        platform_info = agent.health_information(trace_id="1").to_dict()[
            "platform_info"
        ]
        self.assertEqual("gcp", platform_info["custom_build_cloud"])

    def test_health_of_a_full_image_has_no_cloud(self):
        agent = Agent(LoggingUtils())
        agent.platform_provider = TestPlatformProvider("test", {"key": "value"})
        platform_info = agent.health_information(trace_id="1").to_dict()[
            "platform_info"
        ]
        self.assertNotIn("custom_build_cloud", platform_info)

    def test_health_reports_a_broken_cloud_marker_of_a_custom_image(self):
        self._write("mars")
        agent = Agent(LoggingUtils())
        agent.platform_provider = TestPlatformProvider("test", {"key": "value"})
        with tempfile.TemporaryDirectory() as directory:
            marker = Path(directory) / "custom_build"
            marker.write_text("snowflake")
            with patch("apollo.agent.custom_build.CUSTOM_BUILD_MARKER_PATH", marker):
                warnings = agent.health_information(trace_id="1").to_dict()["warnings"]
        self.assertIn(
            "Custom build cloud marker names an unknown cloud: 'mars'", warnings
        )
