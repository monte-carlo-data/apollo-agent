import importlib
import importlib.util
import inspect
import os
import re
from pathlib import Path
from unittest import TestCase, addModuleCleanup
from unittest.mock import patch

from apollo.agent.agent import Agent
from apollo.agent.integrations import (
    INTEGRATION_NOT_AVAILABLE_ERROR_TYPE,
    MCD_INTEGRATIONS_ENV_VAR,
    IntegrationNotAvailableError,
    check_connection_type_allowed,
    get_manifest,
    get_selection,
    missing_driver_error,
    parse_manifest,
    parse_selection,
)
from apollo.agent.logging_utils import LoggingUtils
from apollo.agent.proxy_client_factory import (
    _CLIENT_FACTORY_MAPPING,
    ProxyClientFactory,
    get_native_connection_types,
)
from apollo.common.agent.constants import (
    ATTRIBUTE_NAME_ERROR,
    ATTRIBUTE_NAME_ERROR_ATTRS,
    ATTRIBUTE_NAME_ERROR_TYPE,
    ATTRIBUTE_NAME_RESULT,
)
from apollo.common.agent.models import AgentCommands
from apollo.credentials.env_var import ENV_VAR_NAME, EnvVarCredentialsService
from apollo.credentials.factory import (
    SELF_HOSTED_CREDENTIALS_ENV_VAR,
    SELF_HOSTED_CREDENTIALS_TYPE,
)
from tests.platform_provider import TestPlatformProvider
from tests.sample_proxy_client import SampleProxyClient

_NAME_PATTERN = re.compile(r"^[a-z0-9]+(-[a-z0-9]+)*$")
_CLIENT_IMPORT_PATTERN = re.compile(r"from (apollo\.integrations\.[\w.]+) import")


def _no_selection() -> dict[str, str]:
    return {MCD_INTEGRATIONS_ENV_VAR: ""}


def setUpModule() -> None:
    # Without MCD_INTEGRATIONS the agent serves the custom build marker's selection: keep a
    # marker left in the source tree from turning these tests' "no selection" into one.
    marker_patch = patch(
        "apollo.agent.custom_build.CUSTOM_BUILD_MARKER_PATH",
        Path(__file__).parent / "no-custom-build-marker",
    )
    marker_patch.start()
    addModuleCleanup(marker_patch.stop)


class IntegrationManifestTests(TestCase):
    """Keeps the manifest and the proxy client factory consistent."""

    def test_every_factory_type_has_exactly_one_owner(self):
        manifest = get_manifest()
        owners: dict[str, list[str]] = {}
        for connection_type in manifest.core_connection_types:
            owners.setdefault(connection_type, []).append("core")
        for integration in manifest.integrations.values():
            for connection_type in integration.connection_types:
                owners.setdefault(connection_type, []).append(integration.name)

        self.assertEqual(set(_CLIENT_FACTORY_MAPPING), set(owners))
        shared = {t: names for t, names in owners.items() if len(names) > 1}
        self.assertEqual({}, shared)

    def test_integration_names(self):
        for name, integration in get_manifest().integrations.items():
            self.assertRegex(name, _NAME_PATTERN)
            self.assertNotIn(name, ("all", "core"))
            self.assertTrue(integration.connection_types, name)

    def test_aws_services_integration(self):
        # Named apart from any cloud: the cloud SDKs get their own names later.
        for connection_type in ("s3", "glue", "athena", "msk-connect", "msk-kafka"):
            integration = get_manifest().integration_for(connection_type)
            self.assertEqual("aws-services", integration.name if integration else None)
        self.assertNotIn("aws", get_manifest().integrations)

    def test_each_import_has_one_owner(self):
        owners: dict[str, list[str]] = {}
        for integration in get_manifest().integrations.values():
            for module in integration.imports:
                owners.setdefault(module, []).append(integration.name)
        self.assertEqual({}, {m: n for m, n in owners.items() if len(n) > 1})

    def test_driver_imports_are_installed(self):
        # With every integration installed (this test environment), each driver module exists.
        # find_spec, not an import: some drivers need system libraries only the images have.
        for integration in get_manifest().integrations.values():
            for module in integration.imports:
                with self.subTest(integration=integration.name, module=module):
                    self.assertIsNotNone(importlib.util.find_spec(module))

    def test_every_factory_method_resolves_its_client_module(self):
        # Each factory method imports its client module lazily; with every integration
        # installed, every one of those imports works.
        for connection_type, factory_method in _CLIENT_FACTORY_MAPPING.items():
            modules = _CLIENT_IMPORT_PATTERN.findall(inspect.getsource(factory_method))
            with self.subTest(connection_type=connection_type):
                self.assertTrue(modules, "factory method imports no client module")
                for module in modules:
                    importlib.import_module(module)

    def test_parse_manifest(self):
        manifest = parse_manifest(
            """
            [core]
            connection_types = ["http"]

            [integrations.one]
            connection_types = ["a", "b"]
            imports = ["driver_one"]

            [integrations.two]
            connection_types = ["c"]
            """
        )
        self.assertEqual(frozenset({"http"}), manifest.core_connection_types)
        self.assertEqual(("a", "b"), manifest.integrations["one"].connection_types)
        self.assertEqual(("driver_one",), manifest.integrations["one"].imports)
        self.assertEqual((), manifest.integrations["two"].imports)
        integration = manifest.integration_for("c")
        self.assertIsNotNone(integration)
        self.assertEqual("two", integration.name if integration else None)
        self.assertIsNone(manifest.integration_for("http"))


class IntegrationSelectionTests(TestCase):
    def test_no_selection_serves_everything(self):
        for value in (None, "", " ", "all", "snowflake,all", "ALL"):
            with self.subTest(value=value):
                self.assertTrue(parse_selection(value, get_manifest()).serves_all)

    def test_selection_names(self):
        selection = parse_selection(" Snowflake , sql-server,,", get_manifest())
        self.assertEqual(frozenset({"snowflake", "sql-server"}), selection.names)
        self.assertEqual((), selection.unknown_names)

    def test_unknown_names_select_nothing(self):
        selection = parse_selection("snowflake,not-an-integration", get_manifest())
        self.assertEqual(frozenset({"snowflake"}), selection.names)
        self.assertEqual(("not-an-integration",), selection.unknown_names)

    def test_allowed_connection_types(self):
        manifest = get_manifest()
        selection = parse_selection("sql-server", manifest)
        allowed = {
            "sql-server",
            "azure-sql-database",
            "azure-dedicated-sql-pool",
            "microsoft-fabric",
            "http",
            "storage",
            # not in the manifest (custom connectors): left to the factory, as before
            "my-custom-connector",
        }
        for connection_type in allowed:
            with self.subTest(connection_type=connection_type):
                self.assertTrue(
                    selection.is_connection_type_allowed(connection_type, manifest)
                )
        for connection_type in ("snowflake", "postgres", "redshift", "s3"):
            with self.subTest(connection_type=connection_type):
                self.assertFalse(
                    selection.is_connection_type_allowed(connection_type, manifest)
                )

    @patch.dict(os.environ, {MCD_INTEGRATIONS_ENV_VAR: "snowflake"})
    def test_selection_from_environment(self):
        self.assertEqual(frozenset({"snowflake"}), get_selection().names)

    @patch.dict(os.environ, _no_selection())
    @patch("apollo.agent.integrations.get_manifest")
    def test_no_selection_does_not_read_the_manifest(self, mock_get_manifest):
        check_connection_type_allowed("snowflake")
        self.assertEqual(sorted(_CLIENT_FACTORY_MAPPING), get_native_connection_types())
        mock_get_manifest.assert_not_called()


class IntegrationNotAvailableTests(TestCase):
    def setUp(self) -> None:
        ProxyClientFactory._clients_cache.clear()

    def test_error_text_and_attributes(self):
        error = IntegrationNotAvailableError("databricks-rest", "databricks")
        self.assertIn(
            "this agent image was built without databricks", str(error).lower()
        )
        self.assertIn("databricks-rest", str(error))
        self.assertEqual(
            {"connection_type": "databricks-rest", "integration": "databricks"},
            error.error_attrs,
        )

    @patch.dict(os.environ, {MCD_INTEGRATIONS_ENV_VAR: "snowflake"})
    def test_refused_before_client_code_runs(self):
        with (
            patch.dict(_CLIENT_FACTORY_MAPPING, {"postgres": _fail_if_called}),
            patch(
                "apollo.agent.proxy_client_factory.CtpRegistry.resolve"
            ) as mock_resolve,
        ):
            with self.assertRaises(IntegrationNotAvailableError) as context:
                ProxyClientFactory._create_proxy_client(
                    "postgres", {"connect_args": {}}, platform="test"
                )
        mock_resolve.assert_not_called()
        self.assertEqual("postgres", context.exception.integration)

    @patch.dict(os.environ, {MCD_INTEGRATIONS_ENV_VAR: "postgres"})
    def test_selected_integration_resolves_through_the_factory(self):
        # Both connection types of the integration reach their factory method.
        for connection_type in ("postgres", "redshift"):
            with (
                self.subTest(connection_type=connection_type),
                patch.dict(
                    _CLIENT_FACTORY_MAPPING,
                    {
                        connection_type: lambda credentials, **kwargs: SampleProxyClient()
                    },
                ),
            ):
                client = ProxyClientFactory._create_proxy_client(
                    connection_type, None, platform="test"
                )
                self.assertIsInstance(client, SampleProxyClient)

    @patch.dict(os.environ, {MCD_INTEGRATIONS_ENV_VAR: "snowflake"})
    def test_core_and_custom_types_are_not_refused(self):
        for connection_type in ("http", "storage"):
            with self.subTest(connection_type=connection_type):
                check_connection_type_allowed(connection_type)
        with self.assertRaisesRegex(Exception, "not supported by this agent"):
            ProxyClientFactory._create_proxy_client(
                "not-a-connection-type", None, platform="test"
            )

    @patch.dict(os.environ, {MCD_INTEGRATIONS_ENV_VAR: "snowflake,sql-server"})
    def test_connector_types_lists_only_the_selection(self):
        self.assertEqual(
            [
                "azure-dedicated-sql-pool",
                "azure-sql-database",
                "http",
                "microsoft-fabric",
                "snowflake",
                "sql-server",
                "storage",
            ],
            get_native_connection_types(),
        )

    @patch.dict(os.environ, _no_selection())
    def test_missing_driver_becomes_the_clear_error(self):
        def factory_without_driver(credentials, **kwargs):
            raise ModuleNotFoundError("No module named 'snowflake'", name="snowflake")

        with patch.dict(_CLIENT_FACTORY_MAPPING, {"snowflake": factory_without_driver}):
            with self.assertRaises(IntegrationNotAvailableError) as context:
                ProxyClientFactory._create_proxy_client("snowflake", None, "test")
        self.assertEqual("snowflake", context.exception.integration)
        self.assertEqual("snowflake", context.exception.error_attrs["missing_module"])
        self.assertIsInstance(context.exception.__cause__, ModuleNotFoundError)

    def test_missing_module_of_the_agent_is_not_rewritten(self):
        error = ModuleNotFoundError("No module named 'apollo.x'", name="apollo.x")
        self.assertIsNone(missing_driver_error("snowflake", error))
        error = ModuleNotFoundError("No module named 'x'", name="x")
        self.assertIsNone(missing_driver_error("my-custom-connector", error))
        self.assertIsNone(missing_driver_error("snowflake", ModuleNotFoundError()))

    @patch.dict(os.environ, {MCD_INTEGRATIONS_ENV_VAR: "snowflake"})
    def test_agent_response_has_a_stable_error_type(self):
        agent = Agent(LoggingUtils())
        response = agent.execute_operation(
            connection_type="sap-hana",
            operation_name="test_operation",
            operation_dict=AgentCommands(trace_id="1", commands=[]).to_dict(),
            credentials={"connect_args": {}},
        )
        self.assertEqual(200, response.status_code)
        self.assertEqual(
            INTEGRATION_NOT_AVAILABLE_ERROR_TYPE,
            response.result[ATTRIBUTE_NAME_ERROR_TYPE],
        )
        self.assertEqual(
            {"connection_type": "sap-hana", "integration": "sap-hana"},
            response.result[ATTRIBUTE_NAME_ERROR_ATTRS],
        )
        self.assertIn("built without sap-hana", response.result[ATTRIBUTE_NAME_ERROR])


class IntegrationSelectionHealthTests(TestCase):
    def _health(self) -> dict:
        agent = Agent(LoggingUtils())
        agent.platform_provider = TestPlatformProvider("test platform", {})
        return agent.health_information(trace_id="1").to_dict()

    @patch.dict(os.environ, {MCD_INTEGRATIONS_ENV_VAR: "snowflake,nope"})
    def test_health_reports_selection_and_unknown_names(self):
        health = self._health()
        self.assertEqual("snowflake,nope", health["env"][MCD_INTEGRATIONS_ENV_VAR])
        self.assertEqual(
            [f"{MCD_INTEGRATIONS_ENV_VAR} lists unknown integrations, ignored: nope"],
            health["warnings"],
        )

    @patch.dict(os.environ, {MCD_INTEGRATIONS_ENV_VAR: "snowflak"})
    def test_unknown_names_are_logged_at_start_up(self):
        with self.assertLogs("apollo.agent.integrations", level="WARNING") as logs:
            Agent(LoggingUtils())
        self.assertEqual(
            [
                f"{MCD_INTEGRATIONS_ENV_VAR} lists unknown integrations, ignored: snowflak"
            ],
            [record.getMessage() for record in logs.records],
        )

    @patch.dict(os.environ, {MCD_INTEGRATIONS_ENV_VAR: "snowflake"})
    def test_known_names_log_nothing_at_start_up(self):
        with self.assertNoLogs("apollo.agent.integrations", level="WARNING"):
            Agent(LoggingUtils())

    @patch.dict(os.environ, _no_selection())
    def test_health_without_selection_has_no_warnings(self):
        self.assertNotIn("warnings", self._health())


class SelfHostedCredentialsValidationTests(TestCase):
    """The credentials check refuses a connection type the image does not serve, as operations do."""

    _ENV_VAR = "MCD_TEST_SELF_HOSTED_CREDENTIALS"
    _ENVELOPE = {
        SELF_HOSTED_CREDENTIALS_TYPE: SELF_HOSTED_CREDENTIALS_ENV_VAR,
        ENV_VAR_NAME: _ENV_VAR,
    }
    _FIVETRAN_CREDENTIALS = (
        '{"connect_args": {"fivetran_api_key": "fake-key", '
        '"fivetran_api_password": "fake-password"}}'
    )

    def _validate(self, connection_type: str):
        with patch.dict(os.environ, {self._ENV_VAR: self._FIVETRAN_CREDENTIALS}):
            return Agent(LoggingUtils()).validate_self_hosted_credentials(
                connection_type, dict(self._ENVELOPE)
            )

    @patch.dict(os.environ, {MCD_INTEGRATIONS_ENV_VAR: "power-bi"})
    def test_refused_before_the_secret_is_read(self):
        with patch.object(
            EnvVarCredentialsService, "get_credentials", side_effect=_fail_if_called
        ) as get_credentials:
            response = self._validate("fivetran")
        get_credentials.assert_not_called()
        self.assertEqual(400, response.status_code)
        self.assertEqual(
            INTEGRATION_NOT_AVAILABLE_ERROR_TYPE,
            response.result[ATTRIBUTE_NAME_ERROR_TYPE],
        )
        self.assertEqual(
            str(IntegrationNotAvailableError("fivetran", "fivetran")),
            response.result[ATTRIBUTE_NAME_ERROR],
        )
        self.assertEqual(
            {"connection_type": "fivetran", "integration": "fivetran"},
            response.result[ATTRIBUTE_NAME_ERROR_ATTRS],
        )

    @patch.dict(os.environ, {MCD_INTEGRATIONS_ENV_VAR: "power-bi"})
    def test_manifest_error_is_not_reported_as_a_credentials_error(self):
        with (
            patch(
                "apollo.agent.integrations.get_manifest",
                side_effect=RuntimeError("broken manifest"),
            ),
            patch.object(
                EnvVarCredentialsService,
                "get_credentials",
                side_effect=_fail_if_called,
            ) as get_credentials,
        ):
            response = self._validate("fivetran")
        get_credentials.assert_not_called()
        self.assertEqual(400, response.status_code)
        self.assertEqual(
            "Failed to check the integrations this agent serves: broken manifest",
            response.result[ATTRIBUTE_NAME_ERROR],
        )

    def test_served_connection_type_is_validated(self):
        # None: the variable is not set at all.
        for selection in ("power-bi,fivetran", "all", "", None):
            with self.subTest(selection=selection), patch.dict(os.environ):
                if selection is None:
                    os.environ.pop(MCD_INTEGRATIONS_ENV_VAR, None)
                else:
                    os.environ[MCD_INTEGRATIONS_ENV_VAR] = selection
                response = self._validate("fivetran")
                self.assertEqual(200, response.status_code, response.result)
                self.assertEqual(
                    {"valid": True, "connection_type": "fivetran", "errors": {}},
                    response.result[ATTRIBUTE_NAME_RESULT],
                )

    @patch.dict(os.environ, {MCD_INTEGRATIONS_ENV_VAR: "power-bi"})
    def test_types_outside_the_integrations_are_not_refused(self):
        """
        Core types and types the manifest does not know (custom connectors) are never refused. A
        regression guard: none of these has a schema, so each gets the "not supported" 400, as
        before the integration check was added.
        """
        connection_types = sorted(get_manifest().core_connection_types) + [
            "custom-connector-example",
            "not-a-connection-type",
        ]
        for connection_type in connection_types:
            with self.subTest(connection_type=connection_type):
                response = self._validate(connection_type)
                self.assertNotEqual(
                    INTEGRATION_NOT_AVAILABLE_ERROR_TYPE,
                    response.result.get(ATTRIBUTE_NAME_ERROR_TYPE),
                )
                self.assertNotIn(
                    "built without", response.result.get(ATTRIBUTE_NAME_ERROR, "")
                )


def _fail_if_called(*args, **kwargs):
    raise AssertionError("client code ran for a refused connection type")
