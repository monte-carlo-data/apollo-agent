import os
import tempfile
from pathlib import Path
from unittest import TestCase
from unittest.mock import Mock, patch

from apollo.agent.agent import Agent
from apollo.agent.custom_build import (
    PLATFORM_INFO_KEY_CUSTOM_BUILD,
    PLATFORM_INFO_KEY_CUSTOM_BUILD_INTEGRATIONS,
    REMOTE_UPGRADE_NOT_SUPPORTED_ERROR_TYPE,
    CustomBuild,
    get_custom_build,
    parse_custom_build,
)
from apollo.agent.logging_utils import LoggingUtils
from apollo.agent.updater import AgentUpdater
from apollo.common.agent.constants import (
    ATTRIBUTE_NAME_ERROR,
    ATTRIBUTE_NAME_ERROR_TYPE,
    ATTRIBUTE_NAME_RESULT,
)
from apollo.common.agent.env_vars import IS_REMOTE_UPGRADABLE_ENV_VAR
from apollo.interfaces.azure.azure_updater import AzureUpdater
from apollo.interfaces.cloudrun.cloudrun_updater import CloudRunUpdater
from apollo.interfaces.lambda_function.cf_updater import LambdaCFUpdater
from apollo.interfaces.lambda_function.direct_updater import LambdaDirectUpdater
from tests.platform_provider import TestPlatformProvider

_MARKER_PATH = "apollo.agent.custom_build.CUSTOM_BUILD_MARKER_PATH"
_CURRENT_IMAGE = "montecarlodata/agent:1.0.0-generic"
_NEW_IMAGE = "montecarlodata/agent:1.0.1-generic"

# Every updater the agent ships; all of them are called from Agent._perform_update only.
_UPDATER_FACTORIES = {
    "cloudrun": lambda: CloudRunUpdater({}),
    "azure": AzureUpdater,
    "lambda-cloudformation": LambdaCFUpdater,
    "lambda-direct": LambdaDirectUpdater,
}


class _UpdaterPlatformProvider(TestPlatformProvider):
    def __init__(self, updater: AgentUpdater):
        super().__init__("test")
        self._updater = updater

    @property
    def updater(self) -> AgentUpdater | None:
        return self._updater


class _MarkerTestCase(TestCase):
    """Points the marker path at a temporary directory; `_write_marker` creates the marker."""

    def setUp(self) -> None:
        self._dir = tempfile.TemporaryDirectory()
        self.addCleanup(self._dir.cleanup)
        self.marker = Path(self._dir.name) / "custom_build"
        marker_patch = patch(_MARKER_PATH, self.marker)
        marker_patch.start()
        self.addCleanup(marker_patch.stop)

    def _write_marker(self, content: str) -> None:
        self.marker.write_text(content, encoding="utf-8")


class TestCustomBuildMarker(_MarkerTestCase):
    def test_no_marker_is_a_full_image(self):
        self.assertIsNone(get_custom_build())

    def test_marker_lists_the_integrations(self):
        self._write_marker(" Snowflake, bigquery\n")
        self.assertEqual(
            CustomBuild(integrations=("bigquery", "snowflake")), get_custom_build()
        )

    def test_unreadable_marker_is_still_a_custom_build(self):
        self.marker.mkdir()  # reading a directory fails
        custom_build = get_custom_build()
        self.assertIsNotNone(custom_build)
        self.assertEqual((), custom_build.integrations)
        self.assertIn(
            "Failed to read the custom build marker", custom_build.problems[0]
        )

    def test_empty_marker(self):
        self.assertEqual(
            CustomBuild(integrations=(), problems=("Custom build marker is empty",)),
            parse_custom_build("  \n"),
        )

    def test_marker_listing_all(self):
        custom_build = parse_custom_build("snowflake,all")
        self.assertEqual((), custom_build.integrations)
        self.assertIn("lists 'all'", custom_build.problems[0])

    def test_marker_with_unknown_names_keeps_the_known_ones(self):
        self.assertEqual(
            CustomBuild(
                integrations=("snowflake",),
                problems=("Custom build marker lists unknown integrations: nope",),
            ),
            parse_custom_build("snowflake,nope"),
        )

    def test_broken_manifest_is_still_a_custom_build(self):
        with patch(
            "apollo.agent.custom_build.get_manifest", side_effect=ValueError("bad")
        ):
            custom_build = parse_custom_build("snowflake")
        self.assertEqual((), custom_build.integrations)
        self.assertIn("bad", custom_build.problems[0])


class TestCustomBuildRefusesUpdate(_MarkerTestCase):
    def _agent_with_updater(self, updater_factory) -> tuple[Agent, AgentUpdater]:
        updater = updater_factory()
        updater.update = Mock(return_value={"updated": True})  # type: ignore[method-assign]
        updater.get_current_image = Mock(return_value=_CURRENT_IMAGE)  # type: ignore[method-assign]
        agent = Agent(LoggingUtils())
        agent.platform_provider = _UpdaterPlatformProvider(updater)
        return agent, updater

    def _assert_refused(self, response, updater: AgentUpdater) -> None:
        self.assertEqual(200, response.status_code)
        self.assertEqual(
            REMOTE_UPGRADE_NOT_SUPPORTED_ERROR_TYPE,
            response.result[ATTRIBUTE_NAME_ERROR_TYPE],
        )
        self.assertIn(
            "Remote upgrades are not supported for custom agent images",
            response.result[ATTRIBUTE_NAME_ERROR],
        )
        updater.update.assert_not_called()  # type: ignore[attr-defined]
        updater.get_current_image.assert_not_called()  # type: ignore[attr-defined]

    @patch.dict(os.environ, {IS_REMOTE_UPGRADABLE_ENV_VAR: "true"})
    def test_every_updater_refuses_whatever_the_env_says(self):
        self._write_marker("snowflake")
        requests = {
            "image": dict(image=_NEW_IMAGE, timeout_seconds=None),
            "no image": dict(image=None, timeout_seconds=None),
            "parameters only": dict(
                image=None,
                timeout_seconds=None,
                parameters={"TemplateURL": "https://example.com/template.json"},
            ),
        }
        for name, updater_factory in _UPDATER_FACTORIES.items():
            for request_name, request in requests.items():
                with self.subTest(updater=name, request=request_name):
                    agent, updater = self._agent_with_updater(updater_factory)
                    self._assert_refused(agent.update("1", **request), updater)

    @patch.dict(os.environ, {IS_REMOTE_UPGRADABLE_ENV_VAR: "false"})
    def test_refusal_comes_before_the_env_check(self):
        self._write_marker("snowflake")
        agent, updater = self._agent_with_updater(LambdaDirectUpdater)
        self._assert_refused(
            agent.update("1", image=None, timeout_seconds=None), updater
        )

    @patch.dict(os.environ, {IS_REMOTE_UPGRADABLE_ENV_VAR: "true"})
    def test_malformed_marker_refuses(self):
        self._write_marker("not-an-integration")
        agent, updater = self._agent_with_updater(LambdaDirectUpdater)
        self._assert_refused(
            agent.update("1", image=None, timeout_seconds=None), updater
        )

    @patch.dict(os.environ, {IS_REMOTE_UPGRADABLE_ENV_VAR: "true"})
    def test_full_image_still_updates(self):
        for name, updater_factory in _UPDATER_FACTORIES.items():
            with self.subTest(updater=name):
                agent, updater = self._agent_with_updater(updater_factory)
                response = agent.update("1", image=_NEW_IMAGE, timeout_seconds=None)
                self.assertEqual(
                    {"updated": True}, response.result[ATTRIBUTE_NAME_RESULT]
                )
                updater.update.assert_called_once_with(  # type: ignore[attr-defined]
                    image=_NEW_IMAGE, timeout_seconds=None
                )

    @patch.dict(os.environ, {IS_REMOTE_UPGRADABLE_ENV_VAR: "true"})
    def test_upgrade_endpoint_refuses(self):
        from apollo.interfaces.generic.main import agent, app

        self._write_marker("snowflake")
        updater = LambdaDirectUpdater()
        updater.update = Mock()  # type: ignore[method-assign]
        updater.get_current_image = Mock()  # type: ignore[method-assign]
        previous_provider = agent.platform_provider
        agent.platform_provider = _UpdaterPlatformProvider(updater)
        self.addCleanup(setattr, agent, "platform_provider", previous_provider)

        for body in ({"image": _NEW_IMAGE}, {}):
            with self.subTest(body=body):
                response = app.test_client().post("/api/v1/upgrade", json=body)
                self.assertEqual(200, response.status_code)
                self.assertEqual(
                    REMOTE_UPGRADE_NOT_SUPPORTED_ERROR_TYPE,
                    response.json[ATTRIBUTE_NAME_ERROR_TYPE],
                )
        updater.update.assert_not_called()


class TestCustomBuildHealth(_MarkerTestCase):
    def _health(self) -> dict:
        agent = Agent(LoggingUtils())
        agent.platform_provider = TestPlatformProvider("test", {"key": "value"})
        return agent.health_information(trace_id="1").to_dict()

    @patch.dict(os.environ, {IS_REMOTE_UPGRADABLE_ENV_VAR: "true"})
    def test_full_image_reports_nothing_new(self):
        health = self._health()
        self.assertEqual({"key": "value"}, health["platform_info"])
        self.assertEqual("true", health["env"][IS_REMOTE_UPGRADABLE_ENV_VAR])
        self.assertNotIn("warnings", health)

    @patch.dict(os.environ, {IS_REMOTE_UPGRADABLE_ENV_VAR: "true"})
    def test_custom_build_reports_marker_and_not_upgradable(self):
        self._write_marker("snowflake,bigquery")
        health = self._health()
        self.assertEqual(
            {
                "key": "value",
                PLATFORM_INFO_KEY_CUSTOM_BUILD: True,
                PLATFORM_INFO_KEY_CUSTOM_BUILD_INTEGRATIONS: ["bigquery", "snowflake"],
            },
            health["platform_info"],
        )
        self.assertEqual("false", health["env"][IS_REMOTE_UPGRADABLE_ENV_VAR])
        self.assertEqual(
            [
                f"{IS_REMOTE_UPGRADABLE_ENV_VAR} is true but ignored: "
                "remote upgrades are not supported for custom agent images"
            ],
            health["warnings"],
        )

    @patch.dict(os.environ, {IS_REMOTE_UPGRADABLE_ENV_VAR: "false"})
    def test_custom_build_with_upgrades_disabled_has_no_warning(self):
        self._write_marker("snowflake")
        self.assertNotIn("warnings", self._health())

    @patch.dict(os.environ, {}, clear=True)
    def test_custom_build_reports_not_upgradable_when_the_env_is_unset(self):
        self._write_marker("snowflake")
        self.assertEqual("false", self._health()["env"][IS_REMOTE_UPGRADABLE_ENV_VAR])

    @patch.dict(os.environ, {IS_REMOTE_UPGRADABLE_ENV_VAR: "false"})
    def test_malformed_marker_warns(self):
        self._write_marker("nope")
        health = self._health()
        self.assertTrue(health["platform_info"][PLATFORM_INFO_KEY_CUSTOM_BUILD])
        self.assertEqual(
            [], health["platform_info"][PLATFORM_INFO_KEY_CUSTOM_BUILD_INTEGRATIONS]
        )
        self.assertEqual(
            ["Custom build marker lists unknown integrations: nope"],
            health["warnings"],
        )
        self.assertEqual("false", health["env"][IS_REMOTE_UPGRADABLE_ENV_VAR])
