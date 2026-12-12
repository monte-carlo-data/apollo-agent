import logging
import os
from typing import Any
from unittest import TestCase
from unittest.mock import ANY, Mock, patch

from botocore.exceptions import ClientError

from apollo.common.agent.constants import ATTRIBUTE_NAME_ERROR, ATTRIBUTE_NAME_RESULT
from apollo.common.agent.models import AgentConfigurationError
from apollo.interfaces.aws.platform import AwsGenericPlatformProvider
from apollo.interfaces.lambda_function.log_sources import (
    AWS_LOG_SOURCES,
    LogSourceNotAllowedError,
    get_allowed_log_groups,
    LogSourceNotDeployedError,
    UnknownLogSourceError,
    resolve_log_group,
    validate_log_source,
)
from apollo.interfaces.lambda_function.platform import AwsPlatformProvider

_AGENT_ARN = "arn:aws:logs:us-east-1:000000000000:log-group:/aws/lambda/agent-stack"
_SFDC_ARN = "arn:aws:logs:us-east-1:000000000000:log-group:/montecarlo/sfdc-run-events"
_SFDC_GROUP = "/montecarlo/sfdc-run-events"
_ALLOW_SFDC = {"MCD_ALLOWED_LOG_GROUPS": _SFDC_GROUP}


def _not_found(operation: str) -> ClientError:
    return ClientError(
        {
            "Error": {
                "Code": "ResourceNotFoundException",
                "Message": "The specified log group does not exist.",
            }
        },
        operation,
    )


def _access_denied(operation: str) -> ClientError:
    return ClientError(
        {
            "Error": {
                "Code": "AccessDeniedException",
                "Message": "not authorized to perform this action",
            }
        },
        operation,
    )


@patch.dict(os.environ, _ALLOW_SFDC)
class TestLogSourceResolution(TestCase):
    def test_validate_defaults_to_agent(self):
        self.assertEqual("agent", validate_log_source(None))

    def test_validate_accepts_allow_listed_sources(self):
        for source in AWS_LOG_SOURCES:
            self.assertEqual(source, validate_log_source(source))

    def test_validate_rejects_anything_else(self):
        for source in [
            "",
            "AGENT",
            "sfdc_run_events",
            "/montecarlo/sfdc-run-events",
            _SFDC_ARN,
            "/aws/lambda/other",
            123,
        ]:
            with self.assertRaises(UnknownLogSourceError, msg=repr(source)):
                validate_log_source(source)

    def test_agent_source_returns_configured_group_unchanged(self):
        self.assertEqual(_AGENT_ARN, resolve_log_group("agent", _AGENT_ARN))
        self.assertEqual("agent-group", resolve_log_group("agent", "agent-group"))

    def test_sfdc_source_uses_agent_region_and_account(self):
        self.assertEqual(_SFDC_ARN, resolve_log_group("sfdc-run-events", _AGENT_ARN))

    def test_sfdc_source_keeps_partition(self):
        self.assertEqual(
            "arn:aws-us-gov:logs:us-gov-west-1:000000000000:log-group:/montecarlo/sfdc-run-events",
            resolve_log_group(
                "sfdc-run-events",
                "arn:aws-us-gov:logs:us-gov-west-1:000000000000:log-group:agent-logs",
            ),
        )

    def test_sfdc_source_ignores_trailing_wildcard(self):
        self.assertEqual(
            _SFDC_ARN, resolve_log_group("sfdc-run-events", f"{_AGENT_ARN}:*")
        )

    def test_sfdc_source_with_group_name_config_uses_fixed_name(self):
        # AWS generic (ECS) agents set MCD_LOG_GROUP_ID to a group name; the
        # API then resolves the name in the agent's own account and region.
        self.assertEqual(
            "/montecarlo/sfdc-run-events",
            resolve_log_group("sfdc-run-events", "agent-ecs-log-group"),
        )

    def test_sfdc_source_rejects_malformed_arn(self):
        for value in [
            "arn:aws:s3:::bucket",
            "arn:aws:logs:us-east-1:000000000000:destination:x",
            "arn:aws:logs",
            "arn:aws:logs:::log-group:agent-logs",
        ]:
            with self.assertRaises(AgentConfigurationError, msg=value):
                resolve_log_group("sfdc-run-events", value)

    def test_unknown_source_never_resolves(self):
        with self.assertRaises(UnknownLogSourceError):
            resolve_log_group("/aws/lambda/other", _AGENT_ARN)


@patch.dict(os.environ, {"MCD_LOG_GROUP_ID": _AGENT_ARN, **_ALLOW_SFDC})
@patch("boto3.client")
class TestAwsPlatformLogSource(TestCase):
    def _client(self, mock_boto_client: Mock) -> Mock:
        client = Mock()
        mock_boto_client.return_value = client
        client.filter_log_events.return_value = {"events": [{"message": "m"}]}
        client.start_query.return_value = {"queryId": "q-1"}
        return client

    def test_filter_default_reads_agent_group(self, mock_boto_client):
        client = self._client(mock_boto_client)
        result = AwsPlatformProvider().filter_log_events(
            pattern=None, start_time_str=None, end_time_str=None, limit=10
        )
        client.filter_log_events.assert_called_once_with(
            logGroupIdentifier=_AGENT_ARN, limit=10, startTime=ANY
        )
        self.assertEqual({"events": [{"message": "m"}], "source": "agent"}, result)

    def test_filter_sfdc_reads_sfdc_group(self, mock_boto_client):
        client = self._client(mock_boto_client)
        result = AwsPlatformProvider().filter_log_events(
            pattern=None,
            start_time_str=None,
            end_time_str=None,
            limit=10,
            source="sfdc-run-events",
        )
        client.filter_log_events.assert_called_once_with(
            logGroupIdentifier=_SFDC_ARN, limit=10, startTime=ANY
        )
        self.assertEqual("sfdc-run-events", result["source"])
        self.assertEqual([{"message": "m"}], result["events"])

    def test_start_query_default_reads_agent_group(self, mock_boto_client):
        client = self._client(mock_boto_client)
        result = AwsPlatformProvider().start_logs_query(
            query="fields @message", start_time_str=None, end_time_str=None, limit=5
        )
        client.start_query.assert_called_once_with(
            queryString="fields @message",
            logGroupIdentifiers=[_AGENT_ARN],
            limit=5,
            startTime=ANY,
            endTime=ANY,
        )
        self.assertEqual({"query_id": "q-1", "source": "agent"}, result)

    def test_start_query_sfdc_reads_sfdc_group(self, mock_boto_client):
        client = self._client(mock_boto_client)
        result = AwsPlatformProvider().start_logs_query(
            query="fields @message",
            start_time_str=None,
            end_time_str=None,
            limit=5,
            source="sfdc-run-events",
        )
        client.start_query.assert_called_once_with(
            queryString="fields @message",
            logGroupIdentifiers=[_SFDC_ARN],
            limit=5,
            startTime=ANY,
            endTime=ANY,
        )
        self.assertEqual({"query_id": "q-1", "source": "sfdc-run-events"}, result)

    def test_filter_sfdc_missing_group_is_clear_error(self, mock_boto_client):
        client = self._client(mock_boto_client)
        client.filter_log_events.side_effect = _not_found("FilterLogEvents")
        with self.assertRaisesRegex(
            LogSourceNotDeployedError, "^sfdc-run-events is not deployed"
        ):
            AwsPlatformProvider().filter_log_events(
                pattern=None,
                start_time_str=None,
                end_time_str=None,
                limit=10,
                source="sfdc-run-events",
            )

    def test_start_query_sfdc_missing_group_is_clear_error(self, mock_boto_client):
        client = self._client(mock_boto_client)
        client.start_query.side_effect = _not_found("StartQuery")
        with self.assertRaisesRegex(
            LogSourceNotDeployedError, "^sfdc-run-events is not deployed"
        ):
            AwsPlatformProvider().start_logs_query(
                query="fields @message",
                start_time_str=None,
                end_time_str=None,
                limit=5,
                source="sfdc-run-events",
            )

    def test_sfdc_access_denied_is_clear_error(self, mock_boto_client):
        # No collector stack means no read policy on the agent role, so CloudWatch
        # answers AccessDenied rather than ResourceNotFound.
        client = self._client(mock_boto_client)
        client.filter_log_events.side_effect = _access_denied("FilterLogEvents")
        client.start_query.side_effect = _access_denied("StartQuery")
        provider = AwsPlatformProvider()
        with self.assertRaisesRegex(
            LogSourceNotDeployedError,
            "^sfdc-run-events is not deployed, or the agent role cannot read the "
            "sfdc-run-events log group: set the agent role on the collector stack$",
        ):
            provider.filter_log_events(
                pattern=None,
                start_time_str=None,
                end_time_str=None,
                limit=10,
                source="sfdc-run-events",
            )
        with self.assertRaisesRegex(
            LogSourceNotDeployedError, "^sfdc-run-events is not deployed"
        ):
            provider.start_logs_query(
                query="q",
                start_time_str=None,
                end_time_str=None,
                limit=10,
                source="sfdc-run-events",
            )

    def test_default_access_denied_error_unchanged(self, mock_boto_client):
        client = self._client(mock_boto_client)
        client.filter_log_events.side_effect = _access_denied("FilterLogEvents")
        with self.assertRaises(ClientError):
            AwsPlatformProvider().filter_log_events(
                pattern=None, start_time_str=None, end_time_str=None, limit=10
            )

    def test_default_missing_group_error_unchanged(self, mock_boto_client):
        client = self._client(mock_boto_client)
        client.filter_log_events.side_effect = _not_found("FilterLogEvents")
        with self.assertRaises(ClientError):
            AwsPlatformProvider().filter_log_events(
                pattern=None, start_time_str=None, end_time_str=None, limit=10
            )

    def test_unknown_source_rejected_before_aws_call(self, mock_boto_client):
        client = self._client(mock_boto_client)
        with self.assertRaises(UnknownLogSourceError):
            AwsPlatformProvider().filter_log_events(
                pattern=None,
                start_time_str=None,
                end_time_str=None,
                limit=10,
                source="/aws/lambda/other",
            )
        client.filter_log_events.assert_not_called()


@patch("boto3.client")
class TestAwsGenericPlatformLogSource(TestCase):
    @patch.dict(os.environ, {}, clear=True)
    def test_default_without_log_group_still_disabled(self, mock_boto_client):
        provider = AwsGenericPlatformProvider(platform_info={})
        self.assertIsNone(
            provider.filter_log_events(
                pattern=None, start_time_str=None, end_time_str=None, limit=10
            )
        )
        self.assertIsNone(
            provider.start_logs_query(
                query="q", start_time_str=None, end_time_str=None, limit=10
            )
        )
        mock_boto_client.assert_not_called()

    @patch.dict(os.environ, _ALLOW_SFDC, clear=True)
    def test_sfdc_without_log_group_is_error_not_none(self, mock_boto_client):
        provider = AwsGenericPlatformProvider(platform_info={})
        with self.assertRaises(AgentConfigurationError):
            provider.filter_log_events(
                pattern=None,
                start_time_str=None,
                end_time_str=None,
                limit=10,
                source="sfdc-run-events",
            )
        with self.assertRaises(AgentConfigurationError):
            provider.start_logs_query(
                query="q",
                start_time_str=None,
                end_time_str=None,
                limit=10,
                source="sfdc-run-events",
            )
        mock_boto_client.assert_not_called()

    @patch.dict(os.environ, {"MCD_LOG_GROUP_ID": "agent-ecs-log-group", **_ALLOW_SFDC})
    def test_sfdc_with_group_name_config(self, mock_boto_client):
        client = Mock()
        mock_boto_client.return_value = client
        client.filter_log_events.return_value = {"events": []}
        provider = AwsGenericPlatformProvider(platform_info={})
        result = provider.filter_log_events(
            pattern=None,
            start_time_str=None,
            end_time_str=None,
            limit=10,
            source="sfdc-run-events",
        )
        client.filter_log_events.assert_called_once_with(
            logGroupIdentifier="/montecarlo/sfdc-run-events", limit=10, startTime=ANY
        )
        self.assertEqual({"events": [], "source": "sfdc-run-events"}, result)


class TestAwsLogEndpoints(TestCase):
    def setUp(self) -> None:
        root_logger = logging.getLogger()
        self._original_formatters = [(h, h.formatter) for h in root_logger.handlers]
        self._original_level = root_logger.level

        from apollo.interfaces.aws import main as aws_main

        self._aws_main = aws_main
        self._prev_provider = aws_main.agent.platform_provider
        aws_main.agent.platform_provider = AwsPlatformProvider()
        self.client = aws_main.app.test_client()

    def tearDown(self) -> None:
        self._aws_main.agent.platform_provider = self._prev_provider
        root_logger = logging.getLogger()
        for handler, fmt in self._original_formatters:
            handler.setFormatter(fmt)
        root_logger.setLevel(self._original_level)

    def _post(self, path: str, body: dict[str, Any]) -> tuple[dict, int]:
        response = self.client.post(path, json=body)
        return response.get_json(), response.status_code

    @patch.dict(os.environ, {"MCD_LOG_GROUP_ID": _AGENT_ARN, **_ALLOW_SFDC})
    @patch("boto3.client")
    def test_filter_without_source_is_default(self, mock_boto_client):
        client = Mock()
        mock_boto_client.return_value = client
        client.filter_log_events.return_value = {"events": [{"message": "m"}]}
        body, status = self._post("/api/v1/aws/logs/filter", {"limit": 3})
        self.assertEqual(200, status)
        client.filter_log_events.assert_called_once_with(
            logGroupIdentifier=_AGENT_ARN, limit=3, startTime=ANY
        )
        self.assertEqual(
            {"events": [{"message": "m"}], "source": "agent"},
            body[ATTRIBUTE_NAME_RESULT],
        )

    @patch.dict(os.environ, {"MCD_LOG_GROUP_ID": _AGENT_ARN, **_ALLOW_SFDC})
    @patch("boto3.client")
    def test_filter_sfdc_source_echoed(self, mock_boto_client):
        client = Mock()
        mock_boto_client.return_value = client
        client.filter_log_events.return_value = {"events": []}
        body, status = self._post(
            "/api/v1/aws/logs/filter", {"source": "sfdc-run-events"}
        )
        self.assertEqual(200, status)
        client.filter_log_events.assert_called_once_with(
            logGroupIdentifier=_SFDC_ARN, limit=1000, startTime=ANY
        )
        self.assertEqual("sfdc-run-events", body[ATTRIBUTE_NAME_RESULT]["source"])

    @patch.dict(os.environ, {"MCD_LOG_GROUP_ID": _AGENT_ARN, **_ALLOW_SFDC})
    @patch("boto3.client")
    def test_filter_sfdc_source_via_get(self, mock_boto_client):
        client = Mock()
        mock_boto_client.return_value = client
        client.filter_log_events.return_value = {"events": []}
        response = self.client.get("/api/v1/aws/logs/filter?source=sfdc-run-events")
        self.assertEqual(200, response.status_code)
        client.filter_log_events.assert_called_once_with(
            logGroupIdentifier=_SFDC_ARN, limit=1000, startTime=ANY
        )

    @patch.dict(os.environ, {"MCD_LOG_GROUP_ID": _AGENT_ARN, **_ALLOW_SFDC})
    @patch("boto3.client")
    def test_start_query_sfdc_source_echoed(self, mock_boto_client):
        client = Mock()
        mock_boto_client.return_value = client
        client.start_query.return_value = {"queryId": "q-1"}
        body, status = self._post(
            "/api/v1/aws/logs/start_query",
            {"query": "fields @message", "source": "sfdc-run-events"},
        )
        self.assertEqual(200, status)
        self.assertEqual(
            {"query_id": "q-1", "source": "sfdc-run-events"},
            body[ATTRIBUTE_NAME_RESULT],
        )
        self.assertEqual(
            [_SFDC_ARN], client.start_query.call_args.kwargs["logGroupIdentifiers"]
        )

    @patch.dict(os.environ, {"MCD_LOG_GROUP_ID": _AGENT_ARN, **_ALLOW_SFDC})
    @patch("boto3.client")
    def test_unknown_source_is_400(self, mock_boto_client):
        for path, extra in [
            ("/api/v1/aws/logs/filter", {}),
            ("/api/v1/aws/logs/start_query", {"query": "fields @message"}),
        ]:
            for source in ["/aws/lambda/other", _SFDC_ARN, "", "SFDC_RUN_EVENTS"]:
                body, status = self._post(path, {**extra, "source": source})
                self.assertEqual(400, status, f"{path} {source!r}")
                self.assertIn("source", body[ATTRIBUTE_NAME_ERROR])
        mock_boto_client.assert_not_called()

    @patch.dict(os.environ, {"MCD_LOG_GROUP_ID": _AGENT_ARN, **_ALLOW_SFDC})
    @patch("boto3.client")
    def test_sfdc_missing_group_is_clear_error_not_500(self, mock_boto_client):
        client = Mock()
        mock_boto_client.return_value = client
        client.filter_log_events.side_effect = _not_found("FilterLogEvents")
        body, status = self._post(
            "/api/v1/aws/logs/filter", {"source": "sfdc-run-events"}
        )
        self.assertEqual(200, status)
        self.assertTrue(
            body[ATTRIBUTE_NAME_ERROR].startswith("sfdc-run-events is not deployed")
        )


_NOT_ALLOWED = (
    "sfdc-run-events logs are not enabled on this agent: add "
    "/montecarlo/sfdc-run-events to MCD_ALLOWED_LOG_GROUPS"
)


class TestAllowedLogGroups(TestCase):
    """Log groups other than the agent's own are read only when the agent's owner allows them."""

    def _resolve(self, env: dict[str, str]) -> str:
        with patch.dict(os.environ, env, clear=True):
            return resolve_log_group("sfdc-run-events", _AGENT_ARN)

    def test_unset_rejects_sfdc(self):
        with self.assertRaises(LogSourceNotAllowedError) as ctx:
            self._resolve({})
        self.assertEqual(_NOT_ALLOWED, str(ctx.exception))

    def test_empty_rejects_sfdc(self):
        for value in ["", " ", ",", " , ,"]:
            with self.assertRaises(LogSourceNotAllowedError, msg=repr(value)):
                self._resolve({"MCD_ALLOWED_LOG_GROUPS": value})

    def test_set_without_group_rejects_sfdc(self):
        for value in [
            "/montecarlo/other",
            "/montecarlo/sfdc-run-events-2",
            "/montecarlo/*",
            "/montecarlo/",
            "/MONTECARLO/SFDC-RUN-EVENTS",
            _SFDC_ARN,
            "sfdc-run-events",
        ]:
            with self.assertRaises(LogSourceNotAllowedError, msg=value):
                self._resolve({"MCD_ALLOWED_LOG_GROUPS": value})

    def test_set_with_group_resolves(self):
        for value in [
            "/montecarlo/sfdc-run-events",
            " /montecarlo/sfdc-run-events ",
            "/montecarlo/other, /montecarlo/sfdc-run-events",
            ",,/montecarlo/sfdc-run-events,",
        ]:
            self.assertEqual(
                _SFDC_ARN, self._resolve({"MCD_ALLOWED_LOG_GROUPS": value}), value
            )

    def test_parsing_trims_and_drops_empty_entries(self):
        with patch.dict(
            os.environ, {"MCD_ALLOWED_LOG_GROUPS": " a , ,b,, "}, clear=True
        ):
            self.assertEqual({"a", "b"}, get_allowed_log_groups())
        with patch.dict(os.environ, {}, clear=True):
            self.assertEqual(set(), get_allowed_log_groups())

    def test_agent_source_ignores_env_var(self):
        for env in [{}, {"MCD_ALLOWED_LOG_GROUPS": "/montecarlo/other"}]:
            with patch.dict(os.environ, env, clear=True):
                self.assertEqual(_AGENT_ARN, resolve_log_group("agent", _AGENT_ARN))

    def test_not_allowed_checked_before_missing_agent_group(self):
        # The owner's choice decides first: an AWS generic agent without
        # MCD_LOG_GROUP_ID still gets the "not enabled" error.
        with patch.dict(os.environ, {}, clear=True):
            with self.assertRaises(LogSourceNotAllowedError):
                AwsGenericPlatformProvider(platform_info={}).filter_log_events(
                    pattern=None,
                    start_time_str=None,
                    end_time_str=None,
                    limit=10,
                    source="sfdc-run-events",
                )

    @patch("boto3.client")
    def test_no_aws_call_when_not_allowed(self, mock_boto_client):
        with patch.dict(os.environ, {"MCD_LOG_GROUP_ID": _AGENT_ARN}, clear=True):
            provider = AwsPlatformProvider()
            with self.assertRaises(LogSourceNotAllowedError):
                provider.filter_log_events(
                    pattern=None,
                    start_time_str=None,
                    end_time_str=None,
                    limit=10,
                    source="sfdc-run-events",
                )
            with self.assertRaises(LogSourceNotAllowedError):
                provider.start_logs_query(
                    query="q",
                    start_time_str=None,
                    end_time_str=None,
                    limit=10,
                    source="sfdc-run-events",
                )
        mock_boto_client.assert_not_called()

    @patch("boto3.client")
    def test_default_works_without_env_var(self, mock_boto_client):
        client = Mock()
        mock_boto_client.return_value = client
        client.filter_log_events.return_value = {"events": []}
        with patch.dict(os.environ, {"MCD_LOG_GROUP_ID": _AGENT_ARN}, clear=True):
            result = AwsPlatformProvider().filter_log_events(
                pattern=None, start_time_str=None, end_time_str=None, limit=10
            )
        self.assertEqual({"events": [], "source": "agent"}, result)


class TestAllowedLogGroupsEndpoints(TestCase):
    """Endpoint status and error body when a source is not enabled."""

    setUp = TestAwsLogEndpoints.setUp
    tearDown = TestAwsLogEndpoints.tearDown
    _post = TestAwsLogEndpoints._post

    @patch.dict(os.environ, {"MCD_LOG_GROUP_ID": _AGENT_ARN}, clear=True)
    @patch("boto3.client")
    def test_not_allowed_is_403_on_both_endpoints(self, mock_boto_client):
        for path, extra in [
            ("/api/v1/aws/logs/filter", {}),
            ("/api/v1/aws/logs/start_query", {"query": "fields @message"}),
        ]:
            body, status = self._post(path, {**extra, "source": "sfdc-run-events"})
            self.assertEqual(403, status, path)
            self.assertEqual(_NOT_ALLOWED, body[ATTRIBUTE_NAME_ERROR])
        mock_boto_client.assert_not_called()
