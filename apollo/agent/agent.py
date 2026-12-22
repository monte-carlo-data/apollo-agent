import gzip
import logging
import os
import ssl
import sys
import time
from contextlib import contextmanager
from datetime import datetime
from typing import Any, Callable, Dict, Optional, List, Union

from apollo.common.agent.env_vars import (
    HEALTH_ENV_VARS,
    IS_REMOTE_UPGRADABLE_ENV_VAR,
    PRE_SIGNED_URL_RESPONSE_EXPIRATION_SECONDS_DEFAULT_VALUE,
    PRE_SIGNED_URL_RESPONSE_EXPIRATION_SECONDS_ENV_VAR,
    MCD_AWS_CA_BUNDLE_SECRET_NAME_ENV_VAR,
)
from apollo.agent.additional_env_vars import (
    ADDITIONAL_ENV_VARS_ENV_VAR,
    is_sensitive_env_var_name,
    sanitized_blob_for_health,
)
from apollo.agent.custom_build import (
    PLATFORM_INFO_KEY_CUSTOM_BUILD,
    PLATFORM_INFO_KEY_CUSTOM_BUILD_INTEGRATIONS,
    PLATFORM_INFO_KEY_CUSTOM_BUILD_CLOUD,
    RemoteUpgradeNotSupportedError,
    get_custom_build,
)
from apollo.agent.evaluation_utils import AgentEvaluationUtils
from apollo.agent.clouds import cloud_warnings, get_image_cloud
from apollo.agent.integrations import (
    IntegrationNotAvailableError,
    check_connection_type_allowed,
    log_selection_warnings,
    selection_warnings,
)
from apollo.agent.platform import AgentPlatformProvider
from apollo.agent.log_context import AgentLogContext
from apollo.agent.logging_utils import LoggingUtils
from apollo.common.agent.constants import (
    CONTEXT_VAR_UTILS,
    CONTEXT_VAR_CLIENT,
    PLATFORM_GENERIC,
    LOG_ATTRIBUTE_TRACE_ID,
    LOG_ATTRIBUTE_OPERATION_NAME,
    PLATFORM_INFO_KEY_IMAGE,
)
from apollo.agent.operation_utils import OperationUtils
from apollo.common.agent.models import (
    AgentCommands,
    AgentHealthInformation,
    AgentConfigurationError,
    AgentOperation,
)
from apollo.agent.proxy_client_factory import ProxyClientFactory
from apollo.agent.settings import VERSION, BUILD_NUMBER
from apollo.agent.updater import AgentUpdater
from apollo.agent.upgrade_validation import (
    get_configured_allowed_repos,
    validate_upgrade_image,
)
from apollo.agent.utils import AgentUtils
from apollo.credentials.factory import (
    CredentialsFactory,
    SELF_HOSTED_CREDENTIALS_TYPE,
)
from apollo.credentials.schema import (
    get_credentials_schema as get_credentials_schema_for_connection_type,
    validate as validate_credentials_against_schema,
)
from apollo.integrations.aws.asm_proxy_client import SecretsManagerProxyClient
from apollo.integrations.base_proxy_client import BaseProxyClient
from apollo.integrations.storage.storage_proxy_client import StorageProxyClient
from apollo.common.interfaces.agent_response import AgentResponse
from apollo.validators.validate_network import ValidateNetwork

logger = logging.getLogger(__name__)


class Agent:
    def __init__(self, logging_utils: LoggingUtils):
        self._logging_utils = logging_utils
        self._platform_provider: Optional[AgentPlatformProvider] = None
        self._log_context: Optional[AgentLogContext] = None

        # Setup AWS CA bundle if configured, ensuring all boto3/botocore operations use it
        self.setup_aws_ca_bundle()

        # A typo in MCD_INTEGRATIONS selects nothing: say so in the logs, not only in health.
        log_selection_warnings()

    @property
    def platform(self) -> str:
        """
        The name of the platform running this agent, for example: Generic, AWS, GCP, etc.
        """
        return (
            self._platform_provider.platform
            if self._platform_provider
            else PLATFORM_GENERIC
        )

    @property
    def platform_info(self) -> Optional[Dict]:
        """
        Dictionary containing platform specific information, it could be container information like versions or
        some other settings relevant to the container.
        """
        return (
            self._platform_provider.platform_info if self._platform_provider else None
        )

    @property
    def updater(self) -> Optional[AgentUpdater]:
        return self._platform_provider.updater if self._platform_provider else None

    @property
    def platform_provider(self) -> Optional[AgentPlatformProvider]:
        return self._platform_provider

    @platform_provider.setter
    def platform_provider(self, value: Optional[AgentPlatformProvider]):
        self._platform_provider = value

    @property
    def log_context(self) -> Optional[AgentLogContext]:
        return self._log_context

    @log_context.setter
    def log_context(self, log_context: Optional[AgentLogContext]):
        self._log_context = log_context

    def health_information(
        self, trace_id: Optional[str], full: bool = False
    ) -> AgentHealthInformation:
        """
        Returns platform and environment information about the agent:
        - version
        - build
        - platform
        - env (some relevant env information like `sys.version` or vars like PYTHON_VERSION and MCD_*)
        - specific platform information set using `platform_info` setter
        - the received value for `trace_id` if any
        :param trace_id: The optional trace id to include back in the response.
        :param full: If true extra information like outbound IP address will be included, defaults to false.
        :return: an `AgentHealthInformation` object that can be converted to JSON.
        """
        with self._inject_log_context("health_information", trace_id):
            logger.info(
                "Health information request received",
                extra=self._logging_utils.build_extra(
                    trace_id=trace_id,
                    operation_name="health_information",
                ),
            )
            warnings: List[str] = []
            platform_info = {**(self.platform_info or {})}
            if self.updater:
                try:
                    platform_info[PLATFORM_INFO_KEY_IMAGE] = (
                        self.updater.get_current_image()
                    )
                except Exception as exc:
                    logger.warning(f"Failed to retrieve current image: {exc}")
                    platform_info[PLATFORM_INFO_KEY_IMAGE] = None
                    warnings.append(f"Failed to retrieve current image: {exc}")
            # The selection: MCD_INTEGRATIONS (in env) or the custom build marker (below);
            # report names it cannot use and a variable that differs from the marker.
            warnings.extend(selection_warnings())
            env = self._env_dictionary()
            custom_build = get_custom_build()
            if custom_build:
                platform_info[PLATFORM_INFO_KEY_CUSTOM_BUILD] = True
                platform_info[PLATFORM_INFO_KEY_CUSTOM_BUILD_INTEGRATIONS] = list(
                    custom_build.integrations
                )
                warnings.extend(custom_build.problems)
                # The cloud a custom image serves (optional key, absent on a full image), and
                # a cloud marker that cannot be read or names no known cloud.
                image_cloud = get_image_cloud()
                if image_cloud is not None:
                    platform_info[PLATFORM_INFO_KEY_CUSTOM_BUILD_CLOUD] = (
                        image_cloud.name
                    )
                warnings.extend(cloud_warnings())
                if os.getenv(IS_REMOTE_UPGRADABLE_ENV_VAR, "").lower() == "true":
                    warnings.append(
                        f"{IS_REMOTE_UPGRADABLE_ENV_VAR} is true but ignored: "
                        "remote upgrades are not supported for custom agent images"
                    )
                # A custom image refuses remote upgrades whatever the environment says; report
                # it the way the existing flag is read, so callers that only know the flag see it.
                env[IS_REMOTE_UPGRADABLE_ENV_VAR] = "false"
        return AgentHealthInformation(
            version=VERSION,
            build=BUILD_NUMBER,
            platform=self.platform,
            env=env,
            platform_info=platform_info,
            trace_id=trace_id,
            extra=self._extra_health_information() if full else None,
            warnings=warnings if warnings else None,
        )

    @staticmethod
    def _extra_health_information():
        return {
            "outbound_ip_address": AgentUtils.get_outbound_ip_address(),
        }

    def validate_tcp_open_connection(
        self,
        host: Optional[str],
        port_str: Optional[str],
        timeout_str: Optional[str],
        trace_id: Optional[str] = None,
    ):
        """
        Tests if a destination is reachable and accepts requests. Opens a TCP Socket to the specified host and port.
        :param host: Host to check, will raise `BadRequestError` if None.
        :param port_str: Port to check as a string containing the numeric port value, will raise `BadRequestError`
            if None or non-numeric.
        :param timeout_str: Timeout in seconds as a string containing the numeric value, will raise `BadRequestError`
            if non-numeric. Defaults to 5 seconds.
        :param trace_id: Optional trace ID received from the client that will be included in the response, if present.
        """
        with self._inject_log_context("test_network_open", trace_id):
            logger.info(
                "Validate TCP Open request received",
                extra=self._logging_utils.build_extra(
                    trace_id=trace_id,
                    operation_name="test_network_open",
                    extra=dict(
                        host=host,
                        port=port_str,
                        timeout=timeout_str,
                    ),
                ),
            )
            return ValidateNetwork.validate_tcp_open_connection(
                host, port_str, timeout_str, trace_id
            )

    def validate_telnet_connection(
        self,
        host: Optional[str],
        port_str: Optional[str],
        timeout_str: Optional[str],
        trace_id: Optional[str] = None,
    ) -> AgentResponse:
        """
        Checks if a telnet connection is usable.

        Retired validation: `telnetlib` was removed from the Python stdlib in 3.13
        (PEP 594). The endpoint is kept for frontend compatibility but now maps to
        the TCP-open check (see `ValidateNetwork.validate_tcp_open_connection`).

        :param host: Host to check, will raise `BadRequestError` if None.
        :param port_str: Port to check as a string containing the numeric port value, will raise `BadRequestError`
            if None or non-numeric.
        :param timeout_str: Timeout in seconds as a string containing the numeric value, will raise `BadRequestError`
            if non-numeric. Defaults to 5 seconds.
        :param trace_id: Optional trace ID received from the client that will be included in the response, if present.
        """
        with self._inject_log_context("test_network_telnet", trace_id):
            logger.info(
                "Validate Telnet connection request received",
                extra=self._logging_utils.build_extra(
                    trace_id=trace_id,
                    operation_name="test_network_telnet",
                    extra=dict(
                        host=host,
                        port=port_str,
                        timeout=timeout_str,
                    ),
                ),
            )
            return ValidateNetwork.validate_telnet_connection(
                host, port_str, timeout_str, trace_id
            )

    def perform_dns_lookup(
        self,
        host: Optional[str],
        port_str: Optional[Union[int, str]],
        trace_id: Optional[str] = None,
    ) -> AgentResponse:
        """
        Performs a DNS lookup for the given host name.
        :param host: Host to check, will raise `BadRequestError` if None.
        :param port_str: Optional port to pass to `getaddrinfo` API, both int and
            string are supported. Using `port_str` to be consistent with the other methods.
        :param trace_id: Optional trace ID received from the client that will be included in
            the response, if present.
        """
        with self._inject_log_context("perform_dns_lookup", trace_id):
            logger.info(
                "DNS lookup request received",
                extra=self._logging_utils.build_extra(
                    trace_id=trace_id,
                    operation_name="perform_dns_lookup",
                    extra=dict(
                        host=host,
                        port=port_str,
                    ),
                ),
            )
            return ValidateNetwork.perform_dns_lookup(host, port_str, trace_id)

    def validate_http_connection(
        self,
        url: Optional[str],
        include_response_str: Optional[Union[bool, str]],
        timeout_str: Optional[Union[int, str]],
        trace_id: Optional[str],
    ) -> AgentResponse:
        """
        Performs a GET request to test the provider URL.
        :param url: The URL to test, will raise `BadRequestError` if None.
        :param include_response_str: Optional boolean indicating if the response should be sent back.
        :param timeout_str: Timeout in seconds as a string containing the numeric value,
            will raise `BadRequestError` if non-numeric. Defaults to 10 seconds.
        :param trace_id: Optional trace ID received from the client that will be included in
            the response, if present.
        """
        with self._inject_log_context("validate_http_connection", trace_id):
            logger.info(
                "HTTP connection test request received",
                extra=self._logging_utils.build_extra(
                    trace_id=trace_id,
                    operation_name="validate_http_connection",
                    extra=dict(
                        url=url,
                        include_response=include_response_str,
                        timeout=timeout_str,
                    ),
                ),
            )
            return ValidateNetwork.validate_http_connection(
                url=url,
                include_response_str=include_response_str,
                timeout_str=timeout_str,
            )

    def get_outbound_ip_address(
        self,
        trace_id: Optional[str] = None,
    ) -> AgentResponse:
        """
        Returns the public IP address used by the agent for outbound connections.
        :param trace_id: Optional trace ID received from the client that will be included in the response, if present.
        """
        with self._inject_log_context("get_outbound_ip_address", trace_id):
            logger.info(
                "Get Outbound IP Address request received",
                extra=self._logging_utils.build_extra(
                    trace_id=trace_id,
                    operation_name="get_outbound_ip_address",
                ),
            )
            return AgentResponse(
                {
                    "outbound_ip_address": AgentUtils.get_outbound_ip_address(),
                },
                200,
                trace_id,
            )

    def update(
        self,
        trace_id: Optional[str],
        image: Optional[str],
        timeout_seconds: Optional[int],
        **kwargs,  # type: ignore
    ) -> AgentResponse:
        """
        Updates the agent to the specified image, see AgentUpdater for more information about the supported
        parameters.
        A custom image (built with only some integrations, see `apollo.agent.custom_build`) refuses
        every update request with `RemoteUpgradeNotSupportedError`, whatever the env vars say.
        Otherwise this method checks if there's an agent updater installed in `agent.updater`
        property and that the env var `MCD_AGENT_IS_REMOTE_UPGRADABLE` is set to `true`.
        When an image is specified it must pass `validate_upgrade_image`: it has to come from the same
        registry/namespace as the currently running image (widenable via `MCD_AGENT_UPGRADE_ALLOWED_REPOS`)
        and must not be older than the running version. This prevents the upgrade path from being used to
        deploy arbitrary or downgraded images.
        The returned response is a dictionary returned by the agent updater implementation.
        """
        with self._inject_log_context("update", trace_id):
            try:
                result = self._perform_update(
                    trace_id=trace_id,
                    image=image,
                    timeout_seconds=timeout_seconds,
                    **kwargs,
                )
                return AgentUtils.agent_ok_response(result, trace_id)
            except Exception:  # noqa
                return AgentUtils.agent_response_for_last_exception("Update failed:")

    def get_update_logs(
        self,
        trace_id: Optional[str],
        start_time: datetime,
        limit: int,
    ) -> AgentResponse:
        """
        Returns up to `limit` log events from the updater after the given datetime.
        This method checks if there's an agent updater installed in `agent.updater` property and that
        the env var `MCD_AGENT_IS_REMOTE_UPGRADABLE` is set to `true`.
        The returned response is dictionary with an "events" attribute containing the
        list of dictionaries returned by the agent updater implementation.
        """
        with self._inject_log_context("get_update_logs", trace_id):
            try:
                logger.info(
                    "update logs requested",
                    extra=self._logging_utils.build_extra(
                        trace_id=trace_id,
                        operation_name="get_update_logs",
                        extra={
                            "start_time": start_time.isoformat(),
                            "limit": limit,
                        },
                    ),
                )
                updater = self._check_updater()
                events = updater.get_update_logs(
                    start_time=start_time,
                    limit=limit,
                )
                return AgentUtils.agent_ok_response(
                    {
                        "events": events,
                    },
                    trace_id,
                )
            except Exception:  # noqa
                return AgentUtils.agent_response_for_last_exception(
                    "get_update_logs failed:"
                )

    def get_infra_details(self, trace_id: Optional[str]) -> AgentResponse:
        """
        Returns the infrastructure details returned by the `infra_provider` set on this agent.
        An error is returned if no infra_provider is set.
        """
        with self._inject_log_context("get_infra_details", trace_id):
            try:
                logger.info("infra_details requested")
                if not self._platform_provider:
                    raise AgentConfigurationError("No platform_provider set")
                details = self._platform_provider.get_infra_details()
                return AgentUtils.agent_ok_response(details, trace_id)
            except Exception:  # noqa
                return AgentUtils.agent_response_for_last_exception(
                    "get_infra_details failed:"
                )

    def get_supported_connector_types(self, trace_id: Optional[str]) -> AgentResponse:
        """
        Returns the connector types this agent supports, split into
        native (built-in), custom, custom_etl, and custom_bi categories.
        """
        with self._inject_log_context("get_supported_connector_types", trace_id):
            try:
                logger.info("get_supported_connector_types requested")
                from apollo.agent.proxy_client_factory import (
                    get_native_connection_types,
                )
                from apollo.integrations.custom.custom_proxy_client import (
                    CustomProxyClient,
                )
                from apollo.integrations.custom_etl.custom_etl_proxy_client import (
                    CustomEtlProxyClient,
                )
                from apollo.integrations.custom_bi.custom_bi_proxy_client import (
                    CustomBiProxyClient,
                )

                return AgentUtils.agent_ok_response(
                    {
                        "connector_types": {
                            "native": get_native_connection_types(),
                            "custom": CustomProxyClient.get_custom_connector_types(),
                            "custom_etl": CustomEtlProxyClient.get_custom_etl_connector_types(),
                            "custom_bi": CustomBiProxyClient.get_custom_bi_connector_types(),
                        }
                    },
                    trace_id,
                )
            except Exception:  # noqa
                return AgentUtils.agent_response_for_last_exception(
                    "get_supported_connector_types failed:"
                )

    def get_connection_manifests(self, trace_id: Optional[str]) -> AgentResponse:
        """
        Returns manifests, capabilities, and templates for all custom
        connectors (warehouse, ETL, and BI) installed on this agent.
        """
        with self._inject_log_context("get_connection_manifests", trace_id):
            try:
                logger.info("get_connection_manifests requested")
                from apollo.integrations.custom.custom_proxy_client import (
                    CustomProxyClient,
                )
                from apollo.integrations.custom_etl.custom_etl_proxy_client import (
                    CustomEtlProxyClient,
                )
                from apollo.integrations.custom_bi.custom_bi_proxy_client import (
                    CustomBiProxyClient,
                )

                manifests = CustomProxyClient.get_connection_manifests()
                manifests.update(CustomEtlProxyClient.get_connection_manifests())
                manifests.update(CustomBiProxyClient.get_connection_manifests())
                return AgentUtils.agent_ok_response(manifests, trace_id)
            except Exception:  # noqa
                return AgentUtils.agent_response_for_last_exception(
                    "get_connection_manifests failed:"
                )

    def _check_updater(self) -> AgentUpdater:
        if not self.updater:
            raise AgentConfigurationError("No updater configured")
        return self.updater

    def _perform_update(
        self,
        trace_id: Optional[str],
        image: Optional[str],
        timeout_seconds: Optional[int],
        **kwargs,  # type: ignore
    ) -> Dict:
        # Before every other check: a custom image refuses image, parameter and restart requests.
        if get_custom_build():
            logger.warning(
                "Update refused: custom agent image",
                extra=self._logging_utils.build_extra(
                    trace_id=trace_id,
                    operation_name="update",
                    # Names only: parameter values (e.g. Azure env settings) are not logged.
                    extra={"image": image, "arguments": sorted(kwargs)},
                ),
            )
            raise RemoteUpgradeNotSupportedError()
        updater = self._check_updater()
        upgradable = os.getenv(IS_REMOTE_UPGRADABLE_ENV_VAR, "false").lower() == "true"
        if not upgradable:
            raise AgentConfigurationError("Remote upgrades are disabled for this agent")

        if image:
            validate_upgrade_image(
                image=image,
                current_image=updater.get_current_image(),
                current_version=VERSION,
                extra_allowed_repos=get_configured_allowed_repos(),
            )

        log_payload = self._logging_utils.build_extra(
            trace_id=trace_id,
            operation_name="update",
            extra={"timeout": timeout_seconds, "image": image, **kwargs},
        )
        logger.info(
            "Update requested",
            extra=log_payload,
        )

        update_result: Dict
        try:
            update_result = updater.update(
                image=image,
                timeout_seconds=timeout_seconds,
                **kwargs,
            )
        except Exception:
            logger.exception("Update failed", extra=log_payload)
            raise

        logger.info("Update complete", extra=log_payload)
        return update_result

    @classmethod
    def _env_dictionary(cls) -> Dict:
        env: Dict[str, Optional[str]] = {
            "PYTHON_SYS_VERSION": sys.version,
            "CPU_COUNT": str(os.cpu_count()),
        }
        # Filtered as well, so a credential-named var added to agent-base's
        # HEALTH_ENV_VARS cannot bypass the predicate by being on the allowlist.
        env.update(
            {
                env_var: os.getenv(env_var)
                for env_var in HEALTH_ENV_VARS
                if os.getenv(env_var) and not is_sensitive_env_var_name(env_var)
            }
        )
        # Also surface any MCD_-prefixed env var not already covered by the
        # allowlist, as long as its name doesn't look sensitive. Lets new
        # operational toggles (e.g. MCD_ORACLE_THICK_MODE) show up in health
        # without having to extend HEALTH_ENV_VARS in agent-base each time.
        env.update(
            {
                key: value
                for key, value in os.environ.items()
                if key.startswith("MCD_")
                and key not in env
                and not is_sensitive_env_var_name(key)
            }
        )
        # The additional-env-vars blob is a single non-sensitive-named var, so the
        # per-key filter above can't protect secrets nested inside it — redact
        # sensitive-named entries within it before returning.
        blob = env.get(ADDITIONAL_ENV_VARS_ENV_VAR)
        if blob:
            env[ADDITIONAL_ENV_VARS_ENV_VAR] = sanitized_blob_for_health(blob)
        return env

    def validate_self_hosted_credentials(
        self,
        connection_type: str,
        credentials: Optional[Dict],
        trace_id: Optional[str] = None,
    ) -> AgentResponse:
        """Validate a self-hosted credentials envelope end-to-end.

        Owns the full pipeline so both transport layers (Flask and the
        egress event handler) hand off a raw credentials envelope and get
        the same behavior:

        1. **Self-hosted guard** — reject envelopes missing
           ``self_hosted_credentials_type``. The endpoint exists to validate
           the self-hosted flow specifically; ``CredentialsFactory`` would
           otherwise fall back to a passthrough service and the schema
           check would run without exercising the secret fetch.
        2. **Integration check** — a custom image built without the
           connection type's integration refuses it (``IntegrationNotAvailableError``,
           HTTP 400) before reading the secret, with the error ``execute_operation``
           returns for it.
        3. **Fetch + decode** — exercise the same ``CredentialsFactory``
           path ``execute_operation`` uses. Failures (permission denied,
           secret not found, JSON parse, KMS decrypt, env var missing,
           file not found) are wrapped with the same ``Failed to read
           self-hosted credentials:`` prefix so customers see identical
           messages across both transports.
        4. **Schema validation** — run the per-connector cerberus schema
           against the decoded JSON. Returns cerberus's native errors
           dict (empty iff valid) at HTTP 200.

        Returns:
            ``AgentResponse``. Body on success is
            ``{"valid": bool, "connection_type": str, "errors": dict}``;
            on guard, refusal or fetch failure, the standard error envelope with
            ``__mcd_error__`` at HTTP 400.
        """
        with self._inject_log_context(
            f"{connection_type}/validate_self_hosted_credentials", trace_id
        ):
            logger.info(
                "Validate self-hosted credentials request received",
                extra=self._logging_utils.build_extra(
                    trace_id=trace_id,
                    operation_name="validate_self_hosted_credentials",
                    extra={"connection_type": connection_type},
                ),
            )

            if not credentials or not credentials.get(SELF_HOSTED_CREDENTIALS_TYPE):
                return AgentUtils.agent_response_for_error(
                    "This endpoint validates self-hosted credentials only. "
                    f"Missing required '{SELF_HOSTED_CREDENTIALS_TYPE}' in the "
                    "credentials envelope.",
                    status_code=400,
                    trace_id=trace_id,
                )

            try:
                # A custom image refuses a connection type it was built without before reading
                # the secret, with the same error the connection test's operations get.
                check_connection_type_allowed(connection_type)
            except IntegrationNotAvailableError:
                logger.exception("Connection type refused")
                return AgentUtils.agent_response_for_last_exception(
                    status_code=400, trace_id=trace_id
                )
            except Exception:  # noqa: BLE001 — e.g. the manifest cannot be read
                # Its own branch: the secret was not read, so not a credentials error.
                logger.exception("Failed to check the integrations this agent serves")
                return AgentUtils.agent_response_for_last_exception(
                    prefix="Failed to check the integrations this agent serves:",
                    status_code=400,
                    trace_id=trace_id,
                )

            try:
                credential_service = CredentialsFactory.get_credentials_service(
                    credentials
                )
                decoded = credential_service.get_credentials(credentials)
            except IntegrationNotAvailableError:
                # A custom image's refusal (apollo.agent.clouds), already a whole sentence. No
                # prefix: the redactor reads "credentials: <word>" as a secret.
                logger.exception("Self-hosted credentials refused")
                return AgentUtils.agent_response_for_last_exception(
                    status_code=400, trace_id=trace_id
                )
            except Exception:  # noqa: BLE001 — mirror execute_operation envelope
                logger.exception("Failed to read self-hosted credentials")
                return AgentUtils.agent_response_for_last_exception(
                    prefix="Failed to read self-hosted credentials:",
                    status_code=400,
                    trace_id=trace_id,
                )

            cerberus_schema = get_credentials_schema_for_connection_type(
                connection_type
            )
            if cerberus_schema is None:
                return AgentUtils.agent_response_for_error(
                    f"Connection type not supported for self-hosted credentials validation: {connection_type}",
                    status_code=400,
                    trace_id=trace_id,
                )
            errors = validate_credentials_against_schema(cerberus_schema, decoded)
            return AgentUtils.agent_ok_response(
                {
                    "valid": not errors,
                    "connection_type": connection_type,
                    "errors": errors,
                },
                trace_id,
            )

    def execute_operation(
        self,
        connection_type: str,
        operation_name: str,
        operation_dict: Optional[Dict],
        credentials: Optional[Dict],
        ctp_config: Optional[Dict] = None,
    ) -> AgentResponse:
        """
        Executes an operation for the given connection type using the provided credentials.
        The proxy client factory is used to get a proxy client for the given connection type
        and then the list of commands in the operation are executed on the client object.
        :param connection_type: for example "bigquery"
        :param operation_name: operation name, just for logging purposes
        :param operation_dict: the required dictionary containing the definition of the operation to run,
            if None an error will be raised.
        :param credentials: the optional credentials dictionary
        :return: the result of executing the given operation
        """
        if not operation_dict:
            return AgentUtils.agent_response_for_error(
                "operation is a required parameter", status_code=400
            )
        try:
            operation = AgentCommands.from_dict(operation_dict)
        except Exception:  # noqa
            logger.exception("Failed to read operation")
            return AgentUtils.agent_response_for_last_exception(
                prefix="Failed to read operation:", status_code=400
            )

        return self._execute_with_client(
            connection_type,
            operation_name,
            credentials,
            operation,
            lambda client: self._execute(client, operation_name, operation),
            ctp_config=ctp_config,
        )

    def _execute_with_client(
        self,
        connection_type: str,
        operation_name: str,
        credentials: Optional[Dict],
        operation: AgentOperation,
        func: Callable[[BaseProxyClient], Any],
        ctp_config: Optional[Dict] = None,
    ):
        with self._inject_log_context(
            f"{connection_type}/{operation_name}", operation.trace_id
        ):
            response: Optional[AgentResponse] = None
            client: Optional[BaseProxyClient] = None
            try:
                client = ProxyClientFactory.get_proxy_client(
                    connection_type,
                    credentials,
                    operation.skip_cache,
                    self.platform,
                    ctp_config=ctp_config,
                )
                response = self._execute_client_operation(
                    connection_type, client, operation_name, operation, func
                )
                return response
            except Exception:  # noqa
                return AgentUtils.agent_response_for_last_exception(client=client)
            finally:
                # A custom ctp_config also bypasses the cache (see
                # get_proxy_client), so such clients are never cached and must be
                # closed here just like skip_cache ones — otherwise the temp
                # credential files they registered linger until __del__/GC.
                non_cached = operation.skip_cache or ctp_config is not None
                if client and non_cached:
                    # make sure non-cached clients are closed (also deletes any
                    # registered temp files), on both the success and error paths
                    client.close()
                elif response is None or response.is_error:
                    # discard cached clients that raised exceptions, clients like
                    # Redshift keep failing after an error
                    ProxyClientFactory.dispose_proxy_client(
                        connection_type, credentials, operation.skip_cache
                    )

    def _execute_client_operation(
        self,
        connection_type: str,
        client: BaseProxyClient,
        operation_name: str,
        operation: AgentOperation,
        func: Callable[[BaseProxyClient], AgentResponse],
    ) -> AgentResponse:
        start_time = time.time()
        logger.info(
            f"Executing operation: {connection_type}/{operation_name}",
            extra=self._logging_utils.build_extra(
                operation.trace_id,
                operation_name,
                client.log_payload(operation),
            ),
        )

        result = func(client)
        logger.debug(
            f"Operation executed: {connection_type}/{operation_name}",
            extra=self._logging_utils.build_extra(
                operation.trace_id,
                operation_name,
                dict(elapsed_time=time.time() - start_time),
            ),
        )
        response = AgentResponse(result or {}, 200, operation.trace_id)
        if operation.can_use_pre_signed_url() or operation.can_compress_response():
            size = response.calculate_result_size()

            if client.allows_result_location and operation.must_use_pre_signed_url(
                size
            ):
                key = f"responses/{operation.trace_id}"
                storage_client = StorageProxyClient(self.platform)
                contents = response.serialize_result(
                    unwrap_result=operation.must_unwrap_result()
                )
                if operation.must_compress_response_file():
                    contents = gzip.compress(contents.encode("utf-8"))
                    response.compressed = True
                storage_client.write(
                    key=key,
                    obj_to_write=contents,
                )
                expiration_seconds = int(
                    os.getenv(
                        PRE_SIGNED_URL_RESPONSE_EXPIRATION_SECONDS_ENV_VAR,
                        PRE_SIGNED_URL_RESPONSE_EXPIRATION_SECONDS_DEFAULT_VALUE,
                    )
                )
                url = storage_client.generate_presigned_url(key, expiration_seconds)
                response.use_location(url)
                logger.info(
                    f"Generated pre-signed url for operation: {connection_type}/{operation_name}",
                    extra=self._logging_utils.build_extra(
                        operation.trace_id,
                        operation_name,
                        dict(
                            key=key,
                            unwrap_result=operation.must_unwrap_result(),
                            compressed=response.compressed,
                        ),
                    ),
                )
            elif operation.must_compress_response(size):
                response.result = gzip.compress(
                    response.serialize_result().encode("utf-8")
                )
                response.compressed = True

        return response

    def _execute(
        self,
        client: BaseProxyClient,
        operation_name: str,
        commands: AgentCommands,
    ) -> Optional[Any]:
        context: Dict[str, Any] = {
            CONTEXT_VAR_CLIENT: client,
        }
        context[CONTEXT_VAR_UTILS] = OperationUtils(context)

        result = AgentEvaluationUtils.execute(
            context,
            self._logging_utils,
            operation_name,
            commands.commands,
            commands.trace_id,
        )
        # clear cyclic reference involving the client, which delays the release of memory
        context.clear()
        return result

    @contextmanager
    def _inject_log_context(self, operation_name: str, trace_id: Optional[str]):
        if self._log_context:
            context = {
                LOG_ATTRIBUTE_OPERATION_NAME: operation_name,
            }
            if trace_id:
                context[LOG_ATTRIBUTE_TRACE_ID] = trace_id

            self._log_context.set_agent_context(context)
        try:
            yield None
        finally:
            if self._log_context:
                self._log_context.set_agent_context({})

    @staticmethod
    def setup_aws_ca_bundle() -> None:
        """
        Sets up AWS CA bundle for all boto3/botocore operations.

        If MCD_AWS_CA_BUNDLE_SECRET_NAME environment variable is set, this method:
        1. Fetches the CA bundle data from AWS Secrets Manager using the secret name/ARN
        2. Creates a temporary .pem file with the CA bundle data (if not already exists)
        3. Sets the AWS_CA_BUNDLE environment variable to point to this file

        This ensures all boto3/botocore clients use the custom CA bundle.
        """
        secret_name = os.getenv(MCD_AWS_CA_BUNDLE_SECRET_NAME_ENV_VAR)
        if not secret_name:
            # Ensure the env var is not being preserved in a
            # warm container from a previous invocation.
            os.environ.pop("AWS_CA_BUNDLE", None)
            return

        # Use a predictable filename so we can check if it already exists
        temp_path = AgentUtils.ensure_temp_path("ca_bundle")
        ca_bundle_file_path = os.path.join(temp_path, "aws_ca_bundle.pem")

        try:
            # Fetch CA bundle data from AWS Secrets Manager using the default
            # CA bundle.
            with open(ssl.get_default_verify_paths().cafile, "r") as f:
                default_ca_bundle = f.read()
            asm_client = SecretsManagerProxyClient(
                credentials={"ssl_options": {"ca_data": default_ca_bundle}}
            )
            ca_bundle_data = asm_client.get_secret_string(secret_name)

            if not ca_bundle_data:
                raise ValueError(
                    f"No secret string found for secret name: {secret_name}"
                )

            # Create the CA bundle file
            with open(ca_bundle_file_path, "w") as f:
                f.write(ca_bundle_data)

            # Ensure the file has appropriate permissions
            os.chmod(ca_bundle_file_path, 0o600)
        except Exception as e:
            raise ValueError(
                f"Failed to setup CA bundle from secret '{secret_name}': {e}"
            )

        # Set the AWS_CA_BUNDLE environment variable that boto3/botocore will use
        os.environ["AWS_CA_BUNDLE"] = ca_bundle_file_path
