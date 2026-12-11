import sys
import traceback
from typing import Optional, Dict, Tuple
from urllib.parse import SplitResult, urlunsplit, urlparse

from apollo.agent.custom_build import (
    REMOTE_UPGRADE_NOT_SUPPORTED_ERROR_TYPE,
    RemoteUpgradeNotSupportedError,
)
from apollo.agent.integrations import (
    INTEGRATION_NOT_AVAILABLE_ERROR_TYPE,
    IntegrationNotAvailableError,
)
from apollo.common.agent.utils import AgentUtils as BaseAgentUtils
from apollo.integrations.base_proxy_client import BaseProxyClient
from apollo.common.interfaces.agent_response import AgentResponse


class AgentUtils(BaseAgentUtils):
    """
    Helper methods to create success/failure responses.
    """

    @classmethod
    def agent_response_for_last_exception(
        cls,
        prefix: Optional[str] = None,
        status_code: int = 200,
        trace_id: Optional[str] = None,
        client: Optional[BaseProxyClient] = None,
    ) -> AgentResponse:
        return AgentResponse(
            cls.response_for_last_exception(prefix=prefix, client=client),
            status_code,
            trace_id,
        )

    @classmethod
    def response_for_last_exception(
        cls, client: Optional[BaseProxyClient] = None, prefix: Optional[str] = None
    ) -> Dict:
        last_type, last_value, _ = sys.exc_info()
        error = str(last_value)
        exception_message = " ".join(
            traceback.format_exception_only(last_type, last_value)
        )
        if prefix:
            error = f"{prefix} {error}"
        stack_trace = traceback.format_tb(last_value.__traceback__)  # type: ignore
        error_type, error_attrs = cls._get_error_details(last_value, client)  # type: ignore
        return cls._response_for_error(
            error,
            exception_message=exception_message,
            stack_trace=stack_trace,
            error_type=error_type,
            error_attrs=error_attrs,
        )

    @staticmethod
    def normalize_url(
        url: str,
        path: str = "",
        with_scheme: bool = True,
        scheme: str = "https",
        keep_scheme: bool = False,
    ) -> str:
        # Removes any trailing slashes
        url_parts = urlparse(url.rstrip("/"))
        path = "/" + path.lstrip("/") if path else ""
        if with_scheme:
            # Adds scheme if missing
            return urlunsplit(
                SplitResult(
                    scheme=(
                        url_parts.scheme if keep_scheme and url_parts.scheme else scheme
                    ),
                    netloc=url_parts.netloc if url_parts.netloc else url_parts.path,
                    path=path,
                    query="",
                    fragment="",
                )
            )
        else:
            # Removes scheme if provided
            return (url_parts.netloc if url_parts.netloc else url_parts.path) + path

    @staticmethod
    def _get_error_details(
        error: Exception, client: Optional[BaseProxyClient] = None
    ) -> Tuple[Optional[str], Optional[Dict]]:
        if isinstance(error, IntegrationNotAvailableError):
            return INTEGRATION_NOT_AVAILABLE_ERROR_TYPE, error.error_attrs
        if isinstance(error, RemoteUpgradeNotSupportedError):
            return REMOTE_UPGRADE_NOT_SUPPORTED_ERROR_TYPE, None
        if client:
            return client.get_error_type(error), client.get_error_extra_attributes(
                error
            )
        return None, None
