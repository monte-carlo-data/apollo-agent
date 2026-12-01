from typing import Any, Dict, Optional
from urllib.parse import quote, urlparse

import msal

from apollo.integrations.http.http_proxy_client import HttpProxyClient
from apollo.integrations.http.relative_path import (
    has_dot_segment,
    validate_relative_rest_path,
)
from apollo.integrations.powerbi.msal_auth import raise_for_msal_response

ARM_HOST = "management.azure.com"
ARM_SCOPE = "https://management.azure.com/.default"
_AUTHORITY_URL_PREFIX = "https://login.microsoftonline.com/"
_REQUIRED_FIELDS = (
    "tenant_id",
    "client_id",
    "client_secret",
    "subscription_id",
    "resource_group_name",
    "factory_name",
)


class AzureDataFactoryProxyClient(HttpProxyClient):
    """
    Azure Data Factory proxy client.

    The DC sends paths relative to the factory (or Azure's absolute ``nextLink``); the agent
    builds the URL and attaches an ARM token acquired per request, so the service principal
    never leaves the agent.
    """

    def __init__(self, credentials: Optional[Dict], **kwargs: Any):  # noqa
        super().__init__(credentials=credentials, **kwargs)
        connect_args = self._credentials or {}
        missing = [f for f in _REQUIRED_FIELDS if not connect_args.get(f)]
        if missing:
            raise ValueError(
                f"Missing Azure Data Factory credentials: {', '.join(missing)}"
            )
        self._tenant_id: str = connect_args["tenant_id"]
        self._client_id: str = connect_args["client_id"]
        self._client_secret: str = connect_args["client_secret"]
        self._factory_url = (
            f"https://{ARM_HOST}"
            f"/subscriptions/{quote(connect_args['subscription_id'], safe='')}"
            f"/resourceGroups/{quote(connect_args['resource_group_name'], safe='')}"
            "/providers/Microsoft.DataFactory"
            f"/factories/{quote(connect_args['factory_name'], safe='')}"
        )
        # Created lazily: MSAL fetches the authority's metadata on construction.
        self._msal_app: Optional[msal.ConfidentialClientApplication] = None

    def do_request(self, url: str, *args: Any, **kwargs: Any) -> Any:  # type: ignore[override]
        return super().do_request(self._resolve_url(url), *args, **kwargs)

    def _resolve_url(self, url: str) -> str:
        parsed = urlparse(url)
        if not parsed.scheme and not parsed.netloc:
            path = f"/{url.lstrip('/')}"
            validate_relative_rest_path(path)
            return f"{self._factory_url}{path}"
        if (
            has_dot_segment(parsed.path)
            or parsed.scheme != "https"
            or (parsed.hostname or "").lower() != ARM_HOST
            or parsed.port not in (None, 443)
        ):
            # Never echo the URL: nextLinks and foreign URLs can carry tokens.
            raise ValueError(
                f"Azure Data Factory requests must target https://{ARM_HOST}"
            )
        return url

    def _attach_auth_header(self, headers: Dict, url: Optional[str] = None) -> None:
        host = urlparse(url).hostname if url else None
        if (host or "").lower() == ARM_HOST:
            headers["Authorization"] = f"Bearer {self._acquire_token()}"

    def _acquire_token(self) -> str:
        app = self._msal_app
        if app is None:
            app = self._msal_app = msal.ConfidentialClientApplication(
                client_id=self._client_id,
                client_credential=self._client_secret,
                authority=f"{_AUTHORITY_URL_PREFIX}{self._tenant_id}",
            )
        # Every request asks MSAL, whose in-memory cache returns the token until it nears expiry.
        response = app.acquire_token_for_client(scopes=[ARM_SCOPE])
        raise_for_msal_response(response)
        assert response is not None
        return response["access_token"]
