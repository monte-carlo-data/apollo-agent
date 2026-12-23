from typing import Any, Dict, Optional, Tuple
from urllib.parse import quote, urlparse, urlsplit

import msal

from apollo.integrations.http.http_proxy_client import HttpProxyClient
from apollo.integrations.http.relative_path import (
    has_dot_segment,
    raw_url_trusted_host,
    validate_relative_rest_path,
)
from apollo.integrations.powerbi.msal_auth import (
    _AUTHORITY_URL_PREFIX,
    raise_for_msal_response,
)

ARM_HOST = "management.azure.com"
ARM_SCOPE = "https://management.azure.com/.default"
_REQUIRED_FIELDS = (
    "tenant_id",
    "client_id",
    "client_secret",
    "subscription_id",
    "resource_group_name",
    "factory_name",
)


def _casefold_ids(*ids: str) -> Tuple[str, ...]:
    return tuple(i.casefold() for i in ids)


class AzureDataFactoryProxyClient(HttpProxyClient):
    """
    Azure Data Factory proxy client.

    The DC sends paths relative to the factory (or Azure's absolute ``nextLink``); the agent
    builds the URL and attaches the ARM token, so the service principal never leaves the
    agent. The token is only attached for URLs inside the factory.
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
        self._factory_ids = _casefold_ids(
            connect_args["subscription_id"],
            connect_args["resource_group_name"],
            connect_args["factory_name"],
        )
        # Resource group names may contain "(" and ")"; ARM may echo them raw or encoded.
        self._factory_paths = tuple(
            dict.fromkeys(
                f"/subscriptions/{quote(connect_args['subscription_id'], safe='')}"
                f"/resourceGroups/{quote(connect_args['resource_group_name'], safe=safe)}"
                "/providers/Microsoft.DataFactory"
                f"/factories/{quote(connect_args['factory_name'], safe='')}"
                for safe in ("()", "")
            )
        )
        self._factory_url = f"https://{ARM_HOST}{self._factory_paths[0]}"
        # Created lazily: MSAL fetches the authority's metadata on construction.
        self._msal_app: Optional[msal.ConfidentialClientApplication] = None

    def factory_matches(
        self, subscription_id: str, resource_group_name: str, factory_name: str
    ) -> Dict[str, bool]:
        """``{"matches": bool}``: whether these ids name the configured factory, ignoring case
        as ARM does. No value read from the customer's secret leaves the agent.
        """
        ids = _casefold_ids(subscription_id, resource_group_name, factory_name)
        return {"matches": ids == self._factory_ids}

    def do_request(self, url: str, *args: Any, **kwargs: Any) -> Any:  # type: ignore[override]
        return super().do_request(self._resolve_url(url), *args, **kwargs)

    def _in_factory(self, url: str) -> bool:
        return any(
            raw_url_trusted_host(url, (ARM_HOST,), f"{path}/") is not None
            for path in self._factory_paths
        ) and not has_dot_segment(urlsplit(url).path)

    def _resolve_url(self, url: str) -> str:
        parsed = urlparse(url)
        if not parsed.scheme and not parsed.netloc:
            path = f"/{url.lstrip('/')}"
            validate_relative_rest_path(path)
            return f"{self._factory_url}{path}"
        if not self._in_factory(url):
            # Never echo the URL: nextLinks and foreign URLs can carry tokens.
            raise ValueError(
                "Azure Data Factory requests must target the configured factory"
            )
        return url

    def _attach_auth_header(self, headers: Dict, url: Optional[str] = None) -> None:
        if url and self._in_factory(url):
            headers["Authorization"] = f"Bearer {self._acquire_token()}"

    def _acquire_token(self) -> str:
        app = self._msal_app
        if app is None:
            app = self._msal_app = msal.ConfidentialClientApplication(
                client_id=self._client_id,
                client_credential=self._client_secret,
                authority=f"{_AUTHORITY_URL_PREFIX}{self._tenant_id}",
            )
        # MSAL's in-memory cache reuses the token for this client instance's lifetime.
        response = app.acquire_token_for_client(scopes=[ARM_SCOPE])
        raise_for_msal_response(response)
        assert response is not None
        return response["access_token"]
