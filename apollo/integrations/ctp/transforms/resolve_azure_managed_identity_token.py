import re
from typing import Optional

from apollo.agent.clouds import check_cloud_allowed, missing_cloud_module_error
from apollo.integrations.ctp.errors import CtpPipelineError
from apollo.integrations.ctp.models import PipelineState, TransformStep
from apollo.integrations.ctp.template import TemplateEngine
from apollo.integrations.ctp.transforms.base import Transform
from apollo.integrations.ctp.transforms.registry import TransformRegistry

AUTH_TYPE_AZURE_MANAGED_IDENTITY = "azure_managed_identity"

# The Entra ID scope of Azure Database for PostgreSQL (and MySQL) flexible servers.
AZURE_OSSRDBMS_SCOPE = "https://ossrdbms-aad.database.windows.net/.default"

# A managed identity's client ID: a hyphenated GUID.
GUID_PATTERN = (
    r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}"
)

# A single DNS host name of an Azure Database for PostgreSQL server (public, China or
# US Government cloud) with at least one label before the suffix.
_LABEL = r"[a-z0-9](?:[a-z0-9-]*[a-z0-9])?"
AZURE_POSTGRES_HOST_PATTERN = (
    rf"{_LABEL}(?:\.{_LABEL})*"
    r"\.postgres\.database\.(?:azure\.com|chinacloudapi\.cn|usgovcloudapi\.net)"
)

_HINT = (
    " Check that the agent runs in Azure with a managed identity assigned and, for a"
    " user-assigned identity, that 'client_id' is that identity's client ID."
)


class ResolveAzureManagedIdentityTokenTransform(Transform):
    """
    Gets a Microsoft Entra ID access token for Azure Database for PostgreSQL with the
    agent host's Azure managed identity and stores it in ``state.derived`` under the key
    named by ``step.output["password"]``: the server takes the token as the password.

    The identity is the host's system-assigned one, or the user-assigned one whose
    client ID is ``client_id``. A new token is fetched on every run: tokens last about
    an hour, so none is cached across connections.

    The token is a credential of the agent host's own identity, valid on every server
    that identity can log in to, and ``sslmode=require`` does not check the server
    certificate. So the token is only sent to an Azure Database for PostgreSQL host name.

    Input keys:
      - ``host``: the server host name (required); it must be a single host ending in
                  ``.postgres.database.azure.com``, ``.postgres.database.chinacloudapi.cn``
                  or ``.postgres.database.usgovcloudapi.net``
      - ``client_id``: client ID (a GUID) of a user-assigned managed identity (optional;
                       absent or empty uses the system-assigned identity)

    Output keys:
      - ``password``: key in ``state.derived`` where the access token is stored

    Error messages carry only the exception type, never its message or the token: a
    chained cause would print the identity endpoint's response in logged tracebacks.
    """

    required_input_keys = ("host",)
    optional_input_keys = ("client_id",)
    required_output_keys = ("password",)
    optional_output_keys = ()

    def _execute(self, step: TransformStep, state: PipelineState) -> None:
        _check_host(step, state)
        client_id = _render_client_id(step, state)
        # The host's managed identity exists only on Azure: a custom image built for another
        # cloud has no Azure SDK and refuses it (apollo.agent.clouds). Imported here, not at
        # the top: the transform registry imports every transform, on every image.
        check_cloud_allowed("azure", _FEATURE)
        try:
            from azure.identity import ManagedIdentityCredential
        except ModuleNotFoundError as exc:
            # Installed without the Azure SDK (no cloud-azure): the cloud's refusal.
            raise missing_cloud_module_error("azure", _FEATURE, exc) from exc

        try:
            with ManagedIdentityCredential(client_id=client_id) as credential:
                token = credential.get_token(AZURE_OSSRDBMS_SCOPE).token
        except Exception as exc:
            raise CtpPipelineError(
                stage="transform_execute",
                step_name=step.type,
                message=f"getting a managed identity token failed: "
                f"{type(exc).__name__}.{_HINT}",
            ) from None
        if not token:
            raise CtpPipelineError(
                stage="transform_execute",
                step_name=step.type,
                message=f"the managed identity token is empty.{_HINT}",
            )
        state.derived[step.output["password"]] = token


_FEATURE = "Azure managed identity authentication"


def _check_host(step: TransformStep, state: PipelineState) -> None:
    """
    Raises unless ``host`` is a single Azure Database for PostgreSQL server name, so the
    token is never sent elsewhere. The message never includes the host value.
    """
    host = (TemplateEngine.render_str(step.input["host"], state) or "").strip().lower()
    if host.endswith("."):
        host = host[:-1]
    if not re.fullmatch(AZURE_POSTGRES_HOST_PATTERN, host):
        raise CtpPipelineError(
            stage="transform_input",
            step_name=step.type,
            message="'host' must be an Azure Database for PostgreSQL server name (a "
            "single host ending in .postgres.database.azure.com, "
            ".postgres.database.chinacloudapi.cn or .postgres.database.usgovcloudapi.net); "
            "the managed identity token is only sent to Azure",
        )


def _render_client_id(step: TransformStep, state: PipelineState) -> Optional[str]:
    """
    The optional client ID, or None for the system-assigned identity. ``render_str``,
    not ``render``: the native renderer could turn a value into a non-string.
    """
    if "client_id" not in step.input:
        return None
    client_id = (
        TemplateEngine.render_str(step.input["client_id"], state) or ""
    ).strip()
    if not client_id:
        return None
    if not re.fullmatch(GUID_PATTERN, client_id):
        raise CtpPipelineError(
            stage="transform_input",
            step_name=step.type,
            message="'client_id' must be a GUID (the managed identity's client ID)",
        )
    return client_id


TransformRegistry.register(
    "resolve_azure_managed_identity_token", ResolveAzureManagedIdentityTokenTransform
)
