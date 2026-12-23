from typing import Required, TypedDict

from apollo.integrations.ctp.models import CtpConfig, MapperConfig
from apollo.integrations.ctp.registry import CtpRegistry


class AzureDataFactoryClientArgs(TypedDict):
    # Service principal for the ARM token, plus the factory the DC's relative paths resolve to.
    tenant_id: Required[str]
    client_id: Required[str]
    client_secret: Required[str]
    subscription_id: Required[str]
    resource_group_name: Required[str]
    factory_name: Required[str]


_FIELDS = (
    "tenant_id",
    "client_id",
    "client_secret",
    "subscription_id",
    "resource_group_name",
    "factory_name",
)

# Self-hosted secrets hold all six fields flat (no `connect_args` wrapper).
AZURE_DATA_FACTORY_CREDENTIALS_SCHEMA = {
    field: {"type": "string", "required": True, "empty": False} for field in _FIELDS
}

# No token step: AzureDataFactoryProxyClient acquires the ARM token per request.
AZURE_DATA_FACTORY_DEFAULT_CTP = CtpConfig(
    name="azure-data-factory-default",
    raw_credentials_schema=AZURE_DATA_FACTORY_CREDENTIALS_SCHEMA,
    steps=[],
    mapper=MapperConfig(
        name="azure_data_factory_client_args",
        schema=AzureDataFactoryClientArgs,
        field_map={
            field: f"{{{{ raw.{field} | default(none) }}}}" for field in _FIELDS
        },
    ),
)


CtpRegistry.register("azure-data-factory", AZURE_DATA_FACTORY_DEFAULT_CTP)
