from typing import TypedDict, Required, NotRequired

from apollo.credentials.schema.common import SSL_OPTIONS_FIELD
from apollo.integrations.ctp.models import CtpConfig, MapperConfig, TransformStep
from apollo.integrations.ctp.transforms.resolve_azure_managed_identity_token import (
    AUTH_TYPE_AZURE_MANAGED_IDENTITY,
    GUID_PATTERN,
)


class PostgresClientArgs(TypedDict):
    # Required connection identifiers
    host: Required[str]
    port: Required[int]
    dbname: Required[str]
    user: Required[str]
    # The static password, or the managed identity token (see the Azure step below).
    password: Required[str]
    # SSL
    sslmode: NotRequired[str]
    sslrootcert: NotRequired[str]
    sslcert: NotRequired[str]
    sslkey: NotRequired[str]
    sslcrl: NotRequired[str]
    # Connection behavior
    connect_timeout: NotRequired[int]
    application_name: NotRequired[str]
    options: NotRequired[str]
    # TCP keepalives
    keepalives: NotRequired[int]
    keepalives_idle: NotRequired[int]
    keepalives_interval: NotRequired[int]
    keepalives_count: NotRequired[int]
    # Multi-host / HA
    target_session_attrs: NotRequired[str]


# Field names mirror the docs accordion (dbname/host/port/user, plus password for
# password auth or auth_type/client_id for Azure managed identity). The CTP
# also accepts `database` and `db_name` as fallback spellings for legacy DC
# pre-shape paths, but the validator surfaces only the docs spelling so
# customers get a clear "use this field name" message if they typo it.
_POSTGRES_COMMON_CONNECT_ARGS = {
    "host": {"type": "string", "required": True, "empty": False},
    "port": {"type": "integer", "required": True},
    "dbname": {"type": "string", "required": True, "empty": False},
    "user": {"type": "string", "required": True, "empty": False},
    "ssl_mode": {"type": "string"},
}

# The client ID of a user-assigned managed identity: a GUID, or empty for the
# system-assigned identity (cerberus matches the whole value).
_OPTIONAL_GUID_REGEX = f"({GUID_PATTERN})?"

# Two auth modes, as ``oneof_schema`` variants (see redshift.py): password auth
# (auth_type absent, null or any other value) and azure_managed_identity (no password).
POSTGRES_CREDENTIALS_SCHEMA = {
    "connect_args": {
        "type": "dict",
        "required": True,
        "oneof_schema": [
            {
                **_POSTGRES_COMMON_CONNECT_ARGS,
                "auth_type": {
                    "type": "string",
                    "nullable": True,
                    "forbidden": [AUTH_TYPE_AZURE_MANAGED_IDENTITY],
                },
                "password": {"type": "string", "required": True, "empty": False},
            },
            {
                **_POSTGRES_COMMON_CONNECT_ARGS,
                "auth_type": {
                    "type": "string",
                    "required": True,
                    "allowed": [AUTH_TYPE_AZURE_MANAGED_IDENTITY],
                },
                "client_id": {
                    "type": "string",
                    "nullable": True,
                    "regex": _OPTIONAL_GUID_REGEX,
                },
            },
        ],
    },
    "ssl_options": SSL_OPTIONS_FIELD,
}

POSTGRES_DEFAULT_CTP = CtpConfig(
    name="postgres-default",
    raw_credentials_schema=POSTGRES_CREDENTIALS_SCHEMA,
    steps=[
        TransformStep(
            type="resolve_ssl_options",
            when="raw.ssl_options is mapping",
            input={"ssl_options": "{{ raw.ssl_options }}"},
            output={
                "ssl_options": "ssl_options",
                "ca_path": "ssl_ca_path",
            },
            field_map={
                "sslrootcert": "{{ derived.ssl_ca_path if derived.ssl_ca_path is defined else none }}",
                "sslmode": "{{ raw.ssl_mode | default('require') if derived.ssl_ca_path is defined else raw.ssl_mode | default(none) }}",
            },
        ),
        # Azure managed identity (YET-4055): the token replaces the password. It is only sent
        # to an Azure Database for PostgreSQL host (checked by the step), and sslmode is at
        # least require (verify-ca / verify-full are kept), since Azure requires TLS.
        TransformStep(
            type="resolve_azure_managed_identity_token",
            when="raw.auth_type is defined"
            f" and raw.auth_type == '{AUTH_TYPE_AZURE_MANAGED_IDENTITY}'",
            input={
                "host": "{{ raw.host }}",
                "client_id": "{{ raw.client_id | default(none) }}",
            },
            output={"password": "azure_mi_token"},
            # Step field_maps override the mapper's and earlier steps', so
            # raw.password is never read on this path.
            field_map={
                "password": "{{ derived.azure_mi_token }}",
                "sslmode": "{{ raw.ssl_mode if raw.ssl_mode is defined"
                " and raw.ssl_mode in ('verify-ca', 'verify-full') else 'require' }}",
            },
        ),
    ],
    mapper=MapperConfig(
        name="postgres_client_args",
        schema=PostgresClientArgs,
        field_map={
            "host": "{{ raw.host }}",
            "port": "{{ raw.port }}",
            # DC sends driver-native "dbname"; flat credentials use "database" or "db_name"
            "dbname": "{{ raw.database | default(raw.db_name) | default(raw.dbname) }}",
            "user": "{{ raw.user }}",
            "password": "{{ raw.password }}",
            "sslmode": "{{ raw.ssl_mode | default(none) }}",
        },
    ),
    # TCP keepalives required for AWS PrivateLink; injected as defaults so custom
    # CTP configs inherit them without having to redeclare them.
    connect_args_defaults={
        "keepalives": 1,
        "keepalives_idle": 30,
        "keepalives_interval": 10,
        "keepalives_count": 5,
    },
)

from apollo.integrations.ctp.registry import CtpRegistry  # noqa: E402

CtpRegistry.register("postgres", POSTGRES_DEFAULT_CTP)
