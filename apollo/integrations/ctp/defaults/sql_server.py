from typing import NotRequired, Required, TypedDict

from apollo.integrations.ctp.models import CtpConfig, MapperConfig, TransformStep


class SqlServerOdbcArgs(TypedDict):
    # Connection identity — ODBC key names are uppercase by convention
    DRIVER: Required[str]
    SERVER: Required[str]  # "tcp:{host},{port}"
    # UID/PWD are NotRequired because the kerberos (Windows auth) path omits both by
    # design -- Active Directory vouches for the client and no credential goes on the
    # wire. The mapper enforces __required_keys__ at runtime, so leaving these Required
    # would make the kerberos path fail validation. Presence on the sql path is still
    # enforced upstream by SQL_SERVER_CREDENTIALS_SCHEMA.
    UID: NotRequired[str]
    PWD: NotRequired[str]
    Trusted_Connection: NotRequired[str]  # "yes" — kerberos / Windows authentication
    # Optional connection fields
    DATABASE: NotRequired[str]  # required for Azure variants
    Authentication: NotRequired[str]  # "ActiveDirectoryServicePrincipal"
    MARS_Connection: NotRequired[str]  # "Yes" — multiple active result sets
    Encrypt: NotRequired[str]  # "yes" / "no" / "strict"
    TrustServerCertificate: NotRequired[str]  # "yes" / "no"
    # Not ODBC params. The base field map emits them and SqlServerProxyClient pops both
    # off connect_args, so the schema has to declare them or the mapper rejects its own
    # output.
    login_timeout: NotRequired[int]
    query_timeout_in_seconds: NotRequired[int]
    # Kerberos artefact locations, popped the same way. A dict, not a string: it is
    # consumed as process environment, never serialized into the connection string.
    kerberos: NotRequired[dict]


# Driver 18 accepts mandatory/optional for Encrypt and the usual boolean spellings for
# both flags; Driver 17's documentation only promises yes/no. Normalizing to yes/no means
# a JSON boolean or a copied Encrypt=True reaches either driver in a form it documents.
_ODBC_TRUE = "['true', 'yes', '1', 'mandatory']"
_ODBC_FALSE = "['false', 'no', '0', 'optional']"


def _odbc_flag(field: str, odbc_name: str) -> str:
    """Template for an ODBC flag the customer may spell either way.

    Anything outside the lists above is passed through verbatim, so Encrypt="strict"
    (Driver 18 only) reaches the driver and is rejected by it rather than here.
    """
    return (
        f"{{% set value = raw.{field} | default(raw.{odbc_name} | default(none)) %}}"
        "{% set text = value | string | lower %}"
        "{{ none if value is none"
        f" else ('yes' if text in {_ODBC_TRUE}"
        f" else ('no' if text in {_ODBC_FALSE} else value))" + " }}"
    )


_SQL_SERVER_BASE_FIELD_MAP = {
    "DRIVER": "{ODBC Driver 17 for SQL Server}",
    # SERVER combines host and port in ODBC native format: tcp:{host},{port}
    # `default(1433, true)` because the DC sends port=None when unset.
    "SERVER": "tcp:{{ raw.host }},{{ raw.port | default(1433, true) }}",
    # Inner default: Jinja evaluates the argument eagerly, so without it a credential
    # carrying neither field raises "'username' is undefined" instead of yielding nothing.
    "UID": "{{ raw.user | default(raw.username | default(none)) }}",
    "PWD": "{{ raw.password }}",
    # Timeout fields — not ODBC params; proxy clients pop these before building the connection string
    "login_timeout": "{{ raw.login_timeout | default(none) }}",
    # The collector sends `query_timeout`; accept both so an override is not silently
    # dropped back to the 840s default that happens to match on each side.
    "query_timeout_in_seconds": (
        "{{ raw.query_timeout_in_seconds | default(raw.query_timeout | default(none)) }}"
    ),
    # TLS. Emitted only when the customer sets them, so a connection that omits both
    # keeps the driver's own defaults (Driver 17: Encrypt=no) exactly as before. Needed
    # on the Windows-auth path in particular: it requires connect_args as a dict, and a
    # dict only ever carries what this field map emits — a hand-written ODBC string,
    # where these could be set directly, skips the kerberos step entirely.
    "Encrypt": _odbc_flag("encrypt", "Encrypt"),
    "TrustServerCertificate": _odbc_flag(
        "trust_server_certificate", "TrustServerCertificate"
    ),
}

# Windows Authentication (Kerberos) — PRO-3016.
#
# Guarded by `when`, so it runs only for auth_type=kerberos and every existing
# username/password connection is untouched. Because a step's field_map is applied only
# when the step executes, and the mapper drops None values, this is also how UID and PWD
# get *removed* on the kerberos path — the entire connection-string change is
# Trusted_Connection=yes with no credential on the wire.
_KERBEROS_STEP = TransformStep(
    type="prepare_kerberos",
    when="raw.auth_type is defined and raw.auth_type | lower == 'kerberos'",
    input={
        "realm": "{{ raw.realm | default(none) }}",
        "kdc": "{{ raw.kdc | default(none) }}",
        "principal": "{{ raw.principal | default(none) }}",
        "keytab_base64": "{{ raw.keytab_base64 | default(none) }}",
        "password": "{{ raw.password | default(none) }}",
    },
    output={"kerberos": "kerberos_env"},
    field_map={
        "Trusted_Connection": "yes",
        # Nested-dict passthrough, following Oracle's ssl_options: SqlServerProxyClient
        # pops this and sets the KRB5_* variables around pyodbc.connect. They are
        # process-global and shared with Hive/Impala GSSAPI, so they cannot be set here.
        "kerberos": "{{ derived.kerberos_env }}",
        # None removes the base field map's entry: AD vouches for the client, so no
        # credential is sent. Leaving PWD would additionally offer the AD service
        # account's password to SQL Server as a SQL login — the very thing customers
        # requiring Windows auth have banned.
        "UID": None,
        "PWD": None,
    },
)

SQL_SERVER_DEFAULT_CTP = CtpConfig(
    name="sql-server-default",
    steps=[_KERBEROS_STEP],
    mapper=MapperConfig(
        name="sql_server_odbc_args",
        schema=SqlServerOdbcArgs,
        field_map={
            **_SQL_SERVER_BASE_FIELD_MAP,
            "MARS_Connection": "Yes",
            # The collector sends `database` in connect_args on the kerberos path. Omitting
            # it here dropped the value silently and landed the session in master; the
            # legacy sql path never surfaced this because it sent a pre-built ODBC string.
            "DATABASE": "{{ raw.database | default(raw.db_name | default(none)) }}",
        },
    ),
)

AZURE_SQL_DATABASE_DEFAULT_CTP = CtpConfig(
    name="azure-sql-database-default",
    steps=[],
    mapper=MapperConfig(
        name="azure_sql_database_odbc_args",
        schema=SqlServerOdbcArgs,
        field_map={
            **_SQL_SERVER_BASE_FIELD_MAP,
            "MARS_Connection": "Yes",
            "DATABASE": "{{ raw.db_name | default(raw.database) }}",
        },
    ),
)

AZURE_DEDICATED_SQL_POOL_DEFAULT_CTP = CtpConfig(
    name="azure-dedicated-sql-pool-default",
    steps=[],
    mapper=MapperConfig(
        name="azure_dedicated_sql_pool_odbc_args",
        schema=SqlServerOdbcArgs,
        field_map={
            **_SQL_SERVER_BASE_FIELD_MAP,
            "MARS_Connection": "Yes",
            "DATABASE": "{{ raw.db_name | default(raw.database) }}",
        },
    ),
)


MS_FABRIC_DEFAULT_CTP = CtpConfig(
    name="microsoft-fabric-default",
    steps=[],
    mapper=MapperConfig(
        name="ms_fabric_odbc_args",
        schema=SqlServerOdbcArgs,
        field_map={
            **_SQL_SERVER_BASE_FIELD_MAP,
            # Both the DC and self-hosted credentials send `server`; `host` is accepted as an alias.
            "SERVER": (
                "tcp:{{ raw.server | default(raw.host, true) }},"
                "{{ raw.port | default(1433, true) }}"
            ),
            "DATABASE": "{{ raw.database | default(raw.db_name) }}",
            "Authentication": "ActiveDirectoryServicePrincipal",
            "UID": "{{ raw.client_id }}@{{ raw.tenant_id }}",
            "PWD": "{{ raw.client_secret }}",
            "Encrypt": "yes",
            "TrustServerCertificate": "no",
        },
    ),
)

# Schemas for the customer-facing self-hosted credentials JSON. The docs
# document `connect_args` as a STRING (a pre-built ODBC connection string);
# the CTP also accepts a structured dict. The validator accepts both — when
# a string, only "non-empty" is enforced (no parsing); when a dict, full
# field-level validation runs. See the follow-up tracked in the plan for
# docs eventually preferring the dict example.
# Auth modes are mutually exclusive via oneof_schema, following the databricks and
# informatica_v2 precedent. Without this the kerberos form would be rejected outright,
# because the sql form requires user and password -- and the self-hosted credential JSON
# is exactly how a Windows-auth connection is configured.
# Both spellings are accepted: the rest of this credential is snake_case, but these two
# are copied from ODBC connection strings often enough to be worth taking as written.
# Declared (rather than left to allow_unknown) so the type is checked and the field is
# visible to anyone reading the schema for what a credential may carry. Integers are
# admitted because the mapper normalizes 1/0 like any other spelling; a value none of
# the spellings cover reaches the driver whatever its type, and the driver rejects it.
_ODBC_FLAG_TYPES = ["boolean", "string", "integer"]

_ODBC_TLS_FIELDS = {
    "encrypt": {"type": _ODBC_FLAG_TYPES},
    "Encrypt": {"type": _ODBC_FLAG_TYPES},
    "trust_server_certificate": {"type": _ODBC_FLAG_TYPES},
    "TrustServerCertificate": {"type": _ODBC_FLAG_TYPES},
}

_SQL_SERVER_HOST_FIELDS = {
    **_ODBC_TLS_FIELDS,
    "host": {"type": "string", "required": True, "empty": False},
    # Both types: the collector types port as a string (PluginConnectionSchema.port is
    # Optional[str]) while a customer hand-writing self-hosted JSON writes an integer.
    # Two producers, one schema. The mapper interpolates it into SERVER either way.
    # Matches the collector's own Redshift schema, which already accepts both.
    "port": {"type": ["string", "integer"]},
    "database": {"type": "string"},
}

_SQL_SERVER_KERBEROS_FIELDS = {
    **_SQL_SERVER_HOST_FIELDS,
    # host must be the SQL Server FQDN here: the ODBC driver derives the SPN as
    # MSSQLSvc/<host>:<port> and does not support ServerSPN, so an IP or a CNAME that
    # does not match the registered SPN cannot be compensated for in code.
    "auth_type": {"type": "string", "required": True, "allowed": ["kerberos"]},
    "realm": {"type": "string", "required": True, "empty": False},
    "kdc": {"type": "string", "required": True, "empty": False},
    "principal": {"type": "string", "required": True, "empty": False},
}

_SQL_SERVER_CONNECT_ARGS_DICT_SCHEMA = {
    "type": "dict",
    "oneof_schema": [
        # SQL Authentication — unchanged; every existing customer rides this.
        {
            **_SQL_SERVER_HOST_FIELDS,
            "auth_type": {"type": "string", "allowed": ["sql"]},
            "user": {"type": "string", "required": True, "empty": False},
            "password": {"type": "string", "required": True, "empty": False},
        },
        # Windows Authentication, keytab form (recommended).
        {
            **_SQL_SERVER_KERBEROS_FIELDS,
            "keytab_base64": {"type": "string", "required": True, "empty": False},
        },
        # Windows Authentication, password form — for customers who cannot readily
        # produce a keytab. oneof_schema also gives the keytab/password mutual exclusion
        # for free: allow_unknown propagates, so supplying both satisfies two variants and
        # oneof requires exactly one.
        {
            **_SQL_SERVER_KERBEROS_FIELDS,
            "password": {"type": "string", "required": True, "empty": False},
        },
    ],
    "allow_unknown": True,
}

_AZURE_SQL_CONNECT_ARGS_DICT_SCHEMA = {
    "type": "dict",
    "schema": {
        **_ODBC_TLS_FIELDS,
        "host": {"type": "string", "required": True, "empty": False},
        "port": {"type": "integer"},
        "user": {"type": "string", "required": True, "empty": False},
        "password": {"type": "string", "required": True, "empty": False},
        "database": {"type": "string", "required": True, "empty": False},
    },
    "allow_unknown": True,
}


def _string_or_dict(dict_schema: dict) -> dict:
    """Customer can supply connect_args as a pre-built ODBC string OR a dict."""
    return {
        "required": True,
        "anyof": [
            {"type": "string", "empty": False},
            dict_schema,
        ],
    }


SQL_SERVER_CREDENTIALS_SCHEMA = {
    "connect_args": _string_or_dict(_SQL_SERVER_CONNECT_ARGS_DICT_SCHEMA),
    "login_timeout": {"type": "integer"},
    "query_timeout_in_seconds": {"type": "integer"},
    "query_timeout": {"type": "integer"},  # docs example uses this spelling
}

AZURE_SQL_DATABASE_CREDENTIALS_SCHEMA = {
    "connect_args": _string_or_dict(_AZURE_SQL_CONNECT_ARGS_DICT_SCHEMA),
    "login_timeout": {"type": "integer"},
    "query_timeout": {"type": "integer"},
}

AZURE_DEDICATED_SQL_POOL_CREDENTIALS_SCHEMA = {
    "connect_args": _string_or_dict(_AZURE_SQL_CONNECT_ARGS_DICT_SCHEMA),
    "login_timeout": {"type": "integer"},
    "query_timeout": {"type": "integer"},
}

_MS_FABRIC_COMMON_FIELDS = {
    "port": {"type": ["string", "integer"]},
    "database": {"type": "string", "required": True, "empty": False},
    "tenant_id": {"type": "string", "required": True, "empty": False},
    "client_id": {"type": "string", "required": True, "empty": False},
    "client_secret": {"type": "string", "required": True, "empty": False},
}

# Fabric is dict-only — there is no legacy ODBC-string path here. The customer
# supplies the structured fields and the proxy client builds the ODBC string.
# `server` is the documented key; `host` stays valid for customers who used it
# as a workaround.
MS_FABRIC_CREDENTIALS_SCHEMA = {
    "connect_args": {
        "type": "dict",
        "required": True,
        "anyof_schema": [
            {
                **_MS_FABRIC_COMMON_FIELDS,
                "server": {"type": "string", "required": True, "empty": False},
            },
            {
                **_MS_FABRIC_COMMON_FIELDS,
                "host": {"type": "string", "required": True, "empty": False},
                # Stricter than the mapper, which falls back to `host` on an empty
                # `server`: a blank documented key in self-hosted JSON is a mistake.
                "server": {"type": "string", "empty": False},
            },
        ],
    },
}


# Attach schemas to the existing CtpConfig instances.
SQL_SERVER_DEFAULT_CTP.raw_credentials_schema = SQL_SERVER_CREDENTIALS_SCHEMA
AZURE_SQL_DATABASE_DEFAULT_CTP.raw_credentials_schema = (
    AZURE_SQL_DATABASE_CREDENTIALS_SCHEMA
)
AZURE_DEDICATED_SQL_POOL_DEFAULT_CTP.raw_credentials_schema = (
    AZURE_DEDICATED_SQL_POOL_CREDENTIALS_SCHEMA
)
MS_FABRIC_DEFAULT_CTP.raw_credentials_schema = MS_FABRIC_CREDENTIALS_SCHEMA


from apollo.integrations.ctp.registry import CtpRegistry  # noqa: E402

CtpRegistry.register("sql-server", SQL_SERVER_DEFAULT_CTP)
CtpRegistry.register("azure-sql-database", AZURE_SQL_DATABASE_DEFAULT_CTP)
CtpRegistry.register("azure-dedicated-sql-pool", AZURE_DEDICATED_SQL_POOL_DEFAULT_CTP)
CtpRegistry.register("microsoft-fabric", MS_FABRIC_DEFAULT_CTP)
