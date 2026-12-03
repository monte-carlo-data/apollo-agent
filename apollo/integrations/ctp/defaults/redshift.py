from typing import Any, Callable, NotRequired, Required, TypedDict

from apollo.credentials.schema.common import SSL_OPTIONS_FIELD
from apollo.integrations.ctp.models import CtpConfig, MapperConfig, TransformStep
from apollo.integrations.ctp.transforms.resolve_redshift_credentials import (
    IAM_AUTH_TYPES,
)


class RedshiftClientArgs(TypedDict):
    # Required connection identifiers
    host: Required[str]
    port: Required[int]
    dbname: Required[str]
    user: Required[str]
    # The static password for password auth. For IAM auth the request carries no
    # password: the resolve_redshift_credentials step (in the default pipeline when
    # auth_type is iam / iam_assume_role, or in a custom CTP config) mints a temporary
    # user and password, which replace user/password here. See SUP-532, YET-3860.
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


# Connection fields shared by both Redshift auth modes. Spread into each
# ``oneof_schema`` variant below so each variant is a complete,
# independently-valid schema (a requirement for ``oneof_schema``).
#
# db-name: the mapper reads ``db_name`` first, falling back to ``dbname`` /
# ``database`` (see mapper field_map below). All three are accepted as optional
# aliases so a secret authored with any spelling passes; a genuinely missing
# database name surfaces at connect time rather than as a schema error (avoids
# rejecting existing ``dbname``-keyed secrets while accepting the documented
# ``db_name``). ``port`` is documented as a string ("5439") but the connector
# accepts both string and integer; CTP defaults to 5439.
_REDSHIFT_COMMON_CONNECT_ARGS = {
    "host": {"type": "string", "required": True, "empty": False},
    "db_name": {"type": "string"},
    "dbname": {"type": "string"},
    "database": {"type": "string"},
    "user": {"type": "string"},  # CTP defaults to "awsuser"
    "port": {"type": ["string", "integer"]},
    "connect_timeout": {"type": "integer"},
    "query_timeout_in_seconds": {"type": "integer"},
    "ssl_mode": {"type": "string"},
}


def _check_duration_seconds(field: str, value: Any, error: Callable) -> None:
    """900-3600, as an integer or its string form. Cerberus' min/max skip strings."""
    if isinstance(value, bool):
        error(field, "must be an integer between 900 and 3600")
        return
    try:
        seconds = int(value)
    except (TypeError, ValueError):
        error(field, "must be an integer between 900 and 3600")
        return
    if not 900 <= seconds <= 3600:
        error(field, "must be between 900 and 3600")


_DURATION_SECONDS_FIELD = {
    "type": ["string", "integer"],
    "check_with": _check_duration_seconds,
}

# The IAM targets, by the credentials call the agent makes.
_REDSHIFT_IAM_TARGETS = {
    # Provisioned cluster with an existing database user: GetClusterCredentials.
    "provisioned_db_user": {
        "cluster_identifier": {"type": "string", "required": True, "empty": False},
        "db_user": {"type": "string", "required": True, "empty": False},
    },
    # Provisioned cluster, IAM identity as the database user (IAMR:<role-name>):
    # GetClusterCredentialsWithIAM. db_user absent or empty, so this never overlaps
    # the variant above.
    "provisioned_iam_identity": {
        "cluster_identifier": {"type": "string", "required": True, "empty": False},
        "db_user": {"type": "string", "nullable": True, "maxlength": 0},
    },
    # Redshift Serverless: redshift-serverless:GetCredentials (db_user is ignored).
    "serverless": {
        "workgroup_name": {"type": "string", "required": True, "empty": False},
        "db_user": {"type": "string", "nullable": True},
    },
}

# The IAM fields by auth_type. "iam" connects as the agent's own role, so a role in
# the request is an error (it would silently stop being used); "iam_assume_role"
# needs one. external_id is ignored with "iam".
_REDSHIFT_IAM_MODES = {
    "iam": {
        "assumable_role": {"type": "string", "nullable": True, "maxlength": 0},
        "external_id": {"type": "string", "nullable": True},
    },
    "iam_assume_role": {
        "assumable_role": {"type": "string", "required": True, "empty": False},
        "external_id": {"type": "string", "nullable": True},
    },
}

_REDSHIFT_IAM_VARIANTS = [
    {
        **_REDSHIFT_COMMON_CONNECT_ARGS,
        "auth_type": {"type": "string", "required": True, "allowed": [auth_type]},
        "aws_region": {"type": "string", "required": True, "empty": False},
        "duration_seconds": _DURATION_SECONDS_FIELD,
        **mode_fields,
        **target_fields,
    }
    for auth_type, mode_fields in _REDSHIFT_IAM_MODES.items()
    for target_fields in _REDSHIFT_IAM_TARGETS.values()
]

# Redshift self-hosted credentials schema, expressed as ``oneof_schema`` variants
# (see snowflake.py for the canonical pattern):
#   - Password auth: username + static password. auth_type absent, null, empty,
#     "password", or any value other than the IAM ones (the default CTP connects
#     with the password then, as before IAM support).
#   - Custom CTP config IAM auth (Connection Auth Rules, no auth_type): the agent
#     mints temporary credentials with GetClusterCredentials for cluster_identifier /
#     db_user / aws_region, optionally assuming assumable_role. See SUP-532.
#   - Default-CTP IAM auth: one variant per auth_type ("iam", "iam_assume_role") and
#     target (provisioned with db_user, provisioned with the IAM identity as the
#     user, Serverless), so the validate endpoint reports what the agent would reject
#     at connect time.
# Cerberus picks the matching variant; zero matches (no auth field) or more
# than one (ambiguous, e.g. both cluster_identifier and workgroup_name) fails with a
# diagnostic listing every candidate.
REDSHIFT_CREDENTIALS_SCHEMA = {
    "connect_args": {
        "type": "dict",
        "required": True,
        "oneof_schema": [
            # Password auth.
            {
                **_REDSHIFT_COMMON_CONNECT_ARGS,
                "auth_type": {
                    "type": "string",
                    "nullable": True,
                    "forbidden": list(IAM_AUTH_TYPES),
                },
                "password": {"type": "string", "required": True, "empty": False},
            },
            # Custom CTP config IAM auth (no auth_type).
            {
                **_REDSHIFT_COMMON_CONNECT_ARGS,
                "auth_type": {"type": "string", "nullable": True, "allowed": [""]},
                "cluster_identifier": {
                    "type": "string",
                    "required": True,
                    "empty": False,
                },
                "db_user": {"type": "string", "required": True, "empty": False},
                "aws_region": {"type": "string", "required": True, "empty": False},
                "assumable_role": {"type": "string"},
                "external_id": {"type": "string"},
                "duration_seconds": _DURATION_SECONDS_FIELD,
            },
            *_REDSHIFT_IAM_VARIANTS,
        ],
    },
    "ssl_options": SSL_OPTIONS_FIELD,
    # Top-level autocommit per docs example.
    "autocommit": {"type": "boolean"},
}

REDSHIFT_DEFAULT_CTP = CtpConfig(
    name="redshift-default",
    raw_credentials_schema=REDSHIFT_CREDENTIALS_SCHEMA,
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
        # IAM auth (YET-3860): mint a temporary user/password with the agent's own
        # identity (iam) or an assumed role (iam_assume_role). Requests without
        # auth_type (older collectors), with a null/empty one, or with "password"
        # skip this step and keep the static password path below unchanged. Any other
        # value runs the step, which rejects it with a clear error, unless the request
        # carries a password: then it connects with it, as before this change.
        TransformStep(
            type="resolve_redshift_credentials",
            when="raw.auth_type is defined and raw.auth_type"
            " and raw.auth_type != 'password'"
            " and (raw.auth_type in " + repr(IAM_AUTH_TYPES) + ""
            " or raw.password is not defined or not raw.password)",
            input={
                "auth_type": "{{ raw.auth_type }}",
                "cluster_identifier": "{{ raw.cluster_identifier | default(none) }}",
                "workgroup_name": "{{ raw.workgroup_name | default(none) }}",
                "db_user": "{{ raw.db_user | default(none) }}",
                "db_name": "{{ raw.db_name | default(raw.dbname) | default(raw.database) | default(none) }}",
                "aws_region": "{{ raw.aws_region | default(none) }}",
                "assumable_role": "{{ raw.assumable_role | default(none) }}",
                "external_id": "{{ raw.external_id | default(none) }}",
                "duration_seconds": "{{ raw.duration_seconds | default(none) }}",
            },
            output={"user": "iam_user", "password": "iam_password"},
            # Step field_maps override the mapper's, so raw.user / raw.password
            # are never read on this path.
            field_map={
                "user": "{{ derived.iam_user }}",
                "password": "{{ derived.iam_password }}",
            },
        ),
    ],
    mapper=MapperConfig(
        name="redshift_client_args",
        schema=RedshiftClientArgs,
        field_map={
            "host": "{{ raw.host }}",
            "port": "{{ raw.port | default(5439) }}",
            "dbname": "{{ raw.db_name | default(raw.dbname) | default(raw.database) }}",
            "user": "{{ raw.user | default('awsuser') }}",
            "password": "{{ raw.password }}",
            "connect_timeout": "{{ raw.connect_timeout | default(none) }}",
            # statement_timeout in ms; derived from query_timeout_in_seconds when provided
            "options": "{{ '-c statement_timeout=' ~ (raw.query_timeout_in_seconds | int * 1000) if raw.query_timeout_in_seconds is defined else none }}",
            "sslmode": "{{ raw.ssl_mode | default(none) }}",
        },
    ),
    # TCP keepalives required for AWS PrivateLink; injected as defaults so custom
    # CTP configs inherit them without having to redeclare them.
    connect_args_defaults={
        "connect_timeout": 30,
        "keepalives": 1,
        "keepalives_idle": 30,
        "keepalives_interval": 10,
        "keepalives_count": 5,
    },
)

from apollo.integrations.ctp.registry import CtpRegistry  # noqa: E402

CtpRegistry.register("redshift", REDSHIFT_DEFAULT_CTP)
