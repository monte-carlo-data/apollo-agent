from typing import Any, Optional

import boto3

from apollo.integrations.aws.aws_utils import (
    assume_role,
    create_botocore_session,
    get_boto_config,
)
from apollo.integrations.ctp.errors import CtpPipelineError
from apollo.integrations.ctp.models import PipelineState, TransformStep
from apollo.integrations.ctp.template import TemplateEngine
from apollo.integrations.ctp.transforms.base import Transform
from apollo.integrations.ctp.transforms.registry import TransformRegistry

AUTH_TYPE_IAM = "iam"
AUTH_TYPE_IAM_ASSUME_ROLE = "iam_assume_role"
IAM_AUTH_TYPES = (AUTH_TYPE_IAM, AUTH_TYPE_IAM_ASSUME_ROLE)

# Fail fast when the AWS endpoint is unreachable (e.g. a private network with no VPC
# endpoint for the service) instead of waiting for botocore's 60s default x retries.
_AWS_CONNECT_TIMEOUT_SECONDS = 10

_ACCESS_DENIED_HINT = (
    " Check the IAM permissions of the identity the agent uses"
    " (its own role, or the assumed role) for this action."
)


class ResolveRedshiftCredentialsTransform(Transform):
    """
    Resolves temporary Redshift credentials with IAM and stores the short-lived database
    user and password in ``state.derived`` under the keys named by ``step.output``.

    - Provisioned cluster (``cluster_identifier``) with ``db_user``:
      ``redshift:GetClusterCredentials`` for that existing database user.
    - Provisioned cluster without ``db_user`` (only with an IAM ``auth_type``):
      ``redshift:GetClusterCredentialsWithIAM``; the database user is derived by AWS from
      the calling IAM identity (``IAMR:<role-name>``) and created on first login.
    - Redshift Serverless (``workgroup_name``): ``redshift-serverless:GetCredentials``;
      the database user is derived by AWS from the calling IAM identity, ``db_user`` is
      ignored.

    The AWS identity is the agent's own (boto3 default credential chain), or
    ``assumable_role`` assumed first with the agent's own identity. ``auth_type`` selects
    explicitly: ``iam`` always uses the agent's own identity and rejects an
    ``assumable_role`` (connecting with a wider identity than the configured role would
    go unnoticed; ``external_id`` is ignored), ``iam_assume_role`` requires
    ``assumable_role``. Without ``auth_type`` (custom CTP configs), ``assumable_role`` is
    assumed when present.

    String inputs are rendered with ``TemplateEngine.render_str``: the native renderer
    would turn an all-digit value (an account-ID external ID, a numeric user name) into
    an int, which boto3 rejects.

    Input keys:
      - ``db_name``:            Database name to connect to (required)
      - ``aws_region``:         AWS region of the cluster / workgroup (required). STS and
                                Redshift are called on their regional endpoints.
      - ``cluster_identifier``: Provisioned cluster identifier (exactly one of this and
                                ``workgroup_name``)
      - ``workgroup_name``:     Redshift Serverless workgroup name
      - ``db_user``:            Database user to get credentials for (provisioned; optional
                                with an IAM ``auth_type``, required without one)
      - ``auth_type``:          ``iam`` or ``iam_assume_role`` (optional)
      - ``assumable_role``:     ARN of an IAM role to assume before calling Redshift (optional)
      - ``external_id``:        External ID for role assumption (optional)
      - ``duration_seconds``:   Credential lifetime in seconds, 900–3600 (optional; AWS
                                default 900)

    Output keys:
      - ``user``:     key in ``state.derived`` where the resolved database user is stored
      - ``password``: key in ``state.derived`` where the resolved password is stored

    Error messages carry only the AWS error code, never the response message: AWS echoes
    the role ARN, the database user and the cluster in it.
    """

    required_input_keys = ("db_name", "aws_region")
    optional_input_keys = (
        "cluster_identifier",
        "workgroup_name",
        "db_user",
        "auth_type",
        "assumable_role",
        "external_id",
        "duration_seconds",
    )
    required_output_keys = ("user", "password")
    optional_output_keys = ()

    def _execute(self, step: TransformStep, state: PipelineState) -> None:
        # The auth mode is checked first, so a wrong value is reported as such and not
        # as whichever IAM field a password-shaped payload happens to lack.
        auth_type = _render_str(step, state, "auth_type")
        assumable_role = _render_str(step, state, "assumable_role")
        external_id = _render_str(step, state, "external_id")
        if auth_type is not None and auth_type not in IAM_AUTH_TYPES:
            raise CtpPipelineError(
                stage="transform_execute",
                step_name=step.type,
                message=f"unsupported 'auth_type', expected one of {list(IAM_AUTH_TYPES)}",
            )
        if auth_type == AUTH_TYPE_IAM:
            if assumable_role:
                # 'iam' connects as the agent's own identity, usually wider than the
                # configured role: refuse rather than silently stop using the role.
                raise CtpPipelineError(
                    stage="transform_execute",
                    step_name=step.type,
                    message=f"'assumable_role' is only used with auth_type "
                    f"'{AUTH_TYPE_IAM_ASSUME_ROLE}'; remove it or change auth_type",
                )
            external_id = None
        elif auth_type == AUTH_TYPE_IAM_ASSUME_ROLE and not assumable_role:
            raise CtpPipelineError(
                stage="transform_execute",
                step_name=step.type,
                message=f"'assumable_role' is required with auth_type "
                f"'{AUTH_TYPE_IAM_ASSUME_ROLE}'",
            )

        db_name = _require_str(step, state, "db_name")
        aws_region = _require_str(step, state, "aws_region")
        cluster_identifier = _render_str(step, state, "cluster_identifier")
        workgroup_name = _render_str(step, state, "workgroup_name")
        db_user = _render_str(step, state, "db_user")
        duration_seconds = _parse_duration_seconds(
            TemplateEngine.render(
                step.input.get("duration_seconds", "{{ none }}"), state
            ),
            step.type,
        )

        if bool(cluster_identifier) == bool(workgroup_name):
            raise CtpPipelineError(
                stage="transform_execute",
                step_name=step.type,
                message="exactly one of 'cluster_identifier' (provisioned cluster) or "
                "'workgroup_name' (Redshift Serverless) is required",
            )
        if cluster_identifier and not db_user and auth_type is None:
            # Custom CTP configs (no auth_type) keep requiring an explicit user.
            raise CtpPipelineError(
                stage="transform_execute",
                step_name=step.type,
                message="'db_user' is required with 'cluster_identifier'",
            )

        session = _create_session(
            aws_region=aws_region,
            assumable_role=assumable_role,
            external_id=external_id,
            # The default CTP (auth_type set) uses the regional STS endpoint, reachable
            # over PrivateLink. Custom CTP configs (no auth_type) keep the global
            # endpoint they have always used: their network may only allow that one.
            regional_sts=auth_type is not None,
            step_name=step.type,
        )
        if workgroup_name:
            user, password = _get_serverless_credentials(
                session=session,
                workgroup_name=workgroup_name,
                db_name=db_name,
                duration_seconds=duration_seconds,
                step_name=step.type,
            )
        elif cluster_identifier and db_user:
            user, password = _get_cluster_credentials(
                session=session,
                cluster_identifier=cluster_identifier,
                db_user=db_user,
                db_name=db_name,
                duration_seconds=duration_seconds,
                step_name=step.type,
            )
        elif cluster_identifier:
            # The database user is the IAM identity's (IAMR:<role-name>).
            user, password = _get_cluster_credentials_with_iam(
                session=session,
                cluster_identifier=cluster_identifier,
                db_name=db_name,
                duration_seconds=duration_seconds,
                step_name=step.type,
            )
        else:  # unreachable: exactly one target is checked above
            raise CtpPipelineError(
                stage="transform_execute",
                step_name=step.type,
                message="no Redshift target",
            )

        state.derived[step.output["user"]] = user
        state.derived[step.output["password"]] = password


def _render_str(step: TransformStep, state: PipelineState, key: str) -> Optional[str]:
    """
    Render an optional string input; a missing key or an empty string is None.
    ``render_str``, not ``render``: these values reach boto3, which rejects an int, and
    the native renderer turns an all-digit string (an account-ID external ID, a numeric
    user or cluster name) into one.
    """
    if key not in step.input:
        return None
    return TemplateEngine.render_str(step.input[key], state) or None


def _require_str(step: TransformStep, state: PipelineState, key: str) -> str:
    """A required string input; the error names the key only, never the value."""
    value = _render_str(step, state, key)
    if value is None:
        raise CtpPipelineError(
            stage="transform_execute",
            step_name=step.type,
            message=f"'{key}' is required",
        )
    return value


def _parse_duration_seconds(value: Optional[Any], step_name: str) -> Optional[int]:
    if value is None:
        return None
    try:
        duration_seconds = int(value)
    except (ValueError, TypeError) as exc:
        raise CtpPipelineError(
            stage="transform_input",
            step_name=step_name,
            message=f"'duration_seconds' must be an integer, got: {value!r}",
        ) from exc
    if not (900 <= duration_seconds <= 3600):
        raise CtpPipelineError(
            stage="transform_input",
            step_name=step_name,
            message=f"'duration_seconds' must be between 900 and 3600, got {duration_seconds}",
        )
    return duration_seconds


def _error_code(exc: Exception) -> str:
    response = getattr(exc, "response", None)
    if isinstance(response, dict):
        code = response.get("Error", {}).get("Code")
        if code:
            return str(code)
    return type(exc).__name__


def _aws_error(action: str, exc: Exception, step_name: str) -> CtpPipelineError:
    """
    Callers raise this ``from None``: AWS error messages echo the role ARN, database
    user and cluster, and a chained cause would print them in logged tracebacks.
    """
    code = _error_code(exc)
    hint = _ACCESS_DENIED_HINT if "AccessDenied" in code else ""
    return CtpPipelineError(
        stage="transform_execute",
        step_name=step_name,
        message=f"{action} failed: {code}.{hint}",
    )


def _create_session(
    aws_region: str,
    assumable_role: Optional[str],
    external_id: Optional[str],
    regional_sts: bool,
    step_name: str,
) -> boto3.Session:
    """
    The agent's own session for ``aws_region``, or a session for ``assumable_role``,
    assumed through the regional STS endpoint of ``aws_region`` when ``regional_sts``
    (the global endpoint is unreachable over PrivateLink), else the global one.
    """
    if not assumable_role:
        return boto3.Session(
            botocore_session=create_botocore_session(), region_name=aws_region
        )
    try:
        assumed = assume_role(
            assumable_role,
            external_id=external_id,
            config=get_boto_config(connect_timeout=_AWS_CONNECT_TIMEOUT_SECONDS),
            region_name=aws_region if regional_sts else None,
        )
    except Exception as exc:
        raise _aws_error("sts:AssumeRole", exc, step_name) from None
    return boto3.Session(
        aws_access_key_id=assumed.access_key_id,
        aws_secret_access_key=assumed.secret_key,
        aws_session_token=assumed.session_token,
        region_name=aws_region,
    )


def _get_cluster_credentials(
    session: boto3.Session,
    cluster_identifier: str,
    db_user: str,
    db_name: str,
    duration_seconds: Optional[int],
    step_name: str,
) -> tuple[str, str]:
    params: dict[str, Any] = {
        "DbUser": db_user,
        "DbName": db_name,
        "ClusterIdentifier": cluster_identifier,
    }
    if duration_seconds is not None:
        params["DurationSeconds"] = duration_seconds
    try:
        client = session.client(
            "redshift",
            config=get_boto_config(connect_timeout=_AWS_CONNECT_TIMEOUT_SECONDS),
        )
        response = client.get_cluster_credentials(**params)
    except Exception as exc:
        raise _aws_error("redshift:GetClusterCredentials", exc, step_name) from None
    return response["DbUser"], response["DbPassword"]


def _get_cluster_credentials_with_iam(
    session: boto3.Session,
    cluster_identifier: str,
    db_name: str,
    duration_seconds: Optional[int],
    step_name: str,
) -> tuple[str, str]:
    params: dict[str, Any] = {
        "ClusterIdentifier": cluster_identifier,
        "DbName": db_name,
    }
    if duration_seconds is not None:
        params["DurationSeconds"] = duration_seconds
    try:
        client = session.client(
            "redshift",
            config=get_boto_config(connect_timeout=_AWS_CONNECT_TIMEOUT_SECONDS),
        )
        response = client.get_cluster_credentials_with_iam(**params)
    except Exception as exc:
        raise _aws_error(
            "redshift:GetClusterCredentialsWithIAM", exc, step_name
        ) from None
    return response["DbUser"], response["DbPassword"]


def _get_serverless_credentials(
    session: boto3.Session,
    workgroup_name: str,
    db_name: str,
    duration_seconds: Optional[int],
    step_name: str,
) -> tuple[str, str]:
    params: dict[str, Any] = {"workgroupName": workgroup_name, "dbName": db_name}
    if duration_seconds is not None:
        params["durationSeconds"] = duration_seconds
    try:
        client = session.client(
            "redshift-serverless",
            config=get_boto_config(connect_timeout=_AWS_CONNECT_TIMEOUT_SECONDS),
        )
        response = client.get_credentials(**params)
    except Exception as exc:
        raise _aws_error("redshift-serverless:GetCredentials", exc, step_name) from None
    return response["dbUser"], response["dbPassword"]


TransformRegistry.register(
    "resolve_redshift_credentials", ResolveRedshiftCredentialsTransform
)
