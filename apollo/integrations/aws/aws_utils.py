import time
from dataclasses import dataclass
from functools import lru_cache
from typing import Any, Dict, Optional

import boto3
import botocore.session
from botocore.config import Config
from dataclasses_json import DataClassJsonMixin

from apollo.agent.utils import AgentUtils

# Which STS endpoint the agent calls when neither the caller nor the customer chooses one.
# "legacy" (botocore's default before 1.40) is the global sts.amazonaws.com for the older
# regions; customers' egress rules may allow only that host. botocore's own default is now
# "regional".
_DEFAULT_STS_REGIONAL_ENDPOINTS = "legacy"


@dataclass
class AwsSession(DataClassJsonMixin):
    access_key_id: str
    secret_key: str
    session_token: str


def create_botocore_session(**defaults: str) -> botocore.session.Session:
    """
    A botocore session with the agent's STS endpoint default. Build every session that uses
    the agent's own credentials on it: boto3 may call STS itself to get them (for example
    from a web identity token on EKS).
    :param defaults: more botocore settings to change the default of, by their name in the
    shared AWS config. Only the default changes: the customer's environment variable (such as
    `AWS_STS_REGIONAL_ENDPOINTS`) or shared config still wins. A setting the installed
    botocore doesn't have is skipped: mcd-agent installed as a library can run with an older
    botocore, which has no such behaviour to change.
    """
    defaults = {
        "sts_regional_endpoints": _DEFAULT_STS_REGIONAL_ENDPOINTS,
        **defaults,
    }
    session_vars = {}
    for name, default in defaults.items():
        if name not in botocore.session.Session.SESSION_VARIABLES:
            continue
        config_name, env_var, _, conversion = (
            botocore.session.Session.SESSION_VARIABLES[name]
        )
        session_vars[name] = (config_name, env_var, default, conversion)
    return botocore.session.Session(session_vars=session_vars)


@lru_cache(maxsize=1)
def default_aws_session() -> boto3.Session:
    """
    The agent's counterpart of boto3's default session, which `boto3.client` uses: shared, so
    the agent's own credentials are resolved once, with the agent's STS endpoint default.
    """
    return boto3.Session(botocore_session=create_botocore_session())


def assume_role(
    role_arn: str,
    external_id: Optional[str] = None,
    session_name: Optional[str] = None,
    config: Optional[Config] = None,
    region_name: Optional[str] = None,
) -> AwsSession:
    """
    Assumes `role_arn` with the agent's own credentials and returns the temporary
    credentials. STS errors (e.g. AccessDenied) propagate to the caller.
    :param session_name: RoleSessionName to use, a unique random name by default.
    :param config: botocore config for the STS client (e.g. timeouts), the boto3
    defaults if not set.
    :param region_name: call the regional STS endpoint of this region instead of the
    default one (see `get_sts_client`).
    """
    params: Dict[str, Any] = {
        "RoleArn": role_arn,
        "RoleSessionName": session_name
        or f"mcd_{AgentUtils.generate_random_str(rand_len=5)}_{time.time()}",
    }
    if external_id:
        params["ExternalId"] = external_id

    credentials = get_sts_client(region_name, config=config).assume_role(**params)[
        "Credentials"
    ]
    return AwsSession(
        credentials["AccessKeyId"],
        credentials["SecretAccessKey"],
        credentials["SessionToken"],
    )


def get_sts_client(region_name: Optional[str] = None, config: Optional[Config] = None):
    """
    Returns an STS client. With `region_name`, the client calls the regional endpoint
    (`sts.<region>.amazonaws.com`, or the partition's equivalent), which a VPC interface
    endpoint with private DNS resolves privately.
    Without `region_name` the client keeps the agent's default, "legacy": the global
    `sts.amazonaws.com` for most regions even when the environment sets a region, which is
    unreachable from a network with no internet egress (PrivateLink). The customer can choose
    the regional endpoint with `AWS_STS_REGIONAL_ENDPOINTS=regional`.
    """
    if not region_name:
        return default_aws_session().client("sts", config=config)
    botocore_session = botocore.session.get_session()
    botocore_session.set_config_variable("sts_regional_endpoints", "regional")
    return boto3.Session(
        botocore_session=botocore_session, region_name=region_name
    ).client("sts", config=config)


def get_boto_config(connect_timeout: int, max_attempts: int = 3) -> Config:
    """
    Returns a boto3 client configuration with the specified connection timeout and up to
    `max_attempts` retries after the first attempt, in standard mode (botocore counts the
    first attempt in `total_max_attempts` and `AWS_MAX_ATTEMPTS`, not in `max_attempts`).
    A client created without a config uses a connect_timeout of 60 seconds and 3 attempts in
    total, so it takes around 3 minutes to fail if connectivity is not allowed (for example
    Lambda function configured with no external network access and no VPC endpoints).
    """
    return Config(
        connect_timeout=connect_timeout,
        retries=dict(
            mode="standard",
            max_attempts=max_attempts,
        ),
    )
