import time
from dataclasses import dataclass
from typing import Any, Dict, Optional

import boto3
import botocore.session
from botocore.config import Config
from dataclasses_json import DataClassJsonMixin

from apollo.agent.utils import AgentUtils


@dataclass
class AwsSession(DataClassJsonMixin):
    access_key_id: str
    secret_key: str
    session_token: str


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
    global one (see `get_sts_client`).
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
    endpoint with private DNS resolves privately. botocore's default ("legacy") resolves
    STS to the global `sts.amazonaws.com` for most regions even when a region is set, and
    that endpoint is unreachable from a network with no internet egress (PrivateLink).
    Without `region_name` the boto3 default client is returned, unchanged.
    """
    if not region_name:
        return boto3.client("sts", config=config)
    botocore_session = botocore.session.get_session()
    botocore_session.set_config_variable("sts_regional_endpoints", "regional")
    return boto3.Session(
        botocore_session=botocore_session, region_name=region_name
    ).client("sts", config=config)


def get_boto_config(connect_timeout: int, max_attempts: int = 3) -> Config:
    """
    Returns a boto3 client configuration with the specified connection timeout and a single
    retry in standard mode.
    By default, connect_timeout is 60 seconds and legacy retry mode uses 4 attempts, so it takes
    around 5 minutes to fail if connectivity is not allowed (for example Lambda function configured
    with no external network access and no VPC endpoints).
    """
    return Config(
        connect_timeout=connect_timeout,
        retries=dict(
            mode="standard",
            max_attempts=max_attempts,
        ),
    )
