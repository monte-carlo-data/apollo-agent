"""
Log sources the AWS log endpoints can read.

Callers pick a source by name and never pass a log group. Each source maps to a fixed
log group in the agent's own account and region, taken from the agent's log group
(``MCD_LOG_GROUP_ID``), so a caller cannot reach any other group.
"""

from apollo.common.agent.models import AgentConfigurationError, AgentError

AWS_LOG_SOURCE_AGENT = "agent"
AWS_LOG_SOURCE_SFDC_RUN_EVENTS = "sfdc-run-events"

# source -> fixed log group name; None means the agent's own group (MCD_LOG_GROUP_ID).
AWS_LOG_SOURCES: dict[str, str | None] = {
    AWS_LOG_SOURCE_AGENT: None,
    AWS_LOG_SOURCE_SFDC_RUN_EVENTS: "/montecarlo/sfdc-run-events",
}


class UnknownLogSourceError(ValueError):
    pass


class LogSourceNotDeployedError(AgentError):
    pass


def validate_log_source(source: object) -> str:
    """
    Returns the source to read, ``agent`` when ``source`` is None. Raises
    ``UnknownLogSourceError`` for any value not in ``AWS_LOG_SOURCES``.
    """
    if source is None:
        return AWS_LOG_SOURCE_AGENT
    if not isinstance(source, str) or source not in AWS_LOG_SOURCES:
        raise UnknownLogSourceError(
            f"Invalid source: {source!r}, supported values: {', '.join(AWS_LOG_SOURCES)}"
        )
    return source


def resolve_log_group(source: str, agent_log_group_id: str) -> str:
    """
    Returns the log group identifier for ``source``.

    ``agent_log_group_id`` is the agent's own group: an ARN (Lambda agents) or a group name
    (AWS generic agents). For an ARN, the source's group gets the same partition, region and
    account. For a name, the source's group name is returned and CloudWatch resolves it in the
    agent's own account and region.
    """
    group_name = AWS_LOG_SOURCES.get(validate_log_source(source))
    if group_name is None:
        return agent_log_group_id
    if not agent_log_group_id.startswith("arn:"):
        return group_name

    parts = agent_log_group_id.split(":", 6)
    # arn:<partition>:logs:<region>:<account>:log-group:<name>
    if (
        len(parts) != 7
        or parts[2] != "logs"
        or parts[5] != "log-group"
        or not all(parts[1:5])
    ):
        raise AgentConfigurationError(
            f"Unable to read {source} logs: invalid log group ARN in MCD_LOG_GROUP_ID"
        )
    partition, region, account = parts[1], parts[3], parts[4]
    return f"arn:{partition}:logs:{region}:{account}:log-group:{group_name}"
