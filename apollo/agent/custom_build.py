"""
Custom (slim) agent images: images built with only some integrations.

A custom image has a marker file baked in at build time, next to the `version` file:
`apollo/agent/custom_build`. It holds one line, the integrations the image was built with, in the
same syntax as `MCD_INTEGRATIONS` (comma-separated integration names from
`apollo/integrations/integrations.toml`). A full image has no marker file. Without
`MCD_INTEGRATIONS`, the marker's list is also the selection the agent serves
(`apollo.agent.integrations.get_selection`).

The marker, not an environment variable, decides that an image is custom: deployment templates
set environment variables at run time (and remote upgrades can rewrite them), so they cannot undo
what the image was built as. A custom image refuses remote upgrades, since an upgrade would
replace it with a full image.

Any marker file makes the image custom, including one that cannot be read or parsed: a broken
marker still means the image was built as custom, and upgrading it by mistake replaces an audited
image, while refusing by mistake is visible and fixed by rebuilding. The problems are reported in
health warnings.
"""

import logging
from dataclasses import dataclass
from pathlib import Path

from apollo.agent.integrations import ALL_INTEGRATIONS, get_manifest, parse_selection
from apollo.common.agent.models import AgentConfigurationError

logger = logging.getLogger(__name__)

CUSTOM_BUILD_MARKER_PATH = Path(__file__).parent / "custom_build"

# Health response, `platform_info` keys; present only for a custom image.
PLATFORM_INFO_KEY_CUSTOM_BUILD = "custom_build"
PLATFORM_INFO_KEY_CUSTOM_BUILD_INTEGRATIONS = "custom_build_integrations"
# The cloud a custom image was built for (apollo.agent.clouds), `none` for no cloud.
PLATFORM_INFO_KEY_CUSTOM_BUILD_CLOUD = "custom_build_cloud"

REMOTE_UPGRADE_NOT_SUPPORTED_ERROR_TYPE = "RemoteUpgradeNotSupportedError"


class RemoteUpgradeNotSupportedError(AgentConfigurationError):
    """Raised for an update request (image, parameters or restart) on a custom image."""

    def __init__(self) -> None:
        super().__init__(
            "Remote upgrades are not supported for custom agent images (built with only some "
            "integrations): an upgrade would replace this image with a full one. To upgrade, "
            "build a new custom image from the new agent version and redeploy it."
        )


@dataclass(frozen=True)
class CustomBuild:
    """
    What the marker file says. `integrations` are the known integration names it lists, sorted;
    `problems` describe a marker that could not be read or lists names the agent does not know.
    """

    integrations: tuple[str, ...]
    problems: tuple[str, ...] = ()


def parse_custom_build(content: str) -> CustomBuild:
    value = content.strip()
    if not value:
        return CustomBuild(integrations=(), problems=("Custom build marker is empty",))
    try:
        selection = parse_selection(value, get_manifest())
    # A broken manifest must not turn the image into a full one.
    except Exception as exc:  # noqa
        logger.exception("Failed to read the integration manifest")
        return CustomBuild(
            integrations=(),
            problems=(f"Failed to read the integration manifest: {exc}",),
        )
    if selection.names is None:
        # parse_selection treats `all` as no selection; a full image has no marker at all
        return CustomBuild(
            integrations=(),
            problems=(f"Custom build marker lists '{ALL_INTEGRATIONS}': {value}",),
        )
    problems: tuple[str, ...] = ()
    if selection.unknown_names:
        problems = (
            "Custom build marker lists unknown integrations: "
            + ", ".join(selection.unknown_names),
        )
    return CustomBuild(integrations=tuple(sorted(selection.names)), problems=problems)


def get_custom_build() -> CustomBuild | None:
    """
    The custom build this image was built as, or None for a full image (no marker file). Read on
    every call: it is only needed for health and update requests.
    """
    try:
        content = CUSTOM_BUILD_MARKER_PATH.read_text(encoding="utf-8")
    except FileNotFoundError:
        return None
    except Exception as exc:  # noqa: unreadable but present, still a custom image
        logger.exception("Failed to read the custom build marker")
        return CustomBuild(
            integrations=(),
            problems=(f"Failed to read the custom build marker: {exc}",),
        )
    return parse_custom_build(content)
