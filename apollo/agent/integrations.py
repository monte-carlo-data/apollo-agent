"""
Which integrations this agent serves.

The catalog of integrations is `apollo/integrations/integrations.toml` (the manifest). The
selection is the `MCD_INTEGRATIONS` environment variable: a comma-separated list of integration
names from the manifest, or `all` for every integration. When the variable is unset or empty, the
selection is the one in the custom build marker (`apollo.agent.custom_build`), which a custom
image carries and reports: a builder that writes the marker but does not set the variable still
gets an image that refuses what it was built without. With neither, every integration is served,
which is how the agent behaved before the selection existed. When both are set and differ, the
variable wins and health reports the difference.

With a selection, a request for a connection type of an integration that was not selected is
refused before any client code runs, with `IntegrationNotAvailableError`. The same error is
raised when a client cannot be created because its driver is not installed.
"""

import logging
import os
import tomllib
from dataclasses import dataclass, field
from functools import cache
from pathlib import Path

from apollo.common.agent.models import AgentError

logger = logging.getLogger(__name__)

MCD_INTEGRATIONS_ENV_VAR = "MCD_INTEGRATIONS"
ALL_INTEGRATIONS = "all"
MANIFEST_PATH = Path(__file__).parent.parent / "integrations" / "integrations.toml"

INTEGRATION_NOT_AVAILABLE_ERROR_TYPE = "IntegrationNotAvailableError"


class IntegrationNotAvailableError(AgentError):
    """
    Raised for a connection type whose integration this agent cannot serve: the integration was
    left out of the agent's selection, or its driver is not installed.
    """

    def __init__(
        self,
        connection_type: str,
        integration: str,
        missing_module: str | None = None,
        message: str | None = None,
    ):
        super().__init__(
            message
            or (
                f"This agent image was built without {integration}, "
                f"so it cannot serve connection type {connection_type}. "
                f"Build the agent image with {integration} included to use it."
            )
        )
        self.connection_type = connection_type
        self.integration = integration
        # Set when a module could not be imported, to tell a missing driver from a broken install.
        self.missing_module = missing_module

    @property
    def error_attrs(self) -> dict[str, str]:
        attrs = {
            "connection_type": self.connection_type,
            "integration": self.integration,
        }
        if self.missing_module:
            attrs["missing_module"] = self.missing_module
        return attrs


@dataclass(frozen=True)
class Integration:
    name: str
    connection_types: tuple[str, ...]
    imports: tuple[str, ...]


@dataclass(frozen=True)
class Cloud:
    """A cloud an agent runs on (manifest `[clouds.<name>]`): the credential backends
    (`self_hosted_credentials_type` values) and storage types (`MCD_STORAGE` values) its SDKs
    serve, and the modules of those SDKs. See `apollo.agent.clouds`."""

    name: str
    credentials: tuple[str, ...]
    storage: tuple[str, ...]
    imports: tuple[str, ...]


@dataclass(frozen=True)
class IntegrationManifest:
    core_connection_types: frozenset[str]
    integrations: dict[str, Integration]
    clouds: dict[str, Cloud] = field(default_factory=dict)

    def integration_for(self, connection_type: str) -> Integration | None:
        for integration in self.integrations.values():
            if connection_type in integration.connection_types:
                return integration
        return None


def parse_manifest(content: str) -> IntegrationManifest:
    data = tomllib.loads(content)
    integrations = {
        name: Integration(
            name=name,
            connection_types=tuple(table["connection_types"]),
            imports=tuple(table.get("imports", [])),
        )
        for name, table in data.get("integrations", {}).items()
    }
    clouds = {
        name: Cloud(
            name=name,
            credentials=tuple(table.get("credentials", [])),
            storage=tuple(table.get("storage", [])),
            imports=tuple(table.get("imports", [])),
        )
        for name, table in data.get("clouds", {}).items()
    }
    return IntegrationManifest(
        core_connection_types=frozenset(data["core"]["connection_types"]),
        integrations=integrations,
        clouds=clouds,
    )


@cache
def get_manifest() -> IntegrationManifest:
    return parse_manifest(MANIFEST_PATH.read_text(encoding="utf-8"))


@dataclass(frozen=True)
class IntegrationSelection:
    """
    The integrations named in `MCD_INTEGRATIONS` or the custom build marker. `names` is None when
    every integration is served (no selection). `unknown_names` are listed names the manifest
    does not have; they select nothing.
    """

    names: frozenset[str] | None
    unknown_names: tuple[str, ...] = ()

    @property
    def serves_all(self) -> bool:
        return self.names is None

    def is_connection_type_allowed(
        self, connection_type: str, manifest: IntegrationManifest
    ) -> bool:
        """
        Connection types the manifest does not know (custom connectors, unsupported types) are
        not decided here: they are allowed through, and the factory handles them as before.
        """
        if self.names is None or connection_type in manifest.core_connection_types:
            return True
        integration = manifest.integration_for(connection_type)
        return integration is None or integration.name in self.names


def parse_selection(
    value: str | None, manifest: IntegrationManifest
) -> IntegrationSelection:
    names = [name.strip().lower() for name in (value or "").split(",")]
    names = [name for name in names if name]
    if not names or ALL_INTEGRATIONS in names:
        return IntegrationSelection(names=None)
    known = frozenset(name for name in names if name in manifest.integrations)
    unknown = tuple(name for name in names if name not in manifest.integrations)
    return IntegrationSelection(names=known, unknown_names=unknown)


def get_selection() -> IntegrationSelection:
    """
    The selection this agent serves: `MCD_INTEGRATIONS`, or without it the custom build marker's.
    Read on every call, so a test can change it; the marker is read only when the variable is
    not set.
    """
    value = os.getenv(MCD_INTEGRATIONS_ENV_VAR)
    if (value or "").strip():
        return parse_selection(value, get_manifest())
    return _marker_selection()


def _marker_selection() -> IntegrationSelection:
    """
    The custom build marker's selection; every integration for a full image (no marker), without
    reading the manifest. A marker that cannot be read or lists no known integration selects
    none, like a variable naming no known integration: a broken marker still marks a custom image,
    so it serves core only rather than every integration. Health reports the marker's problems.
    """
    # Imported here: apollo.agent.custom_build imports this module.
    from apollo.agent.custom_build import get_custom_build

    custom_build = get_custom_build()
    if custom_build is None:
        return IntegrationSelection(names=None)
    return IntegrationSelection(names=frozenset(custom_build.integrations))


def check_connection_type_allowed(connection_type: str) -> None:
    """Raises `IntegrationNotAvailableError` if the selection leaves out this connection type."""
    selection = get_selection()
    if selection.serves_all:
        return
    manifest = get_manifest()
    if selection.is_connection_type_allowed(connection_type, manifest):
        return
    # is_connection_type_allowed allows every type the manifest does not know, so it has one
    integration = manifest.integration_for(connection_type)
    raise IntegrationNotAvailableError(
        connection_type, integration.name if integration else connection_type
    )


def filter_allowed_connection_types(connection_types: list[str]) -> list[str]:
    """The given connection types without the ones the selection leaves out, in the same order."""
    selection = get_selection()
    if selection.serves_all:
        return connection_types
    manifest = get_manifest()
    return [
        connection_type
        for connection_type in connection_types
        if selection.is_connection_type_allowed(connection_type, manifest)
    ]


def missing_driver_error(
    connection_type: str, error: ModuleNotFoundError
) -> IntegrationNotAvailableError | None:
    """
    The error to raise instead of `error`, a `ModuleNotFoundError` raised while creating a client
    for `connection_type`, when it means the integration's driver is not installed. None when the
    missing module is part of the agent itself or the connection type is not in the manifest.
    """
    if not error.name or error.name.split(".")[0] == "apollo":
        return None
    try:
        integration = get_manifest().integration_for(connection_type)
    except Exception:  # noqa: the original error is more useful than a manifest error
        logger.exception("Failed to read the integration manifest")
        return None
    if integration is None:
        return None
    return IntegrationNotAvailableError(
        connection_type, integration.name, missing_module=error.name
    )


def selection_warnings() -> list[str]:
    """Problems with the selection worth reporting in health, such as unknown names."""
    try:
        selection = get_selection()
    except Exception as exc:  # noqa: health must answer even with a broken manifest
        return [f"Failed to read {MCD_INTEGRATIONS_ENV_VAR}: {exc}"]
    warnings = []
    if selection.unknown_names:
        warnings.append(
            f"{MCD_INTEGRATIONS_ENV_VAR} lists unknown integrations, ignored: "
            + ", ".join(selection.unknown_names)
        )
    warnings.extend(_marker_disagreement(selection))
    return warnings


def _marker_disagreement(selection: IntegrationSelection) -> list[str]:
    """A warning when `MCD_INTEGRATIONS` is set and `selection`, read from it, differs from the
    custom build marker's list. The marker's own problems are reported with the custom build.
    """
    if not (os.getenv(MCD_INTEGRATIONS_ENV_VAR) or "").strip():
        return []  # the marker is the selection
    # Imported here: apollo.agent.custom_build imports this module.
    from apollo.agent.custom_build import get_custom_build

    custom_build = get_custom_build()
    if custom_build is None or not custom_build.integrations:
        return []  # no marker, or one health already reports as unusable
    if selection.names == frozenset(custom_build.integrations):
        return []
    served = (
        ALL_INTEGRATIONS
        if selection.names is None
        else ",".join(sorted(selection.names))
    )
    return [
        f"{MCD_INTEGRATIONS_ENV_VAR} ({served}) differs from the custom build marker "
        f"({','.join(custom_build.integrations)}): serving {MCD_INTEGRATIONS_ENV_VAR}"
    ]


def log_selection_warnings() -> None:
    """Log the selection's problems once, at start-up, so a typo or a selection that differs
    from the custom build marker is visible in the agent's logs."""
    for warning in selection_warnings():
        logger.warning(warning)
