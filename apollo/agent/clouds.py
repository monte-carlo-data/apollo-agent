"""
The cloud a custom image was built for, and the cloud-specific features it serves.

A custom image (built with only some integrations, see `apollo.agent.custom_build`) ships only
the SDKs of the cloud it runs on: the Dockerfile target decides it (lambda and aws_proxied: aws,
cloudrun: gcp, azure: azure) and the proxied target takes the `MCD_CLOUD` build argument (a
cloud, or `none`). The build writes it to a marker file next to the custom build marker,
`apollo/agent/custom_build_cloud`: one line, a cloud name from the manifest's `[clouds]` or
`none`. A full image has no such file and serves every cloud.

The manifest's `[clouds.<name>]` tables list what belongs to each cloud: the self-hosted
credential backends and the storage types. On a custom image, one that belongs to another cloud
is refused with `CloudNotAvailableError`, the same "This agent image was built without ..."
refusal (error type `IntegrationNotAvailableError`) as a left-out integration. Backends that
belong to no cloud (env_var and file credentials, S3_COMPATIBLE storage) are always served.

As for the custom build marker, the file and not an environment variable decides: deployment
templates set environment variables at run time and cannot change which SDKs the image has. A
marker that cannot be read or names an unknown cloud still marks a custom image: it is served
as `none` (only the backends of no cloud), and health reports the problem.
"""

import logging
from dataclasses import dataclass
from pathlib import Path

from apollo.agent import custom_build
from apollo.agent.integrations import (
    IntegrationManifest,
    IntegrationNotAvailableError,
    get_manifest,
)

logger = logging.getLogger(__name__)

CLOUD_MARKER_PATH = Path(__file__).parent / "custom_build_cloud"
NO_CLOUD = "none"

# How messages name each cloud.
_CLOUD_LABELS = {"aws": "AWS", "gcp": "GCP", "azure": "Azure", NO_CLOUD: "no cloud"}


def cloud_label(cloud: str) -> str:
    return _CLOUD_LABELS.get(cloud, cloud)


def cloud_extra(cloud: str) -> str:
    """The name the requirements file and pip extra of a cloud's SDKs carry."""
    return f"cloud-{cloud}"


def _has_sdk_extra(cloud: str) -> bool:
    """Whether `cloud` has SDKs of its own (a cloud-<name> extra); aws runs on core (boto3)."""
    try:
        found = get_manifest().clouds.get(cloud)
    except Exception:  # noqa: only the message's wording depends on it
        return True
    return bool(found and found.imports)


def _remedy(cloud: str, image_cloud: str | None) -> str:
    if image_cloud is None and _has_sdk_extra(cloud):
        # No cloud marker: not a custom image but a package install without the cloud's SDKs.
        return f"To use it, install mcd-agent[{cloud_extra(cloud)}] or use a full agent image."
    return (
        "To use it, use a full agent image, or a proxied custom image built with "
        f"MCD_CLOUD={cloud}."
    )


class CloudNotAvailableError(IntegrationNotAvailableError):
    """
    Raised on a custom image for a credential backend, storage type or other feature that
    belongs to a cloud the image was not built for. Reported with the error type of
    `IntegrationNotAvailableError`, which it is a kind of.
    """

    def __init__(
        self,
        cloud: str,
        feature: str,
        image_cloud: str | None,
        missing_module: str | None = None,
    ):
        built_for = ""
        if image_cloud == cloud:
            # The image's own cloud: its SDK is missing, a broken image rather than a refusal.
            built_for = (
                f"The image is built for {cloud_label(cloud)} but is missing the "
                f"{cloud_label(cloud)} SDK ({missing_module or 'not installed'}): rebuild it. "
            )
        elif image_cloud is not None:
            built_for = (
                "A custom agent image serves only the cloud it was built for, here "
                f"{cloud_label(image_cloud)}. "
            )
        super().__init__(
            connection_type=feature,
            integration=cloud_extra(cloud),
            missing_module=missing_module,
            message=(
                f"This agent image was built without {cloud_label(cloud)} support"
                f"{f' ({cloud_extra(cloud)})' if _has_sdk_extra(cloud) else ''}, so it "
                f"cannot use {feature}. {built_for}{_remedy(cloud, image_cloud)}"
            ),
        )
        self.cloud = cloud
        self.image_cloud = image_cloud
        self.feature = feature

    @property
    def error_attrs(self) -> dict[str, str]:
        # Not the feature: its description names credentials, which the redactor hides.
        attrs = {"integration": self.integration, "cloud": self.cloud}
        if self.image_cloud:
            attrs["image_cloud"] = self.image_cloud
        if self.missing_module:
            attrs["missing_module"] = self.missing_module
        return attrs


@dataclass(frozen=True)
class ImageCloud:
    """What the cloud marker says. `name` is a manifest cloud or `none`; `problems` describe a
    marker that could not be read or names an unknown cloud (then `name` is `none`)."""

    name: str
    problems: tuple[str, ...] = ()


def parse_image_cloud(content: str, manifest: IntegrationManifest) -> ImageCloud:
    value = content.strip().lower()
    if value == NO_CLOUD or value in manifest.clouds:
        return ImageCloud(name=value)
    return ImageCloud(
        name=NO_CLOUD,
        problems=(
            f"Custom build cloud marker names an unknown cloud: {content.strip()!r}",
        ),
    )


def get_image_cloud() -> ImageCloud | None:
    """
    The cloud this custom image was built for, or None for an image without the marker (a full
    image), which serves every cloud. Read on every call: a refusal check is rare (a self-hosted
    credential or a storage client), and a test can change the file.
    """
    if not custom_build.CUSTOM_BUILD_MARKER_PATH.exists():
        # Only a custom image has a cloud: the build writes both markers. A cloud marker alone
        # (a local file that reached a full image's build context) is ignored.
        return None
    try:
        content = CLOUD_MARKER_PATH.read_text(encoding="utf-8")
    except FileNotFoundError:
        return None
    except Exception as exc:  # noqa: unreadable but present, still a custom image
        logger.exception("Failed to read the custom build cloud marker")
        return ImageCloud(
            name=NO_CLOUD,
            problems=(f"Failed to read the custom build cloud marker: {exc}",),
        )
    try:
        manifest = get_manifest()
    except Exception as exc:  # noqa: a broken manifest must not open every cloud
        logger.exception("Failed to read the integration manifest")
        return ImageCloud(
            name=NO_CLOUD,
            problems=(f"Failed to read the integration manifest: {exc}",),
        )
    return parse_image_cloud(content, manifest)


def _owner(kind: str, value: str, manifest: IntegrationManifest) -> str | None:
    for cloud in manifest.clouds.values():
        if value in getattr(cloud, kind):
            return cloud.name
    return None


def missing_cloud_module_error(
    cloud: str, feature: str, error: ModuleNotFoundError
) -> CloudNotAvailableError:
    """The refusal to raise instead of `error`, raised while importing `cloud`'s SDK for
    `feature` after `check_cloud_allowed` let it through: the SDK is not installed."""
    image_cloud = get_image_cloud()
    return CloudNotAvailableError(
        cloud,
        feature,
        image_cloud.name if image_cloud else None,
        missing_module=error.name,
    )


def check_cloud_allowed(cloud: str, feature: str) -> None:
    """Raises `CloudNotAvailableError` when this is a custom image built for another cloud than
    `cloud`, the one `feature` (described for the message) belongs to."""
    image_cloud = get_image_cloud()
    if image_cloud is None or image_cloud.name == cloud:
        return
    raise CloudNotAvailableError(cloud, feature, image_cloud.name)


# What the manifest's `[clouds.<name>]` lists, by key, and how messages describe one.
CREDENTIALS = "credentials"
STORAGE = "storage"
_FEATURES = {
    CREDENTIALS: "self-hosted credentials of type {}",
    STORAGE: "storage type {}",
}


def _check_owned(kind: str, value: str) -> None:
    image_cloud = get_image_cloud()
    if image_cloud is None:
        return  # a full image: no need to read the manifest
    owner = _owner(kind, value, get_manifest())
    if owner is not None and owner != image_cloud.name:
        raise CloudNotAvailableError(
            owner, _FEATURES[kind].format(value), image_cloud.name
        )


def check_credentials_backend_allowed(credentials_type: str) -> None:
    """Refuses a self-hosted credentials type of another cloud on a custom image."""
    _check_owned(CREDENTIALS, credentials_type)


def check_storage_type_allowed(storage_type: str) -> None:
    """Refuses a storage type of another cloud on a custom image."""
    _check_owned(STORAGE, storage_type)


def missing_cloud_sdk_error(
    kind: str, value: str, error: ModuleNotFoundError
) -> CloudNotAvailableError | None:
    """
    The error to raise instead of `error`, raised while loading the SDK of a credential backend
    or storage type (`kind` is CREDENTIALS or STORAGE), when it means that cloud's SDK is not
    installed: an image built without it but without the cloud marker. None when the missing
    module is part of the agent itself or `value` belongs to no cloud.
    """
    if not error.name or error.name.split(".")[0] == "apollo":
        return None
    try:
        owner = _owner(kind, value, get_manifest())
    except Exception:  # noqa: the original error is more useful than a manifest error
        logger.exception("Failed to read the integration manifest")
        return None
    if owner is None:
        return None
    image_cloud = get_image_cloud()
    return CloudNotAvailableError(
        owner,
        _FEATURES[kind].format(value),
        image_cloud.name if image_cloud else None,
        missing_module=error.name,
    )


def cloud_warnings() -> list[str]:
    """Problems with the cloud marker worth reporting in health."""
    image_cloud = get_image_cloud()
    return list(image_cloud.problems) if image_cloud else []
