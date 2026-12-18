#!/usr/bin/env python3
"""Turn the image's MCD_INTEGRATIONS build argument into the files the Dockerfile installs.

    python scripts/select_integrations.py <MCD_INTEGRATIONS> --out <dir>

Writes into ``<dir>``:

- ``requirements.txt``: what the image installs. For ``all`` it is requirements.txt byte for
  byte, so a default build installs exactly what it did before selections existed. For a list of
  integrations it is the locked subset core plus those integrations need
  (scripts/select_requirements.py): the same pinned lines, never a new resolve.
- ``marker/custom_build``, only for a list of integrations: the canonical selection (manifest
  names, lowercase, sorted, comma-separated). The Dockerfile copies ``marker/``'s contents into
  ``apollo/agent/``; the agent treats an image with that file as a custom build and refuses
  remote upgrades. For ``all`` ``marker/`` stays empty, so a full image has no marker.
- ``system-packages``: the names of the manifest's ``[system_packages.<name>]`` pieces the image
  installs, one per line, sorted: core's plus those of the selected integrations (every
  integration's for ``all``). The Dockerfile mounts it at build time and runs each system install
  step only when ``grep -qx <name>`` finds its piece. Not shipped.
- ``selection``: the canonical selection, or ``all``. Not shipped; for logs and tests.
- ``clouds/<target>/``, one per cloud a target runs on (``aws``, ``gcp``, ``azure``: the
  manifest's ``[clouds]``) and ``proxied``, the cloud ``--cloud`` (``MCD_CLOUD``) names:
  ``requirements.txt``, the locked packages that cloud's SDKs add to ``requirements.txt``
  (comment lines only for ``all``, whose requirements.txt has every cloud, and for a cloud that
  runs on core), and ``marker/``, which for a list of integrations holds ``custom_build_cloud``
  with the cloud name (``none`` for no cloud); the Dockerfile copies it next to the custom
  build marker, and the agent refuses the other clouds' credential backends and storage types.
  Each target installs and ships its own cloud's directory: lambda and aws_proxied ``aws``,
  cloudrun ``gcp``, azure ``azure``, proxied ``proxied``. For a list of integrations without
  ``--cloud``, ``clouds/proxied/missing`` holds the error the proxied target fails with.

Fails (exit 2, one line on stderr) on an empty selection, an unknown integration name, and
``all`` combined with names, so a typo fails the build instead of building an image without
the integration someone asked for; also on a ``--cloud`` that is not a manifest cloud or
``none``, and on ``--cloud`` with ``all`` (a full image has every cloud).

With ``--code-version`` and ``--build-number`` (the Dockerfile passes the image's), a list of
integrations also fails when ``code_version`` is ``local``, starts with ``v`` or has a comma or a
space, or ``build_number`` is not a positive integer. Monte Carlo decides what an agent supports
from its build number, so a custom image left on the defaults (``local``, ``0``) is treated as
the oldest agent and its connections are refused. Only the shape is checked, not that the values
are the release's. ``all`` keeps the defaults working.

    python scripts/select_integrations.py --list

prints the integration names, one per line.

Standard library only (Python >= 3.11, for tomllib): it runs in a build stage before anything
is installed.
"""

from __future__ import annotations

import argparse
import re
import shutil
import sys
from pathlib import Path

if sys.version_info < (3, 11):
    sys.exit(
        "select_integrations.py needs Python 3.11 or newer (this is"
        f" {'.'.join(str(p) for p in sys.version_info[:3])}): run it with a newer python3"
    )

import tomllib  # noqa: E402 (needs the version check above)

import select_requirements  # noqa: E402 (needs the version check above)

ALL_INTEGRATIONS = select_requirements.ALL_INTEGRATIONS
ENV_NAME = "MCD_INTEGRATIONS"
MARKER_DIR = "marker"
MARKER_NAME = "custom_build"
SYSTEM_PACKAGES_NAME = "system-packages"
CLOUD_ENV_NAME = "MCD_CLOUD"
NO_CLOUD = "none"
CLOUDS_DIR = "clouds"
PROXIED = "proxied"
CLOUD_MARKER_NAME = "custom_build_cloud"
MISSING_CLOUD_NAME = "missing"


class SelectionError(ValueError):
    pass


def canonical_selection(value: str, known: list[str]) -> list[str] | None:
    """The sorted integration names ``value`` lists; None for ``all``.

    Names are case-insensitive and may have spaces around them. Raises SelectionError on an
    empty value, an unknown name, or ``all`` together with names.
    """
    names = [name.strip().lower() for name in value.split(",")]
    names = [name for name in names if name]
    if not names:
        raise SelectionError(
            f"{ENV_NAME} is empty: use {ALL_INTEGRATIONS!r} for every integration, or a"
            f" comma-separated list of integration names. Known: {', '.join(known)}"
        )
    if ALL_INTEGRATIONS in names:
        if len(set(names)) > 1:
            raise SelectionError(
                f"{ENV_NAME}={value!r}: {ALL_INTEGRATIONS!r} cannot be combined with"
                " integration names"
            )
        return None
    unknown = sorted(set(names) - set(known))
    if unknown:
        raise SelectionError(
            f"{ENV_NAME}={value!r}: unknown integration(s): {', '.join(unknown)}."
            f" Known: {', '.join(known)}"
        )
    return sorted(set(names))


def system_packages(manifest: dict, names: list[str] | None) -> list[str]:
    """The sorted system pieces core and ``names`` (every integration for None) need.

    Raises SelectionError when a ``system_packages`` list names a piece the manifest's
    ``[system_packages]`` table doesn't define: a broken manifest, not a bad selection.
    """
    integrations = manifest["integrations"]
    owners = [manifest["core"]] + [
        integrations[name] for name in (integrations if names is None else names)
    ]
    pieces = {piece for owner in owners for piece in owner.get("system_packages", [])}
    unknown = sorted(pieces - set(manifest.get("system_packages", {})))
    if unknown:
        raise SelectionError(
            f"the manifest lists undefined system packages: {', '.join(unknown)}"
        )
    return sorted(pieces)


def canonical_cloud(value: str, names: list[str] | None, manifest: dict) -> str | None:
    """The cloud ``value`` (MCD_CLOUD) names, lowercase; None when it is empty. Raises
    SelectionError on an unknown cloud, and on a cloud for a full image (``names`` None).
    """
    cloud = value.strip().lower()
    if not cloud:
        return None
    known = [*manifest.get("clouds", {}), NO_CLOUD]
    if cloud not in known:
        raise SelectionError(
            f"{CLOUD_ENV_NAME}={value!r}: unknown cloud. Known: {', '.join(known)}"
        )
    if names is None:
        raise SelectionError(
            f"{CLOUD_ENV_NAME}={value!r} with {ENV_NAME}={ALL_INTEGRATIONS}: a full image has"
            f" every cloud; {CLOUD_ENV_NAME} selects the cloud of a custom proxied image"
        )
    return cloud


def write_clouds(
    names: list[str] | None,
    cloud: str | None,
    packages: list[select_requirements.LockedPackage],
    out: Path,
    manifest: dict,
) -> None:
    """Write ``clouds/<target>/`` (see the module docstring)."""
    clouds = select_requirements.cloud_requirements(manifest)
    base = (
        {p.name for p in select_requirements.select(packages, names)}
        if names is not None
        else set()
    )
    targets: dict[str, str | None] = {name: name for name in clouds}
    targets[PROXIED] = cloud
    for target, target_cloud in targets.items():
        directory = out / CLOUDS_DIR / target
        marker_dir = directory / MARKER_DIR
        marker_dir.mkdir(parents=True, exist_ok=True)
        lines = []
        if names is not None and target_cloud is not None:
            added = select_requirements.select(
                packages, names + clouds.get(target_cloud, [])
            )
            lines = [p.line for p in added if p.name not in base]
            (marker_dir / CLOUD_MARKER_NAME).write_text(target_cloud + "\n")
        if names is None:
            header = (
                f"# {ENV_NAME}={ALL_INTEGRATIONS}: requirements.txt has every cloud."
            )
        elif target_cloud is None:
            header = f"# No {CLOUD_ENV_NAME}: the proxied target fails."
            (directory / MISSING_CLOUD_NAME).write_text(
                f"{ENV_NAME}={','.join(names)} is a custom build: the proxied target (old name: "
                f"generic) needs --build-arg {CLOUD_ENV_NAME}=<aws, gcp, azure or {NO_CLOUD}>, the "
                "cloud whose credential backends and storage the agent uses. See "
                "docs/custom-images.md\n"
            )
        else:
            header = (
                f"# Locked packages cloud {target_cloud} adds for {ENV_NAME}={','.join(names)};"
                " generated by scripts/select_integrations.py, do not edit."
            )
        (directory / "requirements.txt").write_text("\n".join([header, *lines]) + "\n")


def check_version(
    names: list[str] | None, code_version: str, build_number: str
) -> None:
    """Raise SelectionError when a list of integrations is built without a release version."""
    if names is None:
        return
    # No comma or space: the agent reads its version file as "<code_version>,<build_number>".
    # No leading v: the version is the git tag without it (1.15.9 for v1.15.9).
    if (
        code_version != "local"
        and re.fullmatch(r"[^\s,v][^\s,]*", code_version)
        and re.fullmatch(r"[1-9][0-9]*", build_number)
    ):
        return
    raise SelectionError(
        f"{ENV_NAME}={','.join(names)} is a custom build: pass --build-arg code_version=<release "
        "version> and --build-arg build_number=<that release's build number> (found "
        f"code_version={code_version!r}, build_number={build_number!r}); Monte Carlo decides "
        "what the agent supports from its build number. See docs/custom-images.md"
    )


def write_outputs(
    names: list[str] | None,
    lock: Path,
    out: Path,
    manifest: dict | None = None,
    cloud: str | None = None,
) -> str:
    """Write the requirements, the marker, the system packages, the selection file and the
    clouds; returns the selection. ``manifest`` defaults to the repository's; the system
    packages are always written. Writes nothing when the manifest's system packages are broken.
    ``cloud`` is the canonical MCD_CLOUD (``canonical_cloud``), for the proxied target.
    """
    if manifest is None:
        manifest = tomllib.loads(select_requirements.DEFAULT_MANIFEST.read_text())
    pieces = system_packages(manifest, names)
    out.mkdir(parents=True, exist_ok=True)
    marker_dir = out / MARKER_DIR
    marker_dir.mkdir(exist_ok=True)
    requirements = out / "requirements.txt"
    locked = select_requirements.parse_lock(lock.read_text())
    if names is None:
        shutil.copyfile(lock, requirements)
        selection = ALL_INTEGRATIONS
    else:
        selection = ",".join(names)
        packages = select_requirements.select(locked, names)
        requirements.write_text(select_requirements.render(packages, selection))
        (marker_dir / MARKER_NAME).write_text(selection + "\n")
    write_clouds(names, cloud, locked, out, manifest)
    (out / SYSTEM_PACKAGES_NAME).write_text("".join(f"{p}\n" for p in pieces))
    (out / "selection").write_text(selection + "\n")
    return selection


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument(
        "selection", nargs="?", help=f'{ENV_NAME}: comma-separated names, or "all"'
    )
    parser.add_argument("--out", type=Path)
    parser.add_argument(
        "--list", action="store_true", help="print the integration names and exit"
    )
    parser.add_argument("--lock", type=Path, default=select_requirements.DEFAULT_LOCK)
    parser.add_argument(
        "--code-version", help="the image's code_version build argument"
    )
    parser.add_argument(
        "--build-number", help="the image's build_number build argument"
    )
    parser.add_argument(
        "--manifest", type=Path, default=select_requirements.DEFAULT_MANIFEST
    )
    parser.add_argument(
        "--cloud",
        default="",
        help=f"the image's {CLOUD_ENV_NAME} build argument (proxied target only)",
    )
    args = parser.parse_args(argv)
    manifest = tomllib.loads(args.manifest.read_text())
    known = list(manifest["integrations"])
    if args.list:
        print("\n".join(known))
        return 0
    if args.selection is None or args.out is None:
        parser.error("a selection and --out are required (or --list)")
    try:
        names = canonical_selection(args.selection, known)
        cloud = canonical_cloud(args.cloud, names, manifest)
        if args.code_version is not None or args.build_number is not None:
            check_version(names, args.code_version or "", args.build_number or "")
        selection = write_outputs(names, args.lock, args.out, manifest, cloud)
    except SelectionError as error:
        print(f"select_integrations: {error}", file=sys.stderr)
        return 2
    print(f"{ENV_NAME}={selection}")
    # stderr: stdout is the selection alone, which callers read.
    print(
        "system packages: " + ", ".join(system_packages(manifest, names)),
        file=sys.stderr,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
