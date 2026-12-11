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

Fails (exit 2, one line on stderr) on an empty selection, an unknown integration name, and
``all`` combined with names, so a typo fails the build instead of building an image without
the integration someone asked for.

Standard library only: it runs in a build stage before anything is installed.
"""

from __future__ import annotations

import argparse
import shutil
import sys
import tomllib
from pathlib import Path

import select_requirements

ALL_INTEGRATIONS = select_requirements.ALL_INTEGRATIONS
ENV_NAME = "MCD_INTEGRATIONS"
MARKER_DIR = "marker"
MARKER_NAME = "custom_build"
SYSTEM_PACKAGES_NAME = "system-packages"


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


def write_outputs(
    names: list[str] | None, lock: Path, out: Path, manifest: dict | None = None
) -> str:
    """Write the requirements, the marker, the system packages and the selection file;
    returns the selection. ``manifest`` defaults to the repository's; the system packages are
    always written. Writes nothing when the manifest's system packages are broken.
    """
    if manifest is None:
        manifest = tomllib.loads(select_requirements.DEFAULT_MANIFEST.read_text())
    pieces = system_packages(manifest, names)
    out.mkdir(parents=True, exist_ok=True)
    marker_dir = out / MARKER_DIR
    marker_dir.mkdir(exist_ok=True)
    requirements = out / "requirements.txt"
    if names is None:
        shutil.copyfile(lock, requirements)
        selection = ALL_INTEGRATIONS
    else:
        selection = ",".join(names)
        packages = select_requirements.select(
            select_requirements.parse_lock(lock.read_text()), names
        )
        requirements.write_text(select_requirements.render(packages, selection))
        (marker_dir / MARKER_NAME).write_text(selection + "\n")
    (out / SYSTEM_PACKAGES_NAME).write_text("".join(f"{p}\n" for p in pieces))
    (out / "selection").write_text(selection + "\n")
    return selection


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument(
        "selection", help=f'{ENV_NAME}: comma-separated names, or "all"'
    )
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--lock", type=Path, default=select_requirements.DEFAULT_LOCK)
    parser.add_argument(
        "--manifest", type=Path, default=select_requirements.DEFAULT_MANIFEST
    )
    args = parser.parse_args(argv)
    manifest = tomllib.loads(args.manifest.read_text())
    try:
        names = canonical_selection(args.selection, list(manifest["integrations"]))
        selection = write_outputs(names, args.lock, args.out, manifest)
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
