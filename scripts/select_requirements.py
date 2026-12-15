#!/usr/bin/env python3
"""Print the locked requirements for a selection of integrations.

    python scripts/select_requirements.py snowflake,postgres > selected.txt
    pip install --no-deps -r selected.txt && pip check

The output is the subset of requirements.txt (the one lock, compiled from every integration)
that core plus the selected integrations need: the same pinned lines, in the same order, with no
resolving and no network. It follows the ``# via`` annotations pip-compile writes: a package is
in when one of the selected files (``-r requirements/<name>.in``) asks for it, or a package
already in depends on it. ``all`` (or an empty selection) prints every pinned line.

Versions never drift from the full lock, so what a selection installs is always a subset of
what the full image installs. Equivalent install without this script:
``pip install -r requirements/core.in -r requirements/<name>.in -c requirements.txt``.

Exits 2 on an integration name the manifest does not list, also next to ``all``.

There is no core-only selection: every agent runs at least one integration, and an empty
selection means ``all`` (as ``MCD_INTEGRATIONS`` does). ``select(packages, [])`` gives the core
set to Python callers such as the tests.

Install the output with ``pip install --no-deps -r selected.txt`` and then ``pip check``: the
subset is already dependency-closed (tests/test_requirements.py checks it), so pip has nothing
to resolve, and a gap fails ``pip check`` instead of being filled from the index unpinned.

Standard library only: it runs in the image build before anything is installed.
"""

from __future__ import annotations

import argparse
import re
import sys
from dataclasses import dataclass, field
from pathlib import Path

if sys.version_info < (3, 11):
    sys.exit(
        "select_requirements.py needs Python 3.11 or newer (this is"
        f" {'.'.join(str(p) for p in sys.version_info[:3])}): run it with a newer python3"
    )

import tomllib  # noqa: E402 (needs the version check above)

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_LOCK = ROOT / "requirements.txt"
DEFAULT_MANIFEST = ROOT / "apollo" / "integrations" / "integrations.toml"
REQUIREMENTS_DIR = "requirements"
CORE = "core"
ALL_INTEGRATIONS = "all"

_NAME_RE = re.compile(r"^([A-Za-z0-9][A-Za-z0-9._-]*)")


def normalize(name: str) -> str:
    """PEP 503 name."""
    return re.sub(r"[-_.]+", "-", name).lower()


@dataclass
class LockedPackage:
    name: str
    line: str
    parents: set[str] = field(default_factory=set)
    files: set[str] = field(default_factory=set)


def parse_lock(text: str) -> list[LockedPackage]:
    """Pinned packages of a pip-compile lock with their ``# via`` parents and ``-r`` files."""
    packages: list[LockedPackage] = []
    current: LockedPackage | None = None
    for raw in text.splitlines():
        if not raw.strip():
            continue
        if raw.startswith("-"):
            continue  # pip options (--index-url, ...): not packages
        if not raw.startswith((" ", "#")):
            match = _NAME_RE.match(raw)
            if not match:
                raise ValueError(f"unparseable lock line: {raw!r}")
            current = LockedPackage(normalize(match.group(1)), raw.rstrip())
            packages.append(current)
            continue
        if current is None or not raw.startswith(" "):
            continue  # header comments
        token = raw.strip().lstrip("#").strip()
        if token == "via":
            continue  # a multi-line `# via` block: the parents follow, one per line
        if token.startswith("via "):
            token = token[len("via ") :].strip()
        if not token:
            continue  # a bare `#` line
        if token.startswith("-r "):
            current.files.add(token[len("-r ") :].strip())
        elif not token.startswith(("-c ", "--")):
            current.parents.add(normalize(token.split()[0]))
    return packages


def integration_names(manifest_path: Path = DEFAULT_MANIFEST) -> list[str]:
    return list(tomllib.loads(manifest_path.read_text())["integrations"])


def parse_selection(selection: str, known: list[str]) -> list[str] | None:
    """Integration names in ``selection`` (comma-separated); None means every integration."""
    names = [n.strip().lower() for n in selection.split(",") if n.strip()]
    unknown = sorted(set(names) - set(known) - {ALL_INTEGRATIONS})
    if unknown:
        raise ValueError(
            f"unknown integration(s): {', '.join(unknown)}. Known: {', '.join(known)}"
        )
    if not names or ALL_INTEGRATIONS in names:
        return None
    return list(dict.fromkeys(names))


CLOUD_PREFIX = "cloud-"


def cloud_requirements(manifest: dict) -> dict[str, list[str]]:
    """Cloud name (manifest ``[clouds]``) -> the requirement names (``select``'s ``names``) its
    SDKs add: ``cloud-<name>`` when it has SDKs of its own (``imports``), none for a cloud that
    runs on core (aws)."""
    return {
        name: [f"{CLOUD_PREFIX}{name}"] if cloud.get("imports") else []
        for name, cloud in manifest.get("clouds", {}).items()
    }


def requirement_file(name: str) -> str:
    return f"{REQUIREMENTS_DIR}/{name}.in"


def select(packages: list[LockedPackage], names: list[str]) -> list[LockedPackage]:
    """Packages that core plus ``names`` need, in lock order. ``names`` are requirement file
    stems: integrations, and ``cloud-<name>`` for a cloud's SDKs (``cloud_requirements``).
    """
    files = {requirement_file(CORE)} | {requirement_file(n) for n in names}
    selected = {p.name for p in packages if p.files & files}
    changed = True
    while changed:
        changed = False
        for package in packages:
            if package.name not in selected and package.parents & selected:
                selected.add(package.name)
                changed = True
    return [p for p in packages if p.name in selected]


def render(packages: list[LockedPackage], selection: str) -> str:
    header = [
        f"# Locked requirements for MCD_INTEGRATIONS={selection}: core plus these integrations.",
        "# Generated from requirements.txt by scripts/select_requirements.py; do not edit.",
    ]
    return "\n".join(header + [p.line for p in packages]) + "\n"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Print the locked requirements for a selection of integrations."
    )
    parser.add_argument("selection", help='comma-separated integration names, or "all"')
    parser.add_argument("--lock", type=Path, default=DEFAULT_LOCK)
    parser.add_argument("--manifest", type=Path, default=DEFAULT_MANIFEST)
    args = parser.parse_args(argv)

    try:
        names = parse_selection(args.selection, integration_names(args.manifest))
    except ValueError as error:
        print(f"select_requirements: {error}", file=sys.stderr)
        return 2
    packages = parse_lock(args.lock.read_text())
    if names is None:
        chosen, label = packages, ALL_INTEGRATIONS
    else:
        chosen, label = select(packages, names), ",".join(names)
    sys.stdout.write(render(chosen, label))
    return 0


if __name__ == "__main__":
    sys.exit(main())
