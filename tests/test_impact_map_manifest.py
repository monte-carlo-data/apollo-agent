"""Checks scripts/impact_map_manifest.toml against the repo, so it can't silently drift.

- every package in a requirements*.in file has a [packages] entry (a new dependency can't go
  unmapped);
- every requirements*.txt maps to exactly the image targets the Dockerfile installs it into;
- every requirements/<integration>.in maps to that integration's connection types, and a bump of
  any pin in the lock selects the connection types of the integrations that need it;
- every connection type, area, scope and module path the manifest uses is valid.

Skips in the Docker `tests` image, which has neither scripts/ nor the .in files.
"""

import functools
import importlib.util
import re
import sys
import tomllib
from pathlib import Path
from typing import Any

import pytest

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts" / "impact_map.py"
MANIFEST_PATH = ROOT / "scripts" / "impact_map_manifest.toml"

if not SCRIPT.exists() or not (ROOT / "requirements.in").exists():
    pytest.skip("repo packaging files not available", allow_module_level=True)

_spec = importlib.util.spec_from_file_location("impact_map", SCRIPT)
assert _spec and _spec.loader
impact_map = importlib.util.module_from_spec(_spec)
sys.modules["impact_map"] = impact_map
_spec.loader.exec_module(impact_map)

MANIFEST = impact_map.Manifest.load(MANIFEST_PATH)
SHIPPED_STAGES = impact_map.ALL_TARGETS
IN_FILES = sorted(ROOT.glob("requirements*.in")) + sorted(
    ROOT.glob("requirements/*.in")
)


def _in_packages(path: Path) -> set[str]:
    return set(impact_map.parse_requirements_in(path.read_text()))


@pytest.mark.parametrize("in_file", IN_FILES, ids=lambda p: str(p.relative_to(ROOT)))
def test_every_in_package_is_in_the_manifest(in_file: Path):
    missing = sorted(_in_packages(in_file) - MANIFEST.packages.keys())
    assert not missing, _missing_entries_message(in_file, missing)


def _missing_entries_message(in_file: Path, missing: list[str]) -> str:
    """Tell a person (or a bot reading CI logs) exactly which lines to add, and where."""
    if in_file.name == "requirements-dev.in":
        lines = [f'{name} = {{ scope = "dev" }}' for name in missing]
        hint = "Dev-only packages need just the scope."
    else:
        lines = [
            f'{name} = {{ scope = "direct", connection_types = [], imports = ["{name.replace("-", "_")}"] }}'
            for name in missing
        ]
        hint = (
            'Pick the scope: "direct" (apollo imports it for specific connection types; fill '
            "connection_types from [connection_types] and fix imports to the module name), "
            '"runtime" (used by every operation), or "transitive" (pinned only to force a '
            "version of something another package pulls in; drop connection_types/imports). "
            'Drivers also get areas = ["metadata_collection", "monitors", ...].'
        )
    return (
        f"{in_file.name} lists {len(missing)} package(s) with no entry in "
        "scripts/impact_map_manifest.toml. Add these lines under [packages], in the "
        f"`# --- {in_file.name}` block:\n\n"
        + "\n".join(lines)
        + f'\n\n{hint} See docs/impact-map.md, "Maintaining it".'
    )


def test_dev_scope_matches_dev_requirements():
    dev = _in_packages(ROOT / "requirements-dev.in")
    shipped = set().union(
        *(_in_packages(p) for p in IN_FILES if p.name != "requirements-dev.in")
    )
    for name in dev - shipped:
        assert MANIFEST.packages[name]["scope"] == "dev", name
    for name in shipped:
        assert MANIFEST.packages[name]["scope"] != "dev", f"{name} ships in an image"


def test_manifest_has_no_stale_packages():
    listed = set().union(*(_in_packages(p) for p in IN_FILES))
    stale = sorted(MANIFEST.packages.keys() - listed)
    assert not stale, f"manifest packages no requirements*.in file lists: {stale}"


def test_package_entries_are_valid():
    allowed = {"scope", "connection_types", "imports", "areas", "manual"}
    for name, entry in MANIFEST.packages.items():
        assert set(entry) <= allowed, f"{name}: unknown keys {set(entry) - allowed}"
        assert entry.get("scope") in impact_map.SCOPES, f"{name}: bad scope"
        for connection_type in entry.get("connection_types", []):
            assert (
                connection_type in MANIFEST.connection_types
            ), f"{name}: {connection_type}"
        for area in entry.get("areas", []):
            assert area in impact_map.AREAS and area != "other", f"{name}: area {area}"
        for check in entry.get("manual", []):
            assert check["area"] in impact_map.AREAS, f"{name}: {check}"
            assert check["reason"], f"{name}: manual check needs a reason"
            assert check.get("connection_type") in (None, *MANIFEST.connection_types)


def test_shared_requirements_exist():
    # A renamed core.in would otherwise quietly stop selecting every connection type.
    assert MANIFEST.shared_requirements
    for path in MANIFEST.shared_requirements:
        assert (ROOT / path).is_file(), path
        assert any(path in pin.sources for pin in LOCKS["requirements.txt"].values())


def test_every_integration_requirements_file_is_mapped():
    on_disk = {str(p.relative_to(ROOT)) for p in ROOT.glob("requirements/*.in")}
    mapped = set(MANIFEST.integration_requirements)
    assert mapped == on_disk - set(MANIFEST.shared_requirements)


def test_integration_requirements_match_the_integration_catalog():
    catalog = tomllib.loads(
        (ROOT / "apollo" / "integrations" / "integrations.toml").read_text()
    )["integrations"]
    for name, entry in catalog.items():
        types = MANIFEST.integration_requirements[f"requirements/{name}.in"]
        assert set(types) <= set(MANIFEST.connection_types), name
        # The catalog has client types; most, but not all, are named like the REST v2 type.
        same_name = set(entry["connection_types"]) & set(MANIFEST.connection_types)
        assert same_name <= set(types), name
    # Every type is in exactly one row.
    rows = [t for types in MANIFEST.integration_requirements.values() for t in types]
    assert sorted(rows) == sorted(MANIFEST.connection_types)


def test_integration_requirements_match_the_packages():
    # Covers the types the catalog names differently (hive-mysql, looker-git-clone, ...): a
    # package's own connection types belong to the files that list it. Only hive-s3 is out of
    # reach of both tests, because aws-services.in lists no package.
    for name, pin in LOCKS["requirements.txt"].items():
        own = MANIFEST.packages.get(name, {}).get("connection_types", [])
        listed = (MANIFEST.integration_requirements.get(s, []) for s in pin.sources)
        assert set(own) <= set().union(*listed), name


# ----------------------------------------------- selection on the repo's own locks

LOCKS = {
    name: impact_map.parse_requirements_txt((ROOT / name).read_text())
    for name, targets in MANIFEST.requirements_files.items()
    if targets
}
ALL_TYPES = sorted(MANIFEST.connection_types)
APOLLO = {
    str(f.relative_to(ROOT)): f.read_text() for f in (ROOT / "apollo").rglob("*.py")
}


class _BumpedCheckout:
    """Stands in for impact_map.Git: head is the working tree, base is the same with
    ``package`` at another version in ``files``."""

    def __init__(self, package: str, files: tuple[str, ...]):
        self.package = package
        self.files = files

    def verify_ref(self, ref: str) -> None:
        pass

    def merge_base(self, base: str, head: str) -> str:
        return base

    def changed_files(self, base: str, head: str) -> list[str]:
        return list(self.files)

    def show(self, ref: str, path: str) -> str:
        text = (ROOT / path).read_text()
        if ref == "head" or path not in self.files:
            return text
        lines = text.splitlines()
        bumped = [
            f"{self.package}==0.0.1" if self._is_package(line) else line
            for line in lines
        ]
        assert bumped != lines, f"{path} does not list {self.package}"
        return "\n".join(bumped)

    def _is_package(self, line: str) -> bool:
        name = re.match(r"[A-Za-z0-9][\w.-]*", line)
        return bool(name) and impact_map.normalize(name.group()) == self.package

    def python_sources(self, ref: str, path: str) -> dict[str, str]:
        return APOLLO


@pytest.fixture(scope="module", autouse=True)
def _parse_apollo_once():
    # The tests below analyze one bump per pin, each of which scans the same apollo/ files.
    original = impact_map.source_imports
    impact_map.source_imports = functools.lru_cache(maxsize=None)(original)
    yield
    impact_map.source_imports = original


@functools.lru_cache(maxsize=None)
def _bump(package: str, *files: str) -> dict[str, Any]:
    git = _BumpedCheckout(package, files)
    return impact_map.ImpactMap(git, MANIFEST, "base", "head").analyze()


def test_agent_base_bump_selects_every_connection_type():
    # The files of apollo-agent#576, for which Layer 3 did not run (YET-4265).
    report = _bump("agent-base", "requirements.txt", "requirements/core.in")
    assert [p["name"] for p in report["changed_packages"]] == ["agent-base"]
    assert report["platforms"] == list(impact_map.ALL_PLATFORMS)
    assert report["connection_types"] == ALL_TYPES
    assert report["unmapped_packages"] == []


def test_runtime_package_of_one_image_selects_its_platform_only():
    report = _bump("apig-wsgi", "requirements-lambda.txt", "requirements-lambda.in")
    assert report["image_targets"] == ["lambda"]
    assert report["platforms"] == ["aws"]
    assert report["connection_types"] == ALL_TYPES


@pytest.mark.parametrize(
    "package, expected",
    [
        ("boto3", ALL_TYPES),  # agent-base pulls it in
        ("teradatasql", ["teradata"]),
        ("tzlocal", ["clickhouse", "starburst-enterprise", "starburst-galaxy"]),
        ("starlette", []),  # the MCP client: no connection type
    ],
)
def test_lock_only_bump(package: str, expected: list[str]):
    assert _bump(package, "requirements.txt")["connection_types"] == expected


def test_every_pin_selects_the_integrations_that_need_it():
    """The rule docs/impact-map.md states, for a lock-only bump of each pin of
    requirements.txt: the connection types of every file that lists it (all of them for
    core.in), and of every package that pulls it in."""
    lock = LOCKS["requirements.txt"]
    for name, pin in lock.items():
        report = _bump(name, "requirements.txt")
        selected = set(report["connection_types"])
        assert report["unmapped_packages"] == [], name
        for source in pin.sources:
            if source in MANIFEST.shared_requirements:
                assert selected == set(ALL_TYPES), f"{name} is in {source}"
            else:
                missing = set(MANIFEST.integration_requirements[source]) - selected
                assert not missing, f"{name} is in {source}: {missing}"
        for parent in pin.parents:
            types = _bump(parent, "requirements.txt")["connection_types"]
            assert set(types) <= selected, f"{parent} pulls {name} in"


def test_only_mcp_and_cloud_sdk_pins_select_no_connection_type():
    """Layer 3 does not run for a pin that selects nothing, so only pins no connection can
    need may do that. A new one here belongs to core.in, to an integration with connection
    types, or (if really none applies) to this list."""
    no_connection = {
        "requirements/mcp.in",
        "requirements/cloud-gcp.in",
        "requirements/cloud-azure.in",
    }
    for name, pin in LOCKS["requirements.txt"].items():
        if not _bump(name, "requirements.txt")["connection_types"]:
            assert pin.sources <= no_connection, name


@pytest.mark.parametrize("path", sorted(LOCKS.keys() - {"requirements.txt"}))
def test_target_lock_bump_selects_what_the_same_bump_in_the_main_lock_does(path: str):
    # The target's lock says only `-c requirements.txt` for these, not who needs them.
    for name in LOCKS[path].keys() & LOCKS["requirements.txt"].keys():
        main = set(_bump(name, "requirements.txt")["connection_types"])
        assert main <= set(_bump(name, path)["connection_types"]), name


def test_connection_types_are_rest_v2_style():
    for connection_type, areas in MANIFEST.connection_types.items():
        assert re.fullmatch(r"[a-z0-9]+(-[a-z0-9]+)*", connection_type), connection_type
        assert set(areas) <= set(impact_map.AREAS) - {"other"}, connection_type


def test_module_entries_exist_and_are_valid():
    for key, entry in MANIFEST.modules.items():
        path = ROOT / key
        assert (
            path.is_dir() if key.endswith("/") else path.is_file()
        ), f"{key} does not exist"
        assert set(entry) <= {"connection_types", "manual"} and entry, key
        for connection_type in entry.get("connection_types", []):
            assert (
                connection_type in MANIFEST.connection_types
            ), f"{key}: {connection_type}"


def test_targets_and_platforms():
    assert set(MANIFEST.target_platforms) == set(impact_map.ALL_TARGETS)
    for target, platforms in MANIFEST.target_platforms.items():
        assert set(platforms) <= set(impact_map.ALL_PLATFORMS), target
    covered = {p for platforms in MANIFEST.target_platforms.values() for p in platforms}
    assert covered == set(impact_map.ALL_PLATFORMS)


def test_every_requirements_txt_is_mapped():
    on_disk = {p.name for p in ROOT.glob("requirements*.txt")}
    assert on_disk == set(MANIFEST.requirements_files)
    for in_file in IN_FILES:
        compiled = impact_map.ImpactMap._compiled_file(str(in_file.relative_to(ROOT)))
        assert compiled in MANIFEST.requirements_files


def test_fail_open_paths_are_packaging_paths():
    for path in (
        "Dockerfile",
        "resources/lambda/openssl",
        "scripts/select_integrations.py",
        "scripts/select_requirements.py",
    ):
        assert impact_map.ImpactMap._matches(path, MANIFEST.fail_open_paths), path
        assert impact_map.ImpactMap._matches(path, MANIFEST.packaging_paths), path


# ---------------------------------------------------------------- Dockerfile


def _dockerfile_requirements() -> dict[str, set[str]]:
    """Stage name -> requirements*.txt files it (or a stage it builds on) copies in."""
    own: dict[str, set[str]] = {}
    parents: dict[str, set[str]] = {}
    stage = ""
    for raw in (ROOT / "Dockerfile").read_text().splitlines():
        line = raw.strip()
        if match := re.match(
            r"FROM\s+(?:--\S+\s+)*(\S+)(?:\s+AS\s+(\S+))?", line, re.IGNORECASE
        ):
            image, stage = match.group(1), match.group(2) or match.group(1)
            own[stage] = set()
            parents[stage] = {image} if image in own else set()
        elif line.upper().startswith("COPY") and stage:
            if source := re.search(r"--from=(\S+)", line):
                parents[stage].add(source.group(1))
            else:
                words = [w for w in line.split()[1:] if not w.startswith("--")]
                own[stage].update(
                    Path(w).name
                    for w in words[:-1]
                    if re.fullmatch(r"/?requirements.*\.txt", w)
                )

    def collect(name: str) -> set[str]:
        files = set(own.get(name, set()))
        for parent in parents.get(name, set()):
            files |= collect(parent)
        return files

    return {name: collect(name) for name in own}


def test_requirements_files_match_dockerfile():
    stages = _dockerfile_requirements()
    for target in SHIPPED_STAGES:
        assert target in stages, f"Dockerfile has no `{target}` stage"
    # aws_proxied is proxied with a different CMD: it must install exactly the same files
    assert stages.get("aws_proxied") == stages["proxied"]
    from_dockerfile = {
        name: sorted(t for t in SHIPPED_STAGES if name in stages[t])
        for name in MANIFEST.requirements_files
    }
    from_manifest = {name: sorted(t) for name, t in MANIFEST.requirements_files.items()}
    assert from_manifest == from_dockerfile
