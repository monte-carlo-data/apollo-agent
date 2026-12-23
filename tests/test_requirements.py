"""The requirements layout agrees with the integration manifest, the lock and setup.py.

- requirements/ holds core.in, cloud-<name>.in per cloud with SDKs of its own and one <name>.in
  per integration in the manifest, nothing else, and requirements.in includes exactly those;
- a package has one owner: core, or clouds and integrations that all give it the same specifier;
- core installs no cloud SDK: each cloud's modules come from its own file only;
- requirements.txt was compiled from these files: every requirement of every file is in the lock
  under that file, and every locked package is needed by core or some integration;
- each integration's driver modules (manifest `imports`) are installed by core plus its own
  file, and none is installed by core alone;
- setup.py declares one extra per integration plus `all`, with core as install_requires;
- scripts/select_requirements.py prints a selection's locked subset.

Needs the repo's packaging files, so it skips in the Docker test images, which copy neither
requirements/ nor scripts/. CI runs it in the linter job's venv.
"""

from __future__ import annotations

import ast
import functools
import importlib.metadata
import importlib.util
import os
import re
import runpy
import sys
import tomllib
import types
from pathlib import Path

import pytest
from packaging.requirements import Requirement

ROOT = Path(__file__).resolve().parents[1]
REQUIREMENTS_DIR = ROOT / "requirements"
SCRIPT = ROOT / "scripts" / "select_requirements.py"
MANIFEST_PATH = ROOT / "apollo" / "integrations" / "integrations.toml"

if not REQUIREMENTS_DIR.is_dir() or not SCRIPT.exists():
    pytest.skip("repo packaging files not available", allow_module_level=True)

_spec = importlib.util.spec_from_file_location("select_requirements", SCRIPT)
assert _spec and _spec.loader
select_requirements = importlib.util.module_from_spec(_spec)
sys.modules["select_requirements"] = select_requirements
_spec.loader.exec_module(select_requirements)

MANIFEST = tomllib.loads(MANIFEST_PATH.read_text())
INTEGRATIONS: dict[str, dict] = MANIFEST["integrations"]
NAMES = list(INTEGRATIONS)
CLOUDS: dict[str, dict] = MANIFEST["clouds"]
# Requirement files of the clouds with SDKs of their own (cloud-gcp, cloud-azure).
CLOUD_FILES = [
    file
    for files in select_requirements.cloud_requirements(MANIFEST).values()
    for file in files
]
# Every file besides core: clouds and integrations, each also a pip extra.
EXTRA_FILES = [*CLOUD_FILES, *NAMES]
LOCK = select_requirements.parse_lock((ROOT / "requirements.txt").read_text())
LOCKED = {p.name: p for p in LOCK}

# Set in CI, where the venv holds the whole lock: a driver that is not installed fails the
# driver tests instead of skipping them.
REQUIRE_DRIVERS_ENV = "MCD_REQUIRE_ALL_DRIVERS"

_SPEC_NAME_RE = re.compile(r"^([A-Za-z0-9][A-Za-z0-9._-]*)")
# Same rule as setup.py: a comment starts at a `#` at line start or after whitespace.
_COMMENT_RE = re.compile(r"(^|\s)#.*$")


def _specs(file: Path) -> dict[str, tuple[str, ...]]:
    """Package name -> its requirement lines (comments and spacing stripped). A package can
    have several lines with different environment markers."""
    specs: dict[str, list[str]] = {}
    for line in file.read_text().splitlines():
        spec = _COMMENT_RE.sub("", line).strip()
        if not spec:
            continue
        assert not spec.startswith(
            "-"
        ), f"{file.name}: options don't belong here: {spec}"
        match = _SPEC_NAME_RE.match(spec)
        assert match, f"{file.name}: unparseable line {line!r}"
        name = select_requirements.normalize(match.group(1))
        specs.setdefault(name, []).append(" ".join(spec.split()))
    return {name: tuple(sorted(lines)) for name, lines in specs.items()}


FILE_SPECS = {path.stem: _specs(path) for path in sorted(REQUIREMENTS_DIR.glob("*.in"))}


def test_one_requirements_file_per_integration_and_core():
    files = (p for p in REQUIREMENTS_DIR.iterdir() if not p.name.startswith("."))
    assert sorted(p.name for p in files) == sorted(
        f"{name}.in" for name in ["core", *EXTRA_FILES]
    ), (
        "requirements/ must hold core.in, cloud-<name>.in for each cloud with imports and "
        "<name>.in for each integration in the manifest"
    )


def test_integration_names_are_valid_extras():
    # PEP 685 normalized extra names: lowercase letters, digits and single dashes.
    for name in NAMES:
        assert re.fullmatch(r"[a-z0-9]+(-[a-z0-9]+)*", name), name
    assert "all" not in NAMES and "core" not in NAMES
    assert not any(name.startswith(select_requirements.CLOUD_PREFIX) for name in NAMES)


def test_cloud_files():
    assert CLOUD_FILES == ["cloud-gcp", "cloud-azure"]
    assert not CLOUDS["aws"][
        "imports"
    ], "aws runs on core (boto3): no requirements file"


def test_requirements_in_includes_every_file_and_nothing_else():
    lines = [
        _COMMENT_RE.sub("", line).strip()
        for line in (ROOT / "requirements.in").read_text().splitlines()
    ]
    assert [line for line in lines if line] == [
        f"-r requirements/{name}.in" for name in ["core", *EXTRA_FILES]
    ]


def test_core_packages_are_not_repeated_by_an_integration():
    core = FILE_SPECS["core"].keys()
    for name in EXTRA_FILES:
        repeated = sorted(core & FILE_SPECS[name].keys())
        assert not repeated, f"requirements/{name}.in repeats core packages {repeated}"


def test_shared_packages_have_the_same_specifier_everywhere():
    seen: dict[str, tuple[str, tuple[str, ...]]] = {}
    for name in EXTRA_FILES:
        for package, spec in FILE_SPECS[name].items():
            if package in seen:
                other, other_spec = seen[package]
                assert spec == other_spec, (
                    f"{package}: requirements/{name}.in has {spec!r}, "
                    f"requirements/{other}.in has {other_spec!r}"
                )
            else:
                seen[package] = (name, spec)


@pytest.mark.parametrize("file", ["core", *EXTRA_FILES])
def test_lock_was_compiled_from_the_file(file: str):
    source = f"requirements/{file}.in"
    for package in FILE_SPECS[file]:
        assert package in LOCKED, f"{package} ({source}) is not in requirements.txt"
        assert source in LOCKED[package].files, (
            f"requirements.txt does not list {package} as coming from {source}: recompile "
            "it (README, 'Updating dependencies')"
        )
    for package in LOCK:
        if source in package.files:
            assert package.name in FILE_SPECS[file], (
                f"requirements.txt says {package.name} comes from {source}, which does not "
                "list it: recompile requirements.txt"
            )


def test_every_locked_package_belongs_to_core_or_an_integration():
    sources = {f"requirements/{name}.in" for name in ["core", *EXTRA_FILES]}
    for package in LOCK:
        assert (
            package.files <= sources
        ), f"{package.name} comes from {sorted(package.files - sources)}"
    selected = {p.name for p in select_requirements.select(LOCK, EXTRA_FILES)}
    orphans = sorted(LOCKED.keys() - selected)
    assert not orphans, f"locked but needed by no integration nor core: {orphans}"


@functools.cache
def _installed_files() -> dict[str, list[str]]:
    """Installed distribution (PEP 503 name) -> the files it installed, relative paths."""
    return {
        select_requirements.normalize(dist.metadata["Name"]): [
            str(f) for f in dist.files or []
        ]
        for dist in importlib.metadata.distributions()
    }


def _distributions(module: str) -> set[str]:
    """Distributions that install ``module``. Matched on file paths, not top-level names:
    namespace packages such as ``google`` are shared by many distributions."""
    path = module.replace(".", "/")
    return {
        dist
        for dist, files in _installed_files().items()
        if any(
            f.startswith(f"{path}/") or f == f"{path}.py" or f.startswith(f"{path}.")
            for f in files
        )
    }


def _driver_distributions(name: str) -> dict[str, set[str]]:
    drivers = {
        module: _distributions(module) for module in INTEGRATIONS[name]["imports"]
    }
    if any(not dists for dists in drivers.values()):
        message = f"{name}: a driver is not installed here ({drivers})"
        if os.environ.get(REQUIRE_DRIVERS_ENV):
            pytest.fail(message)
        pytest.skip(message)
    return drivers


def test_missing_driver_fails_when_drivers_are_required(monkeypatch):
    monkeypatch.setitem(INTEGRATIONS, "no-such", {"imports": ["no_such_driver_module"]})
    monkeypatch.setenv(REQUIRE_DRIVERS_ENV, "1")
    with pytest.raises(pytest.fail.Exception):
        _driver_distributions("no-such")
    monkeypatch.delenv(REQUIRE_DRIVERS_ENV)
    with pytest.raises(pytest.skip.Exception):
        _driver_distributions("no-such")


def _closure_gaps(selected: set[str]) -> list[tuple[str, str]]:
    """(package, dependency) pairs where an installed selected package needs a dependency the
    selection does not hold, including what the extras it asks for add. Markers are evaluated
    for the environment the tests run in (CI: the linter's Python on x86_64); on other
    platforms `pip check` after the `--no-deps` install is the check."""
    gaps = []
    pending = [(name, "", name) for name in sorted(selected)]
    seen = set()
    while pending:
        name, extra, needed_by = pending.pop()
        if (name, extra) in seen:
            continue
        seen.add((name, extra))
        try:
            requires = importlib.metadata.requires(name) or []
        except importlib.metadata.PackageNotFoundError:
            continue  # not installable here (environment marker), nothing to check
        for line in requires:
            requirement = Requirement(line)
            if requirement.marker and not requirement.marker.evaluate({"extra": extra}):
                continue
            if extra and not (
                requirement.marker and "extra" in str(requirement.marker)
            ):
                continue  # a base dependency, already checked without the extra
            dependency = select_requirements.normalize(requirement.name)
            if dependency not in selected:
                gaps.append((needed_by, dependency))
            pending.extend(
                (dependency, e, needed_by) for e in sorted(requirement.extras)
            )
    return sorted(set(gaps))


@pytest.mark.parametrize("name", [None, *EXTRA_FILES])
def test_selection_is_dependency_closed(name: str | None):
    """A selection installs with --no-deps: every dependency of a selected package is selected."""
    selected = {
        p.name for p in select_requirements.select(LOCK, [name] if name else [])
    }
    assert not _closure_gaps(selected), f"{name or 'core'} selection lacks dependencies"


def test_closure_check_finds_a_missing_dependency():
    selected = {p.name for p in select_requirements.select(LOCK, [])}
    assert ("flask", "werkzeug") in _closure_gaps(selected - {"werkzeug"})


def test_closure_check_follows_requested_extras(monkeypatch):
    requires = {
        "app": ["lib[fast]>=1"],
        "lib": ["base", 'speedup ; extra == "fast"', 'docs ; extra == "doc"'],
        "base": [],
    }
    monkeypatch.setattr(importlib.metadata, "requires", lambda name: requires[name])
    assert _closure_gaps({"app", "lib", "base"}) == [("app", "speedup")]


@pytest.mark.parametrize("name", [n for n in NAMES if INTEGRATIONS[n]["imports"]])
def test_selection_installs_the_integrations_drivers(name: str):
    selected = {p.name for p in select_requirements.select(LOCK, [name])}
    core = {p.name for p in select_requirements.select(LOCK, [])}
    for module, dists in _driver_distributions(name).items():
        assert dists & selected, (
            f"{name} imports {module} (from {sorted(dists)}), which core plus "
            f"requirements/{name}.in does not install"
        )
        assert not dists & core, f"core installs {module}, the driver of {name}"


def _cloud_distributions(cloud: str) -> dict[str, set[str]]:
    sdks = {module: _distributions(module) for module in CLOUDS[cloud]["imports"]}
    if any(not dists for dists in sdks.values()):
        message = f"cloud {cloud}: an SDK is not installed here ({sdks})"
        if os.environ.get(REQUIRE_DRIVERS_ENV):
            pytest.fail(message)
        pytest.skip(message)
    return sdks


@pytest.mark.parametrize("cloud", [c for c in CLOUDS if CLOUDS[c]["imports"]])
def test_cloud_sdks_come_from_the_clouds_file_not_core(cloud: str):
    files = select_requirements.cloud_requirements(MANIFEST)[cloud]
    selected = {p.name for p in select_requirements.select(LOCK, files)}
    core = {p.name for p in select_requirements.select(LOCK, [])}
    for module, dists in _cloud_distributions(cloud).items():
        assert dists & selected, (
            f"cloud {cloud} imports {module} (from {sorted(dists)}), which core plus "
            f"requirements/cloud-{cloud}.in does not install"
        )
        assert not dists & core, f"core installs {module}, an SDK of cloud {cloud}"


def test_core_installs_no_package_of_a_cloud_sdk():
    """A Lambda image (aws) with one integration ships no Azure or GCP SDK package: what each
    cloud's file adds to core stays out of core."""
    core = {p.name for p in select_requirements.select(LOCK, [])}
    for file in CLOUD_FILES:
        added = {p.name for p in select_requirements.select(LOCK, [file])} - core
        assert added, f"requirements/{file}.in adds nothing to core"
    for package in (
        "azure-identity",
        "google-cloud-storage",
        "grpcio",
        "msal",
        "protobuf",
    ):
        assert package not in core, package


# Optional dependencies of a driver (Requires-Dist with an `extra ==` marker) that the full lock
# installs but an integration's selection leaves out, each with why that changes nothing the agent
# does. Any other such dependency must be in the integration's requirements file: drivers import
# optional packages when present (databricks-sql-connector fetches Arrow results with pyarrow,
# clickhouse-connect parses JSON with orjson and finds the local zone with tzlocal), so leaving one
# out makes a slim agent behave differently from the full one.
OPTIONAL_NOT_NEEDED: dict[tuple[str, str], str] = {
    ("databricks-sdk", "httpx"): "dev and openai extras only",
    (
        "clickhouse-connect",
        "numpy",
    ): "query_np/query_df only; the agent uses the DB-API",
    ("clickhouse-connect", "pandas"): "query_df only; the agent uses the DB-API",
    ("clickhouse-connect", "pyarrow"): "Arrow queries only; the agent uses the DB-API",
    (
        "clickhouse-connect",
        "tzdata",
    ): "zoneinfo uses the image's system time zone database",
    ("snowflake-connector-python", "more-itertools"): "development extra",
    ("snowflake-connector-python", "numpy"): "development extra",
    (
        "snowflake-connector-python",
        "pandas",
    ): "fetch_pandas_* only, which the agent never calls",
    (
        "snowflake-connector-python",
        "pyarrow",
    ): "fetch_pandas_*/fetch_arrow_* only, never called",
    ("duckdb", "numpy"): "DataFrame/NumPy results only, which the agent never requests",
    ("duckdb", "pandas"): "DataFrame results only, which the agent never requests",
    ("duckdb", "pyarrow"): "Arrow results only, which the agent never requests",
    ("oracledb", "numpy"): "test extra",
    ("oracledb", "pandas"): "test extra",
    ("oracledb", "pyarrow"): "test extra",
    ("simple-salesforce", "pytz"): "test extra",
    (
        "snowflake-connector-python",
        "azure-identity",
    ): "workload identity federation on Azure only; the agent authenticates with a password, a "
    "key pair or OAuth",
    (
        "presto-python-client",
        "google-auth",
    ): "Google authentication only; the agent authenticates with BasicAuthentication",
}


_EXTRA_MARKER_RE = re.compile(r"\bextra\s*==")


# Optional packages a driver uses when they are importable without declaring them as an extra,
# so its metadata can't show them. Checked like the declared ones.
UNDECLARED_OPTIONAL: dict[str, dict[str, str]] = {
    "pyarrow": {
        "pandas": "to_pylist()/as_py() return pandas Timestamp/Timedelta for nanosecond "
        "timestamps, durations and times when pandas is importable; without it they return "
        "datetime or raise ValueError when the nanosecond digits are not zero",
    },
}


def _optional_dependencies(distribution: str) -> set[str]:
    """Requires-Dist names behind an `extra` marker, plus UNDECLARED_OPTIONAL. Only the
    driver's own optional dependencies: those of the packages it pulls in are not checked.
    """
    names = set(UNDECLARED_OPTIONAL.get(distribution, {}))
    for requirement in importlib.metadata.requires(distribution) or []:
        if _EXTRA_MARKER_RE.search(requirement):
            match = _SPEC_NAME_RE.match(requirement)
            assert match, requirement
            names.add(select_requirements.normalize(match.group(1)))
    return names


@pytest.mark.parametrize("name", [n for n in NAMES if INTEGRATIONS[n]["imports"]])
def test_selection_installs_what_the_full_image_gives_its_drivers(name: str):
    selected = {p.name for p in select_requirements.select(LOCK, [name])}
    drivers = set().union(*_driver_distributions(name).values())
    missing = sorted(
        (driver, package)
        for driver in drivers
        for package in _optional_dependencies(driver)
        if package in LOCKED
        and package not in selected
        and (driver, package) not in OPTIONAL_NOT_NEEDED
    )
    assert not missing, (
        f"the full image gives {name}'s driver these optional packages, a {name} selection does "
        f"not: {missing}. Add them to requirements/{name}.in, or to OPTIONAL_NOT_NEEDED with why "
        "the agent does not need them"
    )


def test_optional_not_needed_entries_are_still_relevant():
    checked, not_installed = 0, set()
    for driver, package in OPTIONAL_NOT_NEEDED:
        try:
            optional = _optional_dependencies(driver)
        except importlib.metadata.PackageNotFoundError:
            not_installed.add(driver)
            continue
        assert (
            package in optional
        ), f"{driver} no longer has {package} as an optional dependency"
        checked += 1
    if not checked:
        pytest.skip(f"none of the drivers is installed here: {sorted(not_installed)}")


def _run_setup() -> tuple[dict, dict]:
    """setup()'s keyword arguments and setup.py's globals."""
    captured: dict = {}
    fake = types.ModuleType("setuptools")
    fake.setup = lambda **kwargs: captured.update(kwargs)  # type: ignore[attr-defined]
    fake.find_packages = lambda **_: []  # type: ignore[attr-defined]
    saved = sys.modules.get("setuptools")
    sys.modules["setuptools"] = fake
    try:
        setup_globals = runpy.run_path(str(ROOT / "setup.py"), run_name="__main__")
    finally:
        if saved is None:
            sys.modules.pop("setuptools", None)
        else:
            sys.modules["setuptools"] = saved
    return captured, setup_globals


def test_setup_declares_core_and_one_extra_per_integration():
    kwargs, setup_globals = _run_setup()
    extra_only: dict[str, list[str]] = setup_globals["EXTRA_ONLY_REQUIREMENTS"]
    core = set(kwargs["install_requires"])
    assert {
        select_requirements.normalize(_SPEC_NAME_RE.match(r).group(1)) for r in core
    } == set(FILE_SPECS["core"])
    extras = kwargs["extras_require"]
    assert sorted(extras) == sorted([*EXTRA_FILES, "all"])
    for name in EXTRA_FILES:
        assert sorted(" ".join(r.split()) for r in extras[name]) == sorted(
            [
                *(line for lines in FILE_SPECS[name].values() for line in lines),
                *extra_only.get(name, []),
            ]
        )
    assert set(extras["all"]) == {r for name in EXTRA_FILES for r in extras[name]}
    assert not core & set(extras["all"])


def test_extra_only_requirements_are_never_in_the_lock():
    # Only packages pip-compile leaves out of requirements.txt belong in setup.py's
    # EXTRA_ONLY_REQUIREMENTS; anything else goes in the integration's requirements file.
    _, setup_globals = _run_setup()
    for name, reqs in setup_globals["EXTRA_ONLY_REQUIREMENTS"].items():
        assert name in NAMES, name
        for req in reqs:
            package = select_requirements.normalize(_SPEC_NAME_RE.match(req).group(1))
            assert (
                package not in LOCKED
            ), f"{package} is in the lock: list it in {name}.in"


def test_select_all_is_the_whole_lock(capsys):
    assert select_requirements.main(["all"]) == 0
    lines = [l for l in capsys.readouterr().out.splitlines() if not l.startswith("#")]
    assert lines == [p.line for p in LOCK]


def test_select_one_integration(capsys):
    assert select_requirements.main(["Snowflake"]) == 0
    out = capsys.readouterr().out
    lines = [l for l in out.splitlines() if not l.startswith("#")]
    names = {
        select_requirements.normalize(_SPEC_NAME_RE.match(l).group(1)) for l in lines
    }
    assert "MCD_INTEGRATIONS=snowflake" in out
    assert {"snowflake-connector-python", "agent-base", "flask"} <= names
    assert not names & {"psycopg2-binary", "databricks-sql-connector", "mcp", "pyarrow"}
    # Exactly the lock's lines, so the versions are the full image's.
    assert set(lines) <= {p.line for p in LOCK}


def test_select_unknown_integration_fails(capsys):
    assert select_requirements.main(["snowflake,nope"]) == 2
    assert "nope" in capsys.readouterr().err


def test_parse_lock_reads_multi_line_via():
    lock = select_requirements.parse_lock(
        "#\n# header\n#\n--index-url https://example.invalid/simple\n"
        "a==1\n    # via -r requirements/core.in\n"
        'b==2 ; python_version < "3.14"\n    # via\n    #   -r requirements/x.in\n    #   a\n'
        "c==3\n    # via b\n"
    )
    assert [(p.name, p.files, p.parents) for p in lock] == [
        ("a", {"requirements/core.in"}, set()),
        ("b", {"requirements/x.in"}, {"a"}),
        ("c", set(), {"b"}),
    ]
    assert [p.name for p in select_requirements.select(lock, [])] == ["a", "b", "c"]
    assert [p.name for p in select_requirements.select(lock[2:], [])] == []


def test_select_all_with_an_unknown_name_fails(capsys):
    assert select_requirements.main(["all,nope"]) == 2
    assert "nope" in capsys.readouterr().err


def test_parse_lock_keeps_parents_whose_name_starts_with_via():
    lock = select_requirements.parse_lock(
        "a==1\n    # via -r requirements/core.in\n"
        "b==2\n    # via\n    #   viaduct\n    #   zzz\n"
        "c==3\n    # via viaduct\n"
        "viaduct==1\n    # via a\n"
    )
    assert [(p.name, p.parents) for p in lock] == [
        ("a", set()),
        ("b", {"viaduct", "zzz"}),
        ("c", {"viaduct"}),
        ("viaduct", {"a"}),
    ]
    assert [p.name for p in select_requirements.select(lock, [])] == [
        "a",
        "b",
        "c",
        "viaduct",
    ]


def _third_party_imports(directory: Path) -> set[str]:
    """Top-level modules imported by the Python files under ``directory`` (any depth,
    function-level imports included), minus the standard library and apollo."""
    modules = set()
    for file in directory.rglob("*.py"):
        for node in ast.walk(ast.parse(file.read_text())):
            if isinstance(node, ast.Import):
                modules |= {alias.name.split(".")[0] for alias in node.names}
            elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
                modules.add(node.module.split(".")[0])
    return {m for m in modules if m not in sys.stdlib_module_names and m != "apollo"}


def test_agent_runtime_imports_are_declared_in_core():
    """apollo/agent runs in every agent, so what it imports is listed in core.in itself, not
    left to a transitive dependency of another core package."""
    distributions = importlib.metadata.packages_distributions()
    undeclared = {
        module: distributions.get(module)
        for module in _third_party_imports(ROOT / "apollo" / "agent")
        if not {select_requirements.normalize(d) for d in distributions.get(module, [])}
        & FILE_SPECS["core"].keys()
    }
    assert (
        not undeclared
    ), f"apollo/agent imports packages core.in does not list: {undeclared}"


def test_parse_lock_ignores_a_bare_comment_line():
    lock = select_requirements.parse_lock(
        "a==1\n    # via -r requirements/core.in\n    #\nb==2\n    # via a\n"
    )
    assert [(p.name, p.files, p.parents) for p in lock] == [
        ("a", {"requirements/core.in"}, set()),
        ("b", set(), {"a"}),
    ]


@pytest.mark.parametrize("package", ["boto3", "botocore"])
def test_lock_keeps_boto3_below_1_36(package: str):
    """Since agent-base v0.0.8 only the lock holds boto3 at 1.35. boto3/botocore 1.36 changed
    the default S3 request checksums, which S3-compatible storage may reject, and the unit tests
    mock boto3, so a dependency bump would pass them. YET-4263 upgrades boto3 on purpose, with
    tests against real storage, and removes or updates this test."""
    version = Requirement(LOCKED[package].line).specifier
    assert any(s.operator == "==" and s.version.startswith("1.35.") for s in version), (
        f"requirements.txt locks {LOCKED[package].line}: moving boto3/botocore to 1.36+ is a "
        "deliberate, tested change tracked in YET-4263, which removes or updates this test"
    )
