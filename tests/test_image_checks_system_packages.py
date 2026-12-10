"""System packages follow the integration selection (no Docker needed).

The manifest (apollo/integrations/integrations.toml) is the one list of what the images install
outside Python: `[system_packages.<piece>]` entries, owned by core or by the integrations whose
`system_packages` name them. These tests keep the Dockerfile and that list in step:

- every package an install step installs is listed under the piece guarding the step (or under
  a core piece when nothing guards it), and every listed package is installed;
- each guarded step reads the selection stage's output through a build-time mount, so nothing
  of it ships;
- licence acceptance (ACCEPT_EULA) happens only where the Microsoft driver is installed;
- scripts/select_integrations.py writes the pieces a selection needs.
"""

import importlib.util
import re
import sys
import tomllib
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SCRIPTS = ROOT / "scripts"
if not (SCRIPTS / "image_checks").is_dir():
    # The `tests` Docker stages copy tests/ but not scripts/ or the Dockerfile.
    pytest.skip("scripts/ is not in this checkout", allow_module_level=True)

MANIFEST = tomllib.loads(
    (ROOT / "apollo" / "integrations" / "integrations.toml").read_text()
)
PIECES: dict[str, dict] = MANIFEST["system_packages"]
CORE_PIECES: list[str] = MANIFEST["core"]["system_packages"]
OWNERS: dict[str, list[str]] = defaultdict(list)
for _name, _entry in MANIFEST["integrations"].items():
    for _piece in _entry.get("system_packages", []):
        OWNERS[_piece].append(_name)
DOCKERFILE = (ROOT / "Dockerfile").read_text()

SELECTION_FILE = "/tmp/build/system-packages"
SELECTION_MOUNT = (
    "--mount=type=bind,from=integration-selection,source=/out,target=/tmp/build"
)
GUARD_RE = re.compile(r"(?<!! )grep -qx ([A-Za-z0-9_-]+) " + re.escape(SELECTION_FILE))
CHECK_RE = re.compile(r"! grep -qx ([A-Za-z0-9_-]+) " + re.escape(SELECTION_FILE))
INSTALL_RE = re.compile(r"\b(apt-get|dnf)\b([^;&|()]*?)\binstall\b([^;&|()]*)")
# The stages that ship system packages, each with its own base image, and the stages whose
# installs they ship: lambda-builder's install is a build dependency of the lambda image.
IMAGE_STAGES = {
    "system-base": ("system-base",),
    "lambda": ("lambda-builder", "lambda"),
    "azure": ("azure",),
}


@dataclass
class Run:
    stage: str
    text: str

    @property
    def guards(self) -> list[str]:
        return GUARD_RE.findall(self.text)


def _instructions(dockerfile: str) -> list[tuple[str, str]]:
    """(stage, instruction) pairs, continuation lines joined, comment lines dropped."""
    result: list[tuple[str, str]] = []
    stage = ""
    current = ""
    for line in dockerfile.splitlines():
        stripped = line.strip()
        if stripped.startswith("#") or (not stripped and not current):
            continue
        current += " " + stripped.rstrip("\\").strip()
        if stripped.endswith("\\"):
            continue
        instruction = current.strip()
        current = ""
        match = re.match(r"FROM\s+\S+\s+AS\s+(\S+)", instruction, re.IGNORECASE)
        if match:
            stage = match.group(1)
        result.append((stage, instruction))
    return result


# oracle-pki-builder installs its own build tools (binutils for jlink); only its /opt/oracle-pki
# reaches an image, through the oracle-pki piece.
BUILD_ONLY_STAGES = {"oracle-pki-builder"}
RUNS = [
    Run(stage, text)
    for stage, text in _instructions(DOCKERFILE)
    if text.startswith("RUN ") and stage not in BUILD_ONLY_STAGES
]


def _branches(run: Run) -> tuple[str, str]:
    """A guarded RUN's (then, else) parts; an unguarded RUN is all `then`."""
    if not run.guards or "; else " not in run.text:
        return run.text, ""
    then, _, otherwise = run.text.rpartition("; else ")
    return then, otherwise


def _installs(text: str) -> list[tuple[str, str]]:
    """(manager, package) for each package ``text`` installs; upgrades in place don't count."""
    found = []
    for manager, before, after in INSTALL_RE.findall(text):
        args = (before + " " + after).split()
        if "--only-upgrade" in args:
            continue
        found += [
            ("apt" if manager == "apt-get" else "dnf", arg)
            for arg in after.split()
            if not arg.startswith("-") and arg != "fi"
        ]
    return found


def _installed_by_piece() -> dict[tuple[str, str], set[str]]:
    """(manager, package) -> the pieces whose steps install it (core pieces unguarded)."""
    installed: dict[tuple[str, str], set[str]] = defaultdict(set)
    for run in RUNS:
        then, otherwise = _branches(run)
        for item in _installs(then):
            installed[item].update(run.guards or ["<core>"])
        # The else branch runs when the piece is left out: core packages only.
        for item in _installs(otherwise):
            installed[item].add("<core>")
    return installed


def test_else_branches_install_what_the_selected_branch_installs_of_core():
    """A core package that shares a transaction with a piece is installed either way."""
    for run in RUNS:
        then, otherwise = _branches(run)
        if otherwise:
            assert set(_installs(otherwise)) <= set(_installs(then)), run.text[:120]


def test_the_parser_sees_the_install_steps():
    installs = _installed_by_piece()
    assert ("apt", "msodbcsql17") in installs
    assert ("dnf", "krb5-workstation") in installs
    assert ("apt", "git") in installs
    assert not any(pkg.startswith(("-", "$")) for _, pkg in installs)


def test_every_piece_is_defined_and_owned():
    referenced = set(CORE_PIECES) | set(OWNERS)
    assert (
        sorted(referenced - set(PIECES)) == []
    ), "system_packages names undefined pieces"
    assert (
        sorted(set(PIECES) - referenced) == []
    ), "pieces no integration and not core uses"
    assert (
        sorted(set(CORE_PIECES) & set(OWNERS)) == []
    ), "core pieces are in every image"


def test_piece_fields():
    for name, piece in PIECES.items():
        assert set(piece) <= {"apt", "dnf", "paths"}, name
        for field in ("apt", "dnf", "paths"):
            values = piece.get(field, [])
            assert isinstance(values, list) and len(values) == len(set(values)), (
                name,
                field,
            )
        for path in piece.get("paths", []):
            assert path.startswith("/"), (name, path)
    for name in CORE_PIECES:
        # Core is everywhere, so the image checks have nothing to compare its paths against.
        assert "paths" not in PIECES[name], name


def test_every_installed_package_is_listed_under_its_guard():
    problems = []
    for (manager, package), owners in _installed_by_piece().items():
        for owner in owners:
            if owner == "<core>":
                listed = [
                    p for p in CORE_PIECES if package in PIECES[p].get(manager, [])
                ]
                if not listed:
                    problems.append(
                        f"{manager} {package}: installed unconditionally, but no core piece"
                        f" ({', '.join(CORE_PIECES)}) lists it"
                    )
            elif owner not in PIECES:
                problems.append(
                    f"{manager} {package}: guarded by undefined piece {owner!r}"
                )
            elif package not in PIECES[owner].get(manager, []) and not any(
                # a core package may share its piece's transaction (one apt/dnf run either way)
                package in PIECES[p].get(manager, [])
                for p in CORE_PIECES
            ):
                problems.append(
                    f"{manager} {package}: installed for {owner}, which doesn't list it"
                )
    assert problems == []


def test_every_listed_package_is_installed_under_its_guard():
    installed = _installed_by_piece()
    problems = []
    for name, piece in PIECES.items():
        expected = "<core>" if name in CORE_PIECES else name
        for manager in ("apt", "dnf"):
            for package in piece.get(manager, []):
                if expected not in installed.get((manager, package), set()):
                    problems.append(
                        f"{name}: the Dockerfile doesn't install {manager} {package}"
                    )
    assert problems == []


def test_core_pieces_are_never_guarded():
    guarded = {g for run in RUNS for g in run.guards}
    assert sorted(guarded & set(CORE_PIECES)) == []


def test_guarded_steps_mount_the_selection():
    for run in RUNS:
        if run.guards or CHECK_RE.search(run.text):
            assert SELECTION_MOUNT in run.text, run.text[:120]
            assert len(set(run.guards)) <= 1, f"one piece per step: {run.text[:120]}"


def test_the_selection_file_never_ships():
    copies = [
        text
        for _, text in _instructions(DOCKERFILE)
        if text.startswith("COPY") and "--from=integration-selection" in text
    ]
    assert copies
    for text in copies:
        source = text.split()[-2]
        assert source in ("/out/requirements.txt", "/out/marker/"), text


def test_a_missing_selection_list_fails_the_build():
    # Guards fail open (no list = nothing installed), so every image asserts the list was read.
    assert_read = "grep -Fqx git " + SELECTION_FILE
    for image, stages in IMAGE_STAGES.items():
        assert any(
            assert_read in run.text and run.stage in stages for run in RUNS
        ), image


def test_pieces_with_paths_are_guarded_in_every_image():
    """The image checks compare these paths against the selection on every target."""
    for name, piece in PIECES.items():
        if "paths" not in piece:
            continue
        for image, stages in IMAGE_STAGES.items():
            assert any(
                name in run.guards for run in RUNS if run.stage in stages
            ), f"{name} is not installed (guarded) in the {image} image"


def test_oracle_pki_is_copied_only_when_selected():
    copies = [run for run in RUNS if "from=oracle-pki-builder" in run.text]
    assert {run.stage for run in copies} == {"system-base", "lambda", "azure"}
    for run in copies:
        assert run.guards == ["oracle-pki"], run.text[:120]
    # A COPY can't be skipped; the runtime stages copy it with a guarded RUN instead.
    for stage, text in _instructions(DOCKERFILE):
        if text.startswith("COPY") and "oracle-pki-builder" in text:
            assert stage == "oracle-pki", text


def test_licence_acceptance_only_with_the_microsoft_driver():
    accepting = [run for run in RUNS if "ACCEPT_EULA" in run.text]
    assert {run.stage for run in accepting} == {"system-base", "lambda", "azure"}
    for run in accepting:
        assert run.guards == ["msodbcsql17"], run.text[:120]
    assert "ENV ACCEPT_EULA" not in DOCKERFILE
    assert not re.search(r"^ARG ACCEPT_EULA", DOCKERFILE, re.MULTILINE)


def _select_module():
    sys.path.insert(0, str(SCRIPTS))
    spec = importlib.util.spec_from_file_location(
        "select_integrations_sp", SCRIPTS / "select_integrations.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_selection_writes_the_pieces_it_needs(tmp_path):
    select = _select_module()
    select.write_outputs(
        ["snowflake"], ROOT / "requirements.txt", tmp_path / "s", MANIFEST
    )
    assert (tmp_path / "s" / "system-packages").read_text() == "curl\ngit\n"
    select.write_outputs(
        ["oracle", "sql-server"], ROOT / "requirements.txt", tmp_path / "o", MANIFEST
    )
    assert (tmp_path / "o" / "system-packages").read_text().split() == [
        "curl",
        "git",
        "kerberos",
        "msodbcsql17",
        "oracle-instant-client",
        "oracle-pki",
    ]
    select.write_outputs(None, ROOT / "requirements.txt", tmp_path / "a", MANIFEST)
    assert (tmp_path / "a" / "system-packages").read_text().split() == sorted(PIECES)


def test_selection_rejects_an_undefined_piece():
    select = _select_module()
    broken = {
        "core": {"system_packages": ["git"]},
        "integrations": {"x": {"system_packages": ["nope"]}},
        "system_packages": {"git": {}},
    }
    with pytest.raises(select.SelectionError, match="nope"):
        select.system_packages(broken, ["x"])
    assert select.system_packages(broken, []) == ["git"]


def test_a_broken_manifest_writes_nothing(tmp_path):
    select = _select_module()
    broken = {
        "core": {"system_packages": ["git"]},
        "integrations": {"x": {"system_packages": ["nope"]}},
        "system_packages": {"git": {}},
    }
    with pytest.raises(select.SelectionError):
        select.write_outputs(None, ROOT / "requirements.txt", tmp_path / "out", broken)
    assert not (tmp_path / "out").exists()


# -- check_image.py: the `system` check --------------------------------------------------------


def _check_image():
    spec = importlib.util.spec_from_file_location(
        "image_checks_sp_check_image", SCRIPTS / "image_checks" / "check_image.py"
    )
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


check_image = _check_image()


def _system_info(selection, present):
    """build-info for an image whose `present` pieces' paths exist."""
    return {
        "selection": selection,
        "integrations": {
            n: e.get("imports", []) for n, e in MANIFEST["integrations"].items()
        },
        "marker": {"exists": False},
        "system": {
            "core": CORE_PIECES,
            "owners": {
                n: e.get("system_packages", [])
                for n, e in MANIFEST["integrations"].items()
            },
            "paths": {
                piece: {path: piece in present for path in entry.get("paths", [])}
                for piece, entry in PIECES.items()
            },
        },
    }


class FakeChecker(check_image.Checker):
    def __init__(self, info):
        super().__init__("lambda", "apollo-check:lambda", None)
        self.info = info

    def probe(self, request, timeout=600):
        assert request["mode"] == "build-info"
        return self.info, "raw output"


ALL_PIECES = set(PIECES)
ORACLE = {"oracle-instant-client", "oracle-pki"}
SQL_SERVER = {"msodbcsql17", "kerberos"}


@pytest.mark.parametrize(
    "selection, present, failures",
    [
        ("all", ALL_PIECES, []),
        (None, ALL_PIECES, []),
        ("snowflake", set(), []),
        ("hive,snowflake", set(), []),
        ("oracle", ORACLE, []),
        ("oracle,sql-server", ORACLE | SQL_SERVER, []),
        (
            "all",
            ALL_PIECES - {"kerberos"},
            ["/usr/bin/kinit (kerberos) missing (full image)"],
        ),
        (
            "snowflake",
            {"msodbcsql17"},
            [
                "/opt/microsoft/msodbcsql17 (msodbcsql17) found although"
                " MCD_INTEGRATIONS=snowflake leaves out sql-server"
            ],
        ),
        (
            "oracle",
            {"oracle-instant-client"},
            [
                "/opt/oracle-pki/jre/bin/java (oracle-pki) missing (MCD_INTEGRATIONS=oracle)",
                "/opt/oracle-pki/lib/oraclepki.jar (oracle-pki) missing"
                " (MCD_INTEGRATIONS=oracle)",
            ],
        ),
    ],
)
def test_check_system(selection, present, failures, capsys):
    checker = FakeChecker(_system_info(selection, present))
    checker.check_system()
    assert [f.headline for f in checker.report.failures] == [
        f"{f} in the lambda image" for f in failures
    ]
    if not failures:
        assert "ok:" in capsys.readouterr().out


def test_check_system_skips_images_from_before_system_packages(capsys):
    info = _system_info("snowflake", set())
    del info["system"]
    checker = FakeChecker(info)
    checker.check_system()
    assert checker.report.failures == []
    assert "skip: system packages" in capsys.readouterr().out


def test_probes_cover_the_system_packages_with_programs():
    assert check_image.PROBE_OWNERS["Kerberos kinit"] == "sql-server"
    assert check_image.PROBE_OWNERS["Oracle orapki wallet"] == "oracle"
    assert "system" in check_image.ALL_CHECKS


def test_build_info_reports_the_system_paths(tmp_path, monkeypatch):
    spec = importlib.util.spec_from_file_location(
        "image_checks_sp_in_image", SCRIPTS / "image_checks" / "in_image.py"
    )
    in_image = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(in_image)
    there = tmp_path / "there"
    there.write_text("")
    manifest = tmp_path / "apollo" / "integrations" / "integrations.toml"
    manifest.parent.mkdir(parents=True)
    manifest.write_text(
        '[core]\nconnection_types = []\nsystem_packages = ["a"]\n'
        '[integrations.x]\nconnection_types = ["x"]\nsystem_packages = ["b"]\n'
        f'[system_packages.a]\npaths = ["{there}"]\n'
        f'[system_packages.b]\npaths = ["{tmp_path / "gone"}"]\n'
    )
    monkeypatch.chdir(tmp_path)
    info = in_image.run_build_info({})
    assert info["system"] == {
        "core": ["a"],
        "owners": {"x": ["b"]},
        "paths": {"a": {str(there): True}, "b": {str(tmp_path / "gone"): False}},
    }
