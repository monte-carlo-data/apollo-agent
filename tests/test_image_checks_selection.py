"""MCD_INTEGRATIONS in the image build and the image checks (no Docker needed).

- scripts/select_integrations.py: validates the build argument and writes the requirements and
  the custom build marker the Dockerfile copies;
- the Dockerfile wires both into every shipped stage;
- check_image.py / in_image.py check an image against its own selection.
"""

import importlib.util
import json
import os
import re
import shutil
import subprocess
import sys
import tomllib
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SCRIPTS = ROOT / "scripts"
if not (SCRIPTS / "image_checks").is_dir():
    # The `tests` Docker stages copy tests/ but not scripts/; run-linter runs these.
    pytest.skip("scripts/ is not in this checkout", allow_module_level=True)

SELECT_SCRIPT = SCRIPTS / "select_integrations.py"
LOCK = ROOT / "requirements.txt"
MANIFEST = tomllib.loads(
    (ROOT / "apollo" / "integrations" / "integrations.toml").read_text()
)
INTEGRATIONS = {
    name: entry["imports"] for name, entry in MANIFEST["integrations"].items()
}
DOCKERFILE = (ROOT / "Dockerfile").read_text()


def _load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


sys.path.insert(0, str(SCRIPTS))  # select_integrations imports select_requirements
select_integrations = _load("select_integrations", SELECT_SCRIPT)
check_image = _load(
    "image_checks_sel_check_image", SCRIPTS / "image_checks" / "check_image.py"
)
in_image = _load("image_checks_sel_in_image", SCRIPTS / "image_checks" / "in_image.py")
KNOWN = list(INTEGRATIONS)


def _run_select(tmp_path, selection, *extra):
    return subprocess.run(
        [
            sys.executable,
            str(SELECT_SCRIPT),
            selection,
            "--out",
            str(tmp_path / "out"),
            *extra,
        ],
        capture_output=True,
        text=True,
        timeout=60,
    )


# -- select_integrations.py --------------------------------------------------------------


@pytest.mark.parametrize(
    "value, expected",
    [
        ("all", None),
        (" ALL ", None),
        ("all,all", None),
        ("snowflake", ["snowflake"]),
        (" Snowflake , postgres,snowflake", ["postgres", "snowflake"]),
        ("sql-server,bigquery", ["bigquery", "sql-server"]),
    ],
)
def test_canonical_selection(value, expected):
    assert select_integrations.canonical_selection(value, KNOWN) == expected


@pytest.mark.parametrize(
    "value, message",
    [
        ("", "is empty"),
        (" , ", "is empty"),
        ("snowflak", "unknown integration(s): snowflak"),
        ("core", "unknown integration(s): core"),
        ("snowflake,all", "cannot be combined"),
    ],
)
def test_canonical_selection_rejects(value, message):
    with pytest.raises(select_integrations.SelectionError, match=re.escape(message)):
        select_integrations.canonical_selection(value, KNOWN)


def test_all_copies_the_lock_byte_for_byte_and_writes_no_marker(tmp_path):
    proc = _run_select(tmp_path, "all")
    assert proc.returncode == 0, proc.stderr
    out = tmp_path / "out"
    assert (out / "requirements.txt").read_bytes() == LOCK.read_bytes()
    assert (out / "marker").is_dir() and not any((out / "marker").iterdir())
    assert (out / "selection").read_text() == "all\n"


def test_selection_writes_the_locked_subset_and_the_marker(tmp_path):
    proc = _run_select(tmp_path, "Snowflake, postgres")
    assert proc.returncode == 0, proc.stderr
    assert proc.stdout.strip() == "MCD_INTEGRATIONS=postgres,snowflake"
    out = tmp_path / "out"
    assert (out / "marker" / "custom_build").read_text() == "postgres,snowflake\n"
    assert [p.name for p in (out / "marker").iterdir()] == ["custom_build"]
    lines = [
        line
        for line in (out / "requirements.txt").read_text().splitlines()
        if line and not line.startswith("#")
    ]
    lock_lines = set(LOCK.read_text().splitlines())
    assert lines and all(
        line in lock_lines for line in lines
    )  # pinned, never re-resolved
    names = {
        select_integrations.select_requirements.normalize(re.split(r"[=<>\[ ;]", l)[0])
        for l in lines
    }
    assert {"snowflake-connector-python", "psycopg2-binary"} <= names
    assert "oracledb" not in names and "pyodbc" not in names


@pytest.mark.parametrize("value", ["", "nope", "snowflake,all"])
def test_invalid_selection_fails_with_one_readable_line(tmp_path, value):
    proc = _run_select(tmp_path, value)
    assert proc.returncode == 2
    assert proc.stderr.startswith("select_integrations: MCD_INTEGRATIONS")
    assert len(proc.stderr.strip().splitlines()) == 1
    assert not (tmp_path / "out").exists()


# A custom build must report a real version and build: Monte Carlo decides what an agent supports
# from its build number, and the Dockerfile's defaults (local, 0) read as the oldest agent.
@pytest.mark.parametrize(
    "code_version, build_number",
    [
        ("local", "0"),
        ("1.15.9", "0"),
        ("local", "4321"),
        ("1.15.9", ""),
        ("1.15.9", "v12"),
        # the published image prints "<version>,<build>": pasted whole, the agent can't read it
        ("1.15.9,4339", "4339"),
        ("1.15.9 ", "4339"),
        ("v1.15.9", "4339"),  # the git tag, not the version
    ],
)
def test_custom_build_without_a_release_version_fails(
    tmp_path, code_version, build_number
):
    proc = _run_select(
        tmp_path,
        "snowflake",
        "--code-version",
        code_version,
        "--build-number",
        build_number,
    )
    assert proc.returncode == 2
    assert proc.stderr.startswith("select_integrations: MCD_INTEGRATIONS")
    assert len(proc.stderr.strip().splitlines()) == 1
    for word in ("code_version", "build_number", "docs/custom-images.md"):
        assert word in proc.stderr
    assert not (tmp_path / "out").exists()


@pytest.mark.parametrize(
    "selection, code_version, build_number",
    [("snowflake", "1.15.9", "4321"), ("all", "local", "0")],
)
def test_custom_build_with_a_release_version_and_full_build_with_defaults_pass(
    tmp_path, selection, code_version, build_number
):
    proc = _run_select(
        tmp_path,
        selection,
        "--code-version",
        code_version,
        "--build-number",
        build_number,
    )
    assert proc.returncode == 0, proc.stderr


# -- Dockerfile ------------------------------------------------------------------------------


# -- clouds (MCD_CLOUD, requirements/cloud-<name>.in) ---------------------------------------

_TARGET_CLOUDS = ("aws", "gcp", "azure")


def _cloud_lines(out, target):
    text = (out / "clouds" / target / "requirements.txt").read_text()
    return [line for line in text.splitlines() if line and not line.startswith("#")]


def _cloud_names(out, target):
    return {
        select_integrations.select_requirements.normalize(re.split(r"[=<>\[ ;]", l)[0])
        for l in _cloud_lines(out, target)
    }


def _cloud_marker(out, target):
    marker = out / "clouds" / target / "marker" / "custom_build_cloud"
    return marker.read_text() if marker.exists() else None


def test_all_installs_no_cloud_and_writes_no_cloud_marker(tmp_path):
    proc = _run_select(tmp_path, "all")
    assert proc.returncode == 0, proc.stderr
    out = tmp_path / "out"
    for target in (*_TARGET_CLOUDS, "proxied"):
        assert _cloud_lines(out, target) == [], target
        assert not any((out / "clouds" / target / "marker").iterdir()), target
        assert not (out / "clouds" / target / "missing").exists(), target


def test_selection_adds_only_its_clouds_sdks(tmp_path):
    proc = _run_select(tmp_path, "snowflake")
    assert proc.returncode == 0, proc.stderr
    out = tmp_path / "out"
    base = (out / "requirements.txt").read_text()
    assert "azure" not in base and "google" not in base and "grpcio" not in base
    assert _cloud_lines(out, "aws") == []  # boto3 is core
    gcp, azure = _cloud_names(out, "gcp"), _cloud_names(out, "azure")
    assert {"google-cloud-secret-manager", "google-cloud-storage", "grpcio"} <= gcp
    assert {
        "azure-identity",
        "azure-keyvault-secrets",
        "azure-storage-blob",
        "msal",
    } <= azure
    assert not any(n.startswith("azure") or n == "msal" for n in gcp)
    assert not any(n.startswith(("google", "grpc")) for n in azure)
    lock_lines = set(LOCK.read_text().splitlines())
    for target in _TARGET_CLOUDS:
        assert all(line in lock_lines for line in _cloud_lines(out, target))
        assert _cloud_marker(out, target) == f"{target}\n"


def test_cloud_packages_an_integration_already_installs_are_not_repeated(tmp_path):
    proc = _run_select(tmp_path, "bigquery")
    assert proc.returncode == 0, proc.stderr
    out = tmp_path / "out"
    base = (out / "requirements.txt").read_text()
    assert "\ngoogle-auth==" in base  # BigQuery keeps its Google libraries on any cloud
    gcp = _cloud_names(out, "gcp")
    assert "google-cloud-storage" in gcp and "google-auth" not in gcp


def test_proxied_selection_needs_a_cloud(tmp_path):
    proc = _run_select(tmp_path, "snowflake")
    assert proc.returncode == 0, proc.stderr
    proxied = tmp_path / "out" / "clouds" / "proxied"
    assert "--build-arg MCD_CLOUD=" in (proxied / "missing").read_text()
    assert _cloud_marker(tmp_path / "out", "proxied") is None


@pytest.mark.parametrize("cloud", [*_TARGET_CLOUDS, "none", " GCP "])
def test_proxied_gets_the_cloud_it_names(tmp_path, cloud):
    proc = _run_select(tmp_path, "snowflake", "--cloud", cloud)
    assert proc.returncode == 0, proc.stderr
    out = tmp_path / "out"
    expected = cloud.strip().lower()
    assert not (out / "clouds" / "proxied" / "missing").exists()
    assert _cloud_marker(out, "proxied") == f"{expected}\n"
    same = _cloud_lines(out, expected) if expected != "none" else []
    assert _cloud_lines(out, "proxied") == same


@pytest.mark.parametrize(
    "selection, cloud, message",
    [
        (
            "snowflake",
            "gcs",
            "MCD_CLOUD='gcs': unknown cloud. Known: aws, gcp, azure, none",
        ),
        (
            "all",
            "aws",
            "MCD_CLOUD='aws' with MCD_INTEGRATIONS=all: a full image has every cloud",
        ),
    ],
)
def test_invalid_cloud_fails_with_one_readable_line(
    tmp_path, selection, cloud, message
):
    proc = _run_select(tmp_path, selection, "--cloud", cloud)
    assert proc.returncode == 2
    assert proc.stderr.startswith(f"select_integrations: {message}"), proc.stderr
    assert not (tmp_path / "out").exists()


def test_selection_stage_passes_the_cloud():
    preamble = DOCKERFILE.split("\nFROM ", 1)[0]
    assert re.search(r'^ARG MCD_CLOUD=""$', preamble, flags=re.M)
    stage = _stages()["integration-selection"]
    assert re.search(r"^ARG MCD_CLOUD$", stage, flags=re.M)
    assert '--cloud "$MCD_CLOUD"' in stage


@pytest.mark.parametrize(
    "install_stage, marker_stage, target, agent_dir",
    [
        ("proxied", "proxied", "proxied", "./apollo/agent/"),
        ("aws_proxied", "aws_proxied", "aws", "./apollo/agent/"),
        ("cloudrun", "cloudrun", "gcp", "./apollo/agent/"),
        ("lambda-builder", "lambda", "aws", '"${LAMBDA_TASK_ROOT}/apollo/agent/"'),
        ("azure", "azure", "azure", "/home/site/wwwroot/apollo/agent/"),
    ],
)
def test_every_target_installs_and_marks_its_cloud(
    install_stage, marker_stage, target, agent_dir
):
    stages = _stages()
    mount = (
        "--mount=type=bind,from=integration-selection,"
        f"source=/out/clouds/{target},target=/tmp/build/cloud"
    )
    assert mount in stages[install_stage]
    assert "-r /tmp/build/cloud/requirements.txt" in stages[install_stage]
    marker = (
        "COPY --from=integration-selection --chown=mcdagent:mcdagent "
        f"/out/clouds/{target}/marker/ {agent_dir}"
    )
    assert marker in stages[marker_stage]
    if target == "proxied":
        assert "if [ -e /tmp/build/cloud/missing ]" in stages[install_stage]
    else:
        # MCD_CLOUD is for the proxied target only
        assert re.search(r"^ARG MCD_CLOUD$", stages[install_stage], flags=re.M)
        assert (
            'if [ -n "$MCD_CLOUD" ]; then echo "MCD_CLOUD is for the proxied target'
            in (stages[install_stage])
        )


def _stages():
    """{stage name: body} of the Dockerfile."""
    parts = re.split(r"^FROM .* AS (\S+)\s*$", DOCKERFILE, flags=re.M)
    return dict(zip(parts[1::2], parts[2::2]))


def test_generic_is_an_alias_stage_of_proxied():
    # `docker build --target generic` (the old name) must build the proxied image unchanged:
    # a stage with no instruction of its own.
    stages = _stages()
    assert "apollo.interfaces.generic.main:app" in stages["proxied"]
    assert re.search(r"^FROM proxied AS generic\s*$", DOCKERFILE, flags=re.M)
    body = [
        line
        for line in stages["generic"].splitlines()
        if line.strip() and not line.lstrip().startswith("#")
    ]
    assert body == []


def test_default_is_all_and_the_selection_stage_validates_it():
    preamble = DOCKERFILE.split("\nFROM ", 1)[0]
    assert re.search(r"^ARG MCD_INTEGRATIONS=all$", preamble, flags=re.M)
    stage = _stages()["integration-selection"]
    assert re.search(r"^ARG MCD_INTEGRATIONS$", stage, flags=re.M)
    assert 'select_integrations.py "$MCD_INTEGRATIONS" --out /out' in stage
    # the version every target writes is checked here, once, for a selection
    assert re.search(r'^ARG code_version="local"$', stage, flags=re.M)
    assert re.search(r'^ARG build_number="0"$', stage, flags=re.M)
    assert '--code-version "$code_version" --build-number "$build_number"' in stage


@pytest.mark.parametrize(
    "stage, agent_dir",
    [
        ("base", "./apollo/agent/"),
        ("lambda", '"${LAMBDA_TASK_ROOT}/apollo/agent/"'),
        ("azure", "/home/site/wwwroot/apollo/agent/"),
    ],
)
def test_every_shipped_stage_gets_the_marker_and_the_env(stage, agent_dir):
    body = _stages()[stage]
    marker = (
        "COPY --from=integration-selection --chown=mcdagent:mcdagent /out/marker/ "
        + agent_dir
    )
    assert marker in body
    # after the sources, so the marker lands next to apollo/agent/version
    assert body.index(marker) > body.index("COPY --chown=mcdagent:mcdagent apollo")
    env = re.search(r"^ENV MCD_INTEGRATIONS=\$MCD_INTEGRATIONS$", body, flags=re.M)
    arg = re.search(r"^ARG MCD_INTEGRATIONS$", body, flags=re.M)
    assert env and arg and arg.start() < env.start()


@pytest.mark.parametrize("stage", ["base", "azure"])
def test_teradata_trim_still_asserts_the_driver_in_full_images(stage):
    body = _stages()[stage]
    # SUBSET is empty for the full lock (canonical: --build-arg MCD_INTEGRATIONS=ALL is full too)
    assert 'if [ -d "$TD" ] || [ -z "$SUBSET" ]; then' in body
    assert "test -f $TD/teradatasql.so" in body
    assert body.index("SUBSET=1") < body.index("TD=")


def test_images_install_the_selection_stage_requirements_only():
    stages = _stages()
    for name in ("base", "lambda-builder", "azure"):
        assert "COPY --from=integration-selection" in stages[name]
        assert "/out/requirements.txt" in stages[name]
    for name, body in stages.items():
        if name != "integration-selection":
            assert not re.search(
                r"^COPY (--chown=\S+ )?requirements\.txt", body, flags=re.M
            ), name


def test_dockerignore_keeps_a_local_marker_out_of_images():
    lines = (ROOT / ".dockerignore").read_text().splitlines()
    assert "apollo/agent/custom_build" in lines


# -- check_image.py ----------------------------------------------------------------------


def test_probe_owners_cover_every_probe_and_name_manifest_integrations():
    assert set(check_image.PROBE_OWNERS) == set(check_image.PROBES)
    assert set(check_image.PROBE_OWNERS.values()) <= set(INTEGRATIONS)


def test_marker_path_is_the_agents():
    assert check_image.MARKER_PATH == "apollo/agent/custom_build"
    assert in_image.MARKER_PATH == os.path.join("apollo", "agent", "custom_build")


@pytest.mark.parametrize(
    "value, expected",
    [
        (None, None),
        ("all", None),
        (" All ", None),
        ("snowflake", ["snowflake"]),
        ("snowflake, Postgres", ["postgres", "snowflake"]),
    ],
)
def test_parse_selection(value, expected):
    assert check_image.parse_selection(value, KNOWN) == expected


@pytest.mark.parametrize(
    "value, known, message",
    [
        ("", KNOWN, "empty"),
        ("nope", KNOWN, "nope"),
        ("all,snowflake", KNOWN, "combines"),
        ("snowflake", None, "no integration manifest"),
    ],
)
def test_parse_selection_rejects(value, known, message):
    with pytest.raises(ValueError, match=message):
        check_image.parse_selection(value, known)


def test_full_plan_is_the_pre_selection_check():
    entry = check_image.TARGETS["lambda"].entry_modules
    for selection, integrations in ((None, INTEGRATIONS), (None, None), (["x"], None)):
        plan = check_image.import_plan(selection, integrations, entry)
        assert plan.modules == list(check_image.NATIVE_MODULES) + list(entry)
        assert plan.probes == list(check_image.PROBES)
        assert not plan.if_installed and not plan.absent


def test_selection_plan():
    entry = check_image.TARGETS["lambda"].entry_modules
    plan = check_image.import_plan(["oracle", "snowflake"], INTEGRATIONS, entry)
    assert plan.modules[: len(check_image.CORE_NATIVE_MODULES)] == list(
        check_image.CORE_NATIVE_MODULES
    )
    assert {"snowflake.connector", "oracledb", *entry} <= set(plan.modules)
    assert plan.probes == ["oracledb thick mode", "Oracle orapki wallet"]
    assert plan.absent["pyodbc"] == "sql-server"
    assert plan.absent["psycopg2"] == "postgres"
    assert not set(plan.absent) & set(plan.modules)
    assert not set(plan.if_installed) & (set(plan.absent) | set(plan.modules))
    # every native module is checked one way or another
    assert set(check_image.NATIVE_MODULES) <= (
        set(plan.modules) | set(plan.if_installed) | set(plan.absent)
    )


class FakeChecker(check_image.Checker):
    """Answers build-info with ``info`` and imports with ``imports``."""

    def __init__(self, info, imports=None, target="lambda"):
        super().__init__(target, f"apollo-check:{target}", "1.2.3,45")
        self.info = info
        self.imports = imports
        self.requests = []

    def probe(self, request, timeout=600):
        self.requests.append(request)
        if request["mode"] == "build-info":
            return self.info, "raw output"
        return self.imports, "raw output"


def _info(selection, marker=None):
    return {
        "selection": selection,
        "integrations": INTEGRATIONS,
        "marker": marker or {"exists": False},
    }


@pytest.mark.parametrize(
    "info, failure",
    [
        (_info(None), None),
        (_info("all"), None),
        (_info("snowflake", {"exists": True, "content": "snowflake\n"}), None),
        (
            _info(
                "postgres,snowflake",
                {"exists": True, "content": "postgres,snowflake\n"},
            ),
            None,
        ),
        (
            _info("all", {"exists": True, "content": "snowflake\n"}),
            "found in a full image",
        ),
        (_info(None, {"exists": True, "content": ""}), "found in a full image"),
        (_info("snowflake"), "missing"),
        (
            _info("snowflake", {"exists": True, "error": "PermissionError"}),
            "not readable",
        ),
        (
            _info("snowflake", {"exists": True, "content": "postgres\n"}),
            "does not match",
        ),
        (_info("snowflak"), "selection is not valid"),
    ],
)
def test_check_selection(info, failure, capsys):
    checker = FakeChecker(info)
    checker.check_selection()
    headlines = [f.headline for f in checker.report.failures]
    if failure is None:
        assert not headlines
        assert "ok:" in capsys.readouterr().out
    else:
        assert len(headlines) == 1 and failure in headlines[0], headlines


@pytest.mark.parametrize(
    "selection, found, failure",
    [
        ("snowflake", "local,0", "custom build reports"),
        ("snowflake", "1.15.9,0", "custom build reports"),
        ("snowflake", "v1.15.9,4321", "custom build reports"),
        ("snowflake", "1.15.9,4321", None),
        ("all", "local,0", None),
    ],
)
@pytest.mark.parametrize("expected", [None, "same"])
def test_check_version_of_a_custom_build(
    monkeypatch, selection, found, failure, expected
):
    def fake_docker(*args, timeout=600, check=True):
        return subprocess.CompletedProcess(args, 0, found + "\n", "")

    monkeypatch.setattr(check_image, "docker", fake_docker)
    checker = FakeChecker(_info(selection))
    # None: a customer's image, nothing to compare; "same": an expected value it matches
    checker.expected_version = found if expected else None
    checker.check_version()
    headlines = [f.headline for f in checker.report.failures]
    if failure is None:
        assert not headlines
    else:
        assert len(headlines) == 1 and failure in headlines[0], headlines
        assert "build_number" in checker.report.failures[0].detail


def test_check_version_compares_even_when_the_selection_cannot_be_read(monkeypatch):
    def fake_docker(*args, timeout=600, check=True):
        return subprocess.CompletedProcess(args, 0, "1.2.3,45\n", "")

    monkeypatch.setattr(check_image, "docker", fake_docker)
    checker = FakeChecker(None)  # build-info unreadable: the selection check reports it
    checker.check_version()
    assert checker.report.failures == []


def test_unreadable_selection_without_expected_version_adds_no_failure(monkeypatch):
    monkeypatch.setattr(
        check_image, "docker", lambda *a, **k: pytest.fail("no version read expected")
    )
    checker = FakeChecker(None)  # the selection check reports the unreadable build-info
    checker.expected_version = None
    checker.check_version()
    assert checker.report.failures == []


def test_build_info_is_read_once():
    checker = FakeChecker(_info("all"), {"imports": [], "probes": []})
    checker.check_selection()
    checker.check_imports()
    assert [r["mode"] for r in checker.requests] == ["build-info", "imports"]


def test_build_info_that_cannot_be_read_fails_the_check():
    checker = FakeChecker(None)
    report = checker.run(["selection"])
    assert report.failures[0].headline.startswith("selection check could not run")
    assert "integration selection" in report.failures[0].detail
    assert "raw output" in report.failures[0].detail


def test_full_image_import_request_is_unchanged():
    checker = FakeChecker(_info("all"), {"imports": [], "probes": []})
    checker.check_imports()
    request = checker.requests[-1]
    assert set(request) == {"mode", "modules", "probes"}
    assert request["modules"][: len(check_image.NATIVE_MODULES)] == list(
        check_image.NATIVE_MODULES
    )


def test_selection_import_failures(capsys):
    imports = {
        "imports": [
            {"name": "snowflake.connector", "ok": True},
            {"name": "pyarrow", "ok": True, "skipped": True},
            {"name": "lz4.frame", "ok": False, "error": "ImportError: liblz4"},
        ],
        "probes": [],
        "absent": [
            {"name": "psycopg2", "ok": True},
            {
                "name": "pyodbc",
                "ok": False,
                "error": "installed at /var/task/pyodbc.so",
            },
        ],
    }
    checker = FakeChecker(
        _info("snowflake", {"exists": True, "content": "snowflake"}), imports
    )
    checker.check_imports()
    headlines = [f.headline for f in checker.report.failures]
    assert headlines == [
        "lz4.frame import failed in the lambda image",
        "pyodbc (sql-server) is not absent although MCD_INTEGRATIONS=snowflake leaves"
        " sql-server out in the lambda image",
    ]
    request = checker.requests[-1]
    assert "pyodbc" in request["absent"] and "snowflake.connector" in request["modules"]
    assert request["probes"] == []
    out = capsys.readouterr().out
    assert "1/2 imports and probes (1 not shipped)" in out


# -- clouds -------------------------------------------------------------------------------

CLOUDS = {
    name: list(cloud.get("imports", []))
    for name, cloud in tomllib.loads(
        (ROOT / "apollo" / "integrations" / "integrations.toml").read_text()
    )["clouds"].items()
}


def _cloud_info(selection, cloud=None, marker=None):
    info = _info(selection, marker)
    info["clouds"] = CLOUDS
    info["cloud_marker"] = (
        {"exists": True, "content": f"{cloud}\n"} if cloud else {"exists": False}
    )
    return info


_SNOWFLAKE = {"exists": True, "content": "snowflake\n"}


@pytest.mark.parametrize(
    "target, info, failure",
    [
        ("lambda", _cloud_info("all"), None),
        ("lambda", _cloud_info("snowflake", "aws", _SNOWFLAKE), None),
        ("cloudrun", _cloud_info("snowflake", "gcp", _SNOWFLAKE), None),
        ("azure", _cloud_info("snowflake", "azure", _SNOWFLAKE), None),
        ("aws_proxied", _cloud_info("snowflake", "aws", _SNOWFLAKE), None),
        ("proxied", _cloud_info("snowflake", "none", _SNOWFLAKE), None),
        ("proxied", _cloud_info("snowflake", "gcp", _SNOWFLAKE), None),
        (
            "lambda",
            _cloud_info("all", "aws"),
            "cloud marker apollo/agent/custom_build_cloud found in a full image",
        ),
        (
            "lambda",
            _cloud_info("snowflake", None, _SNOWFLAKE),
            "cloud marker apollo/agent/custom_build_cloud missing",
        ),
        (
            "lambda",
            _cloud_info("snowflake", "gcp", _SNOWFLAKE),
            "does not match the lambda target",
        ),
        (
            "proxied",
            _cloud_info("snowflake", "mars", _SNOWFLAKE),
            "names an unknown cloud",
        ),
    ],
)
def test_check_cloud_marker(target, info, failure, capsys):
    checker = FakeChecker(info, target=target)
    checker.check_selection()
    headlines = [f.headline for f in checker.report.failures]
    if failure is None:
        assert headlines == []
    else:
        assert len(headlines) == 1 and failure in headlines[0], headlines


def test_cloud_marker_is_not_checked_on_an_image_from_before_the_split():
    checker = FakeChecker(_info("snowflake", _SNOWFLAKE))
    checker.check_selection()
    assert checker.report.failures == []


def test_full_plan_imports_every_cloud():
    plan = check_image.import_plan(None, INTEGRATIONS, ("handler",), CLOUDS, None)
    for modules in CLOUDS.values():
        assert set(modules) <= set(plan.modules)
    assert plan.absent == {}


def test_cloud_plan():
    plan = check_image.import_plan(
        ["snowflake"], INTEGRATIONS, ("handler",), CLOUDS, "aws"
    )
    assert plan.absent["azure.keyvault.secrets"] == "cloud-azure"
    assert plan.absent["google.cloud.storage"] == "cloud-gcp"
    plan = check_image.import_plan(
        ["snowflake"], INTEGRATIONS, ("handler",), CLOUDS, "gcp"
    )
    assert "google.cloud.storage" in plan.modules
    assert "google.cloud.storage" not in plan.absent
    assert plan.absent["azure.identity"] == "cloud-azure"
    plan = check_image.import_plan(
        ["snowflake"], INTEGRATIONS, ("handler",), CLOUDS, "none"
    )
    assert {m for ms in CLOUDS.values() for m in ms} <= set(plan.absent)


def test_cloud_requirements():
    assert check_image.cloud_requirements("gcp", CLOUDS) == ["cloud-gcp"]
    assert check_image.cloud_requirements("aws", CLOUDS) == []
    assert check_image.cloud_requirements("none", CLOUDS) == []
    assert check_image.cloud_requirements(None, CLOUDS) == []


def test_another_clouds_sdk_in_a_slim_image_fails(capsys):
    imports = {
        "imports": [{"name": "snowflake.connector", "ok": True}],
        "probes": [],
        "absent": [
            {
                "name": "azure.identity",
                "ok": False,
                "error": "installed at /var/task/azure/identity",
                "providers": ["azure-identity"],
            },
            {"name": "google.cloud.storage", "ok": True},
        ],
    }
    checker = FakeChecker(_cloud_info("snowflake", "aws", _SNOWFLAKE), imports)
    checker.check_imports()
    headlines = [f.headline for f in checker.report.failures]
    assert headlines == [
        "azure.identity (cloud-azure) is not absent although the image is built for cloud"
        " aws (MCD_INTEGRATIONS=snowflake) in the lambda image",
    ]
    request = checker.requests[-1]
    assert "azure.identity" in request["absent"]
    assert "google.cloud.secretmanager_v1" in request["absent"]


def test_a_cloud_library_an_integration_ships_is_not_a_failure(capsys):
    # BigQuery keeps its Google libraries on any cloud: google-auth, not a cloud SDK module,
    # but the check judges shipped modules by the selection's packages plus its cloud's.
    checker = FakeChecker(
        _cloud_info("snowflake", "gcp", _SNOWFLAKE),
        {
            "imports": [{"name": "google.cloud.storage", "ok": True}],
            "probes": [],
            "absent": [
                {
                    "name": "azure.identity",
                    "ok": False,
                    "error": "installed",
                    "providers": ["azure-identity"],
                }
            ],
        },
        target="cloudrun",
    )
    shipped = check_image.selection_packages(["snowflake", "cloud-gcp"])
    assert shipped is not None and "google-cloud-storage" in shipped
    assert "azure-identity" not in shipped
    checker.check_imports()
    assert len(checker.report.failures) == 1  # azure-identity is not the gcp image's


# -- in_image.py -------------------------------------------------------------------------


def _probe(request, cwd=None, env=None):
    proc = subprocess.run(
        [sys.executable, "-c", check_image.PROBE_SOURCE, json.dumps(request)],
        capture_output=True,
        text=True,
        timeout=120,
        cwd=cwd,
        env=env,
    )
    return check_image.parse_result(proc.stdout)


def test_probe_imports_if_installed_and_absent():
    result = _probe(
        {
            "mode": "imports",
            "modules": ["json"],
            "probes": [],
            "if_installed": ["no_such_module_xyz", "csv"],
            "absent": ["no_such_module_xyz.sub", "email.mime", "json"],
        }
    )
    assert result["imports"] == [
        {"name": "json", "ok": True},
        {"name": "no_such_module_xyz", "ok": True, "skipped": True},
        {"name": "csv", "ok": True},
    ]
    absent = {item["name"]: item for item in result["absent"]}
    assert absent["no_such_module_xyz.sub"]["ok"]
    assert (
        not absent["email.mime"]["ok"]
        and "installed at" in absent["email.mime"]["error"]
    )
    assert not absent["json"]["ok"]


def test_probe_tells_a_broken_parent_from_a_missing_module(tmp_path):
    # installed, but its own dependency is missing: find_spec of a submodule raises
    # ModuleNotFoundError for the dependency, which is neither absence nor "not shipped"
    (tmp_path / "brokenpkg").mkdir()
    (tmp_path / "brokenpkg" / "__init__.py").write_text("import no_such_dep_xyz\n")
    (tmp_path / "brokenpkg" / "sub.py").write_text("")
    env = {**os.environ, "PYTHONPATH": str(tmp_path)}
    result = _probe(
        {
            "mode": "imports",
            "modules": [],
            "probes": [],
            "if_installed": ["brokenpkg.sub", "missingpkg_xyz.sub"],
            "absent": ["brokenpkg.sub", "missingpkg_xyz.sub"],
        },
        env=env,
    )
    imports = {item["name"]: item for item in result["imports"]}
    assert not imports["brokenpkg.sub"]["ok"]
    assert "no_such_dep_xyz" in imports["brokenpkg.sub"]["error"]
    assert imports["missingpkg_xyz.sub"] == {
        "name": "missingpkg_xyz.sub",
        "ok": True,
        "skipped": True,
    }
    absent = {item["name"]: item for item in result["absent"]}
    assert not absent["brokenpkg.sub"]["ok"]
    assert "no_such_dep_xyz" in absent["brokenpkg.sub"]["error"]
    assert absent["missingpkg_xyz.sub"]["ok"]


@pytest.mark.skipif(sys.version_info < (3, 11), reason="tomllib")
def test_probe_build_info(tmp_path):
    (tmp_path / "apollo" / "integrations").mkdir(parents=True)
    (tmp_path / "apollo" / "agent").mkdir(parents=True)
    (tmp_path / "apollo" / "integrations" / "integrations.toml").write_text(
        '[core]\nconnection_types = ["http"]\n'
        '[integrations.snowflake]\nconnection_types = ["snowflake"]\n'
        'imports = ["snowflake.connector"]\n'
    )
    env = {k: v for k, v in os.environ.items() if k != "MCD_INTEGRATIONS"}
    full = _probe({"mode": "build-info"}, cwd=tmp_path, env=env)
    assert full == {
        "selection": None,
        "integrations": {"snowflake": ["snowflake.connector"]},
        "marker": {"exists": False},
        "cloud_marker": {"exists": False},
    }
    (tmp_path / "apollo" / "integrations" / "integrations.toml").write_text(
        '[core]\nconnection_types = ["http"]\n'
        '[integrations.snowflake]\nconnection_types = ["snowflake"]\n'
        'imports = ["snowflake.connector"]\n'
        '[clouds.aws]\nimports = []\n[clouds.gcp]\nimports = ["google.cloud.storage"]\n'
    )
    (tmp_path / "apollo" / "agent" / "custom_build").write_text("snowflake\n")
    (tmp_path / "apollo" / "agent" / "custom_build_cloud").write_text("aws\n")
    custom = _probe(
        {"mode": "build-info"},
        cwd=tmp_path,
        env={**env, "MCD_INTEGRATIONS": "snowflake"},
    )
    assert custom["selection"] == "snowflake"
    assert custom["marker"] == {"exists": True, "content": "snowflake\n"}
    assert custom["cloud_marker"] == {"exists": True, "content": "aws\n"}
    assert custom["clouds"] == {"aws": [], "gcp": ["google.cloud.storage"]}


def test_probe_build_info_without_manifest(tmp_path):
    result = _probe({"mode": "build-info"}, cwd=tmp_path)
    assert result["integrations"] is None and result["marker"] == {"exists": False}


# -- modules a left-out integration shares with a selected one (pyarrow) --------------------


def _shipped(selection):
    sr = check_image.load_select_requirements()
    assert sr is not None
    lock = sr.parse_lock(LOCK.read_text())
    return {p.name for p in sr.select(lock, selection)}


def test_selection_packages_are_the_locked_subset():
    shipped = check_image.selection_packages(["databricks"])
    assert shipped == _shipped(["databricks"])
    assert "pyarrow" in shipped and "snowflake-connector-python" not in shipped


def test_a_left_out_module_shipped_by_the_selection_is_not_a_failure(capsys):
    """databricks installs pyarrow, which provides dremio's pyarrow.flight."""
    imports = {
        "imports": [{"name": "databricks.sql", "ok": True}],
        "probes": [],
        "absent": [
            {
                "name": "pyarrow.flight",
                "ok": False,
                "error": "installed at /var/task/pyarrow/flight.py",
                "providers": ["pyarrow"],
            },
            {
                "name": "pyodbc",
                "ok": False,
                "error": "installed at /var/task/pyodbc.so",
                "providers": ["pyodbc"],
            },
        ],
    }
    checker = FakeChecker(
        _info("databricks", {"exists": True, "content": "databricks"}), imports
    )
    checker.check_imports()
    headlines = [f.headline for f in checker.report.failures]
    assert headlines == [
        "pyodbc (sql-server) is not absent although MCD_INTEGRATIONS=databricks leaves"
        " sql-server out in the lambda image"
    ]
    assert "1 shipped by the selection's packages" in capsys.readouterr().out


def test_a_shared_module_that_does_not_import_fails():
    imports = {
        "imports": [],
        "probes": [],
        "absent": [
            {
                "name": "pyarrow.flight",
                "ok": False,
                "error": "installed at /var/task/pyarrow/flight.py",
                "providers": ["pyarrow"],
                "import_error": "ImportError: libarrow_flight.so",
            }
        ],
    }
    checker = FakeChecker(
        _info("databricks", {"exists": True, "content": "databricks"}), imports
    )
    checker.check_imports()
    assert [f.headline for f in checker.report.failures] == [
        "pyarrow.flight import failed in the lambda image"
    ]


def test_without_the_lock_every_installed_left_out_module_fails():
    item = {
        "name": "pyarrow.flight",
        "ok": False,
        "error": "x",
        "providers": ["pyarrow"],
    }
    assert check_image.judge_absent(item, None) == "present"
    assert check_image.judge_absent(item, {"pyarrow"}) == "shipped"
    assert check_image.judge_absent({**item, "providers": []}, {"pyarrow"}) == "present"
    assert check_image.judge_absent({"name": "m", "ok": True}, {"pyarrow"}) == "absent"


def _installed_driver_providers():
    """Manifest import module -> its distributions, in this environment (all installed)."""
    providers = {}
    for modules in INTEGRATIONS.values():
        for module in modules:
            spec, error = in_image._locate(module)
            if spec is None or error:
                return None
            providers[module] = in_image._providers(spec)
    return providers


SELECTIONS = [[name] for name in INTEGRATIONS] + [
    ["databricks", "dremio"],
    ["salesforce-data-cloud", "snowflake"],
    ["postgres", "mysql", "sql-server"],
]


@pytest.mark.parametrize("selection", SELECTIONS, ids=",".join)
def test_no_left_out_module_from_the_selection_packages_counts_as_present(selection):
    """For each selection, a left-out integration's driver module provided by a package of the
    selection's locked subset is accepted; one from any other package is not. Needs every
    driver installed (run-linter's full venv)."""
    providers = _installed_driver_providers()
    if providers is None:
        pytest.skip("the agent's drivers are not installed here")
    shipped = _shipped(selection)
    plan = check_image.import_plan(selection, INTEGRATIONS, ())
    for module in plan.absent:
        item = {
            "name": module,
            "ok": False,
            "error": "x",
            "providers": providers[module],
        }
        expected = (
            "shipped"
            if providers[module]
            and all(check_image.normalize(p) in shipped for p in providers[module])
            else "present"
        )
        assert check_image.judge_absent(item, shipped) == expected, module
    if "databricks" in selection and "dremio" not in selection:
        item = {
            "name": "pyarrow.flight",
            "ok": False,
            "error": "x",
            "providers": providers["pyarrow.flight"],
        }
        assert check_image.judge_absent(item, shipped) == "shipped"


def _make_dry_run(*args, env_value=None):
    env = {
        k: v
        for k, v in os.environ.items()
        if k not in ("MCD_INTEGRATIONS", "MAKEFLAGS")
    }
    if env_value is not None:
        env["MCD_INTEGRATIONS"] = env_value
    result = subprocess.run(
        ["make", "-n", *args],
        cwd=ROOT,
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    return re.findall(r'MCD_INTEGRATIONS="([^"]*)"', result.stdout)


@pytest.mark.skipif(shutil.which("make") is None, reason="make is not installed")
def test_make_image_checks_ignore_an_exported_selection():
    """MCD_INTEGRATIONS exported in the shell (the agent's run-time variable) leaves the full
    checks full; only make's command line selects."""
    assert _make_dry_run("image-check") == ["all"]
    assert _make_dry_run("image-check", env_value="snowflake") == ["all"]
    assert _make_dry_run("image-checks", env_value="snowflake") == ["all"] * 4
    assert _make_dry_run(
        "image-check", "MCD_INTEGRATIONS=postgres", env_value="snowflake"
    ) == ["postgres"]


# -- the marker round trip (scripts/select_integrations.py -> apollo/agent/custom_build.py) --

MARKER_ROUND_TRIP = [[name] for name in KNOWN] + [
    KNOWN,
    ["Snowflake", " postgres ", "snowflake"],
    ["looker-git", "looker"],
]


@pytest.mark.parametrize("value", MARKER_ROUND_TRIP, ids=lambda v: ",".join(v)[:60])
def test_the_agent_reads_the_marker_as_the_built_selection(
    value, tmp_path, monkeypatch
):
    """The marker the build writes is read back by the agent as the same integrations, with no
    problem reported. Needs the agent's dependencies (run-linter's full venv)."""
    custom_build = pytest.importorskip("apollo.agent.custom_build")
    names = select_integrations.canonical_selection(",".join(value), KNOWN)
    select_integrations.write_outputs(names, ROOT / "requirements.txt", tmp_path)
    marker = tmp_path / select_integrations.MARKER_DIR / select_integrations.MARKER_NAME
    monkeypatch.setattr(custom_build, "CUSTOM_BUILD_MARKER_PATH", marker)
    build = custom_build.get_custom_build()
    assert build == custom_build.CustomBuild(integrations=tuple(names))


def test_a_full_build_has_no_marker_for_the_agent(tmp_path, monkeypatch):
    custom_build = pytest.importorskip("apollo.agent.custom_build")
    select_integrations.write_outputs(None, ROOT / "requirements.txt", tmp_path)
    marker = tmp_path / select_integrations.MARKER_DIR / select_integrations.MARKER_NAME
    monkeypatch.setattr(custom_build, "CUSTOM_BUILD_MARKER_PATH", marker)
    assert custom_build.get_custom_build() is None


def test_an_unreadable_lock_falls_back_to_the_strict_check(monkeypatch):
    module = check_image.load_select_requirements()
    if module is None:
        pytest.skip("select_requirements.py needs tomllib")

    def broken(_text):
        raise ValueError("bad lock line")

    monkeypatch.setattr(module, "parse_lock", broken)
    monkeypatch.setattr(check_image, "load_select_requirements", lambda: module)
    assert check_image.selection_packages(["databricks"]) is None


def test_providers_skip_distributions_without_a_name(tmp_path, monkeypatch):
    module_file = tmp_path / "mod.py"
    module_file.write_text("")

    class Dist:
        def __init__(self, name):
            self.metadata = {"Name": name}
            self.files = ["mod.py"]

        def locate_file(self, file):
            return tmp_path / file

    monkeypatch.setattr(in_image, "_FILE_OWNERS", None)
    monkeypatch.setattr(
        in_image.importlib.metadata, "distributions", lambda: [Dist(None), Dist("pkg")]
    )
    spec = importlib.util.spec_from_file_location("mod", module_file)
    assert in_image._providers(spec) == ["pkg"]


# -- review round 3: host Python, independent expectations, --list, make, Dockerfile ----------


def _old_python():
    """A Python older than 3.11 on this host, to run the scripts under (macOS ships 3.9)."""
    for candidate in ("/usr/bin/python3", "python3.9", "python3.10"):
        path = shutil.which(candidate)
        if not path:
            continue
        version = subprocess.run(
            [path, "-c", "import sys; print(sys.version_info >= (3, 11))"],
            capture_output=True,
            text=True,
        )
        if version.returncode == 0 and version.stdout.strip() == "False":
            return path
    return None


def test_check_image_requires_python_3_11():
    with pytest.raises(
        SystemExit, match=r"needs Python 3\.11 or newer \(this is 3\.9\.6\)"
    ):
        check_image.require_python((3, 9, 6, "final", 0))
    check_image.require_python((3, 11, 0, "final", 0))


@pytest.mark.parametrize(
    "script, args",
    [
        (ROOT / "scripts" / "image_checks" / "check_image.py", ["--target", "proxied"]),
        (SELECT_SCRIPT, ["snowflake", "--out", "/nonexistent"]),
        (SCRIPTS / "select_requirements.py", ["snowflake"]),
    ],
    ids=["check_image", "select_integrations", "select_requirements"],
)
def test_host_scripts_fail_at_start_on_an_old_python(script, args):
    """One clear line, not a traceback and not a silently weaker check."""
    python = _old_python()
    if python is None:
        pytest.skip("no Python older than 3.11 on this host")
    result = subprocess.run(
        [python, str(script), *args], capture_output=True, text=True
    )
    assert result.returncode != 0
    lines = result.stderr.strip().splitlines()
    assert len(lines) == 1, result.stderr
    assert "needs Python 3.11 or newer" in lines[0]


def test_a_present_module_without_the_lock_says_the_lock_was_not_read(monkeypatch):
    monkeypatch.setattr(check_image, "selection_packages", lambda selection: None)
    imports = {
        "imports": [],
        "probes": [],
        "absent": [
            {
                "name": "pyarrow.flight",
                "ok": False,
                "error": "installed at /var/task/pyarrow/flight.py",
                "providers": ["pyarrow"],
            }
        ],
    }
    checker = FakeChecker(
        _info("databricks", {"exists": True, "content": "databricks"}), imports
    )
    checker.check_imports()
    [failure] = checker.report.failures
    assert "could not read" in failure.detail
    assert "do not install" not in failure.detail


def test_the_ok_line_names_the_shared_modules(capsys):
    imports = {
        "imports": [],
        "probes": [],
        "absent": [
            {
                "name": "pyarrow.flight",
                "ok": False,
                "error": "installed at /var/task/pyarrow/flight.py",
                "providers": ["pyarrow"],
            }
        ],
    }
    FakeChecker(
        _info("databricks", {"exists": True, "content": "databricks"}), imports
    ).check_imports()
    assert (
        "1 shipped by the selection's packages (pyarrow.flight)"
        in capsys.readouterr().out
    )


# Written by hand, not computed with select(): which distribution provides some left-out
# driver modules, and whether a selection's locked subset installs it.
INDEPENDENT_PROVIDERS = {
    "pyarrow.flight": "pyarrow",
    "snowflake.connector": "snowflake-connector-python",
    "pyodbc": "pyodbc",
    "oracledb": "oracledb",
    "psycopg2": "psycopg2-binary",
}
INDEPENDENT_TOLERATED = {
    ("databricks",): {"pyarrow.flight"},
    ("salesforce-data-cloud",): {"pyarrow.flight"},
    ("snowflake",): set(),
    ("postgres",): set(),
    ("sql-server",): set(),
    ("databricks", "dremio"): set(),  # dremio is selected: nothing of it is "left out"
}


@pytest.mark.parametrize("selection", INDEPENDENT_TOLERATED, ids=",".join)
def test_tolerated_modules_match_a_hand_written_expectation(selection):
    shipped = check_image.selection_packages(list(selection))
    if shipped is None:
        pytest.skip("select_requirements.py needs tomllib")
    plan = check_image.import_plan(list(selection), INTEGRATIONS, ())
    tolerated = {
        module
        for module, provider in INDEPENDENT_PROVIDERS.items()
        if module in plan.absent
        and check_image.judge_absent(
            {"name": module, "ok": False, "providers": [provider]}, shipped
        )
        == "shipped"
    }
    assert tolerated == INDEPENDENT_TOLERATED[selection]


def test_only_pyarrow_flight_is_ever_tolerated_with_the_real_providers():
    """Across every single selection, with the providers this environment reports."""
    providers = _installed_driver_providers()
    if providers is None:
        pytest.skip("the agent's drivers are not installed here")
    tolerated = set()
    for name in INTEGRATIONS:
        shipped = _shipped([name])
        for module in check_image.import_plan([name], INTEGRATIONS, ()).absent:
            item = {"name": module, "ok": False, "providers": providers[module]}
            if check_image.judge_absent(item, shipped) == "shipped":
                tolerated.add((module, tuple(providers[module])))
    assert tolerated == {("pyarrow.flight", ("pyarrow",))}


def test_list_prints_the_manifest_names():
    result = subprocess.run(
        [sys.executable, str(SELECT_SCRIPT), "--list"],
        capture_output=True,
        text=True,
        check=True,
    )
    assert result.stdout.split() == KNOWN


@pytest.mark.skipif(shutil.which("make") is None, reason="make is not installed")
def test_make_image_check_with_image_checks_that_tag_without_building():
    out = subprocess.run(
        ["make", "-n", "image-check", "TARGET=lambda", "IMAGE=my-agent:lambda"],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=True,
        env={k: v for k, v in os.environ.items() if k not in ("IMAGE", "MAKEFLAGS")},
    ).stdout
    assert "docker" not in out.split("check_image.py")[0]
    assert "--image my-agent:lambda" in out


def _make_dry_run_text(*args, env=None):
    base = {
        k: v
        for k, v in os.environ.items()
        if k not in ("IMAGE", "MCD_INTEGRATIONS", "MAKEFLAGS")
    }
    return subprocess.run(
        ["make", "-n", *args],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=True,
        env={**base, **(env or {})},
    ).stdout


@pytest.mark.skipif(shutil.which("make") is None, reason="make is not installed")
def test_make_image_check_builds_under_a_tag_of_its_own():
    """Two runs on one Docker daemon don't overwrite each other's image; the check runs on the
    image the same run built."""
    first = _make_dry_run_text("image-check")
    second = _make_dry_run_text("image-check")
    [tag] = re.findall(r"--tag (\S+)", first)
    assert tag != "apollo-check:proxied"
    assert re.findall(r"--tag (\S+)", second) != [tag]
    assert f"--image {tag} " in first


@pytest.mark.skipif(shutil.which("make") is None, reason="make is not installed")
def test_make_e_does_not_let_the_environment_select():
    out = _make_dry_run_text(
        "-e", "image-check", env={"MCD_INTEGRATIONS": "snowflake", "IMAGE": "x:y"}
    )
    assert re.findall(r'MCD_INTEGRATIONS="([^"]*)"', out) == ["all"]
    assert "--image x:y" not in out


# Stages that install requirements on top of a possibly slim subset, and where their packages
# live (None: the active venv). Each must install with --no-deps for a subset and pip check it.
SLIM_INSTALL_STAGES = {
    "base": None,
    "cloudrun": None,
    "lambda-builder": '"${LAMBDA_TASK_ROOT}"',
    "azure": "/home/site/wwwroot/.python_packages/lib/site-packages",
}


def _run_commands(body):
    """The stage's RUN instructions, comment lines dropped and continuations joined."""
    commands, current = [], None
    for line in body.splitlines():
        if line.strip().startswith("#"):
            continue
        if current is None:
            if not line.startswith("RUN "):
                continue
            current = ""
        current += " " + line.rstrip().rstrip("\\").strip()
        if not line.rstrip().endswith("\\"):
            commands.append(current.strip())
            current = None
    return commands


def _slim_install_problems(dockerfile):
    parts = re.split(r"^FROM .* AS (\S+)\s*$", dockerfile, flags=re.M)
    stages = dict(zip(parts[1::2], parts[2::2]))
    problems = []
    for stage, path in SLIM_INSTALL_STAGES.items():
        installs = [
            c
            for c in _run_commands(stages[stage])
            if re.search(r"pip install .*-r \S*requirements", c)
        ]
        if not installs:
            problems.append(f"{stage}: no requirements install")
        for command in installs:
            where = f"{stage}: {command[:60]}"
            if SUBSET_DETECT not in command:
                problems.append(f"{where}: does not detect a subset")
            if not re.search(r"pip install [^&]*\$\{SUBSET:\+--no-deps\}", command):
                problems.append(f"{where}: no --no-deps for a subset")
            check = re.search(
                r'if \[ -n "\$SUBSET" \]; then (.*?pip check[^;&|]*)', command
            )
            if not check:
                problems.append(f"{where}: no pip check for a subset")
                continue
            if re.search(r"\|\|\s*(true|:)", command):
                problems.append(f"{where}: a failure is ignored (|| true)")
            if command.index("pip install") > check.start():
                problems.append(f"{where}: pip check runs before the install")
            if path and not re.search(
                rf"PYTHONPATH={re.escape(path)}\s+/tmp/pip-check/bin/python -m pip check",
                check.group(1),
            ):
                problems.append(f"{where}: pip check does not look at {path} alone")
    return problems


def test_a_selection_installs_without_resolving_and_runs_pip_check():
    """A subset missing a dependency must fail the build, not pull it unpinned from the index."""
    assert _slim_install_problems(DOCKERFILE) == []
    assert (
        '[ "$MCD_INTEGRATIONS" = all ]' not in DOCKERFILE
    )  # canonical, not the raw argument


def _drop_pip_check_commands(text):
    out = []
    for line in text.splitlines(keepends=True):
        if not line.strip().startswith("#"):
            line = line.replace("-m pip check", "-m pip --version").replace(
                "pip check", "pip --version"
            )
        out.append(line)
    return "".join(out)


DOCKERFILE_MUTATIONS = {
    "no pip check": _drop_pip_check_commands,
    "pip check || true": lambda t: t.replace(
        "--disable-pip-version-check", "--disable-pip-version-check || true"
    ),
    "lambda pip check without PYTHONPATH": lambda t: t.replace(
        'PYTHONPATH="${LAMBDA_TASK_ROOT}" \\\n', "", 1
    ),
    "cloudrun resolves": lambda t: re.sub(
        r"(FROM base AS cloudrun\n(?:.*\n)*?)RUN [^\n]*(?:\\\n[^\n]*)*",
        r"\1RUN . $VENV_DIR/bin/activate && pip install --no-cache-dir -r requirements-cloudrun.txt",
        t,
        count=1,
    ),
    "no --no-deps": lambda t: t.replace("${SUBSET:+--no-deps}", ""),
}


@pytest.mark.parametrize("mutation", DOCKERFILE_MUTATIONS)
def test_the_slim_install_check_catches(mutation):
    mutated = DOCKERFILE_MUTATIONS[mutation](DOCKERFILE)
    assert mutated != DOCKERFILE, "mutation did not apply"
    assert _slim_install_problems(mutated), mutation


def test_judge_absent_needs_every_provider_shipped():
    item = {"name": "m", "ok": False, "providers": ["pyarrow", "pyodbc"]}
    assert check_image.judge_absent(item, {"pyarrow"}) == "present"
    assert check_image.judge_absent(item, {"pyarrow", "pyodbc"}) == "shipped"


SUBSET_DETECT = "grep -q '^# Locked requirements for MCD_INTEGRATIONS='"


def test_the_subset_header_the_dockerfile_detects_is_what_select_requirements_writes(
    tmp_path,
):
    select_integrations.write_outputs(
        ["snowflake"], ROOT / "requirements.txt", tmp_path
    )
    first = (tmp_path / "requirements.txt").read_text().splitlines()[0]
    assert first.startswith("# Locked requirements for MCD_INTEGRATIONS=")
    select_integrations.write_outputs(None, ROOT / "requirements.txt", tmp_path / "all")
    assert (
        not (tmp_path / "all" / "requirements.txt")
        .read_text()
        .startswith("# Locked requirements")
    )
