"""Slim build jobs in the CI setup (scripts/image_checks/pipeline_setup.py) and in the
continuation config (docs/slim-builds-ci.md).

Runs in run-linter's bare venv (stdlib + pytest): no YAML parser, the configs are read as text.
"""

import importlib.util
import json
import os
import re
import subprocess
import sys
import textwrap
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SCRIPTS = ROOT / "scripts" / "image_checks"
if not SCRIPTS.is_dir():
    # The `tests` Docker stages copy tests/ but not scripts/; run-linter runs these.
    pytest.skip("scripts/image_checks is not in this checkout", allow_module_level=True)

_spec = importlib.util.spec_from_file_location(
    "image_checks_pipeline_setup_slim", SCRIPTS / "pipeline_setup.py"
)
assert _spec and _spec.loader
setup = importlib.util.module_from_spec(_spec)
sys.modules[_spec.name] = setup
_spec.loader.exec_module(setup)

SETUP = ROOT / ".circleci" / "config.yml"
CONTINUE = ROOT / ".circleci" / "continue_config.yml"
BOTH = ["extras", "image"]


# -- which slim jobs a build gets --------------------------------------------------------


@pytest.mark.parametrize(
    "path",
    [
        "requirements.txt",
        "requirements/snowflake.in",
        "requirements/core.in",
        "Dockerfile",
        "setup.py",
        "apollo/integrations/integrations.toml",
        "scripts/select_requirements.py",
        "scripts/slim_checks/slim_check.py",
        "scripts/slim_checks/run.sh",
        "scripts/image_checks/check_image.py",
        "scripts/image_checks/pipeline_setup.py",
        "tests/test_slim_check.py",
        "tests/test_image_checks_slim.py",
        ".circleci/continue_config.yml",
    ],
)
def test_slim_relevant_change_runs_both(path):
    slim = setup.select_slim("branch", "feature", ["apollo/agent/agent.py", path])
    assert slim.jobs == BOTH
    assert path in slim.reason
    assert slim.integrations is None


@pytest.mark.parametrize(
    "path",
    [
        "apollo/interfaces/generic/main.py",  # slim-core imports the entry points
        "apollo/integrations/db/CLAUDE.md",
        "docs/slim-builds-ci.md",
        "scripts/impact_map.py",
        "tests/test_http_client.py",  # core's http client: no integration's
    ],
)
def test_other_changes_run_only_slim_core(path):
    slim = setup.select_slim("branch", "feature", [path])
    assert slim.jobs == []


@pytest.mark.parametrize(
    "changed, integrations",
    [
        (["apollo/integrations/snowflake/snowflake_proxy_client.py"], ["snowflake"]),
        (
            [
                "tests/test_snowflake_client.py",
                "apollo/integrations/db/oracle_client_config.py",
                "docs/x.md",
            ],
            ["oracle", "snowflake"],
        ),
        (["apollo/integrations/db/base_db_proxy_client.py"], None),
        (["apollo/agent/agent.py"], None),
        (["tests/conftest.py"], None),
    ],
)
def test_client_code_or_test_change_runs_extras_for_its_integrations(
    changed, integrations
):
    slim = setup.select_slim("branch", "feature", changed)
    assert slim.jobs == ["extras"]
    assert slim.integrations == integrations
    assert slim.parameters() == (
        {
            "slim_extras_integrations": ",".join(integrations),
            "slim_extras_parallelism": min(4, len(integrations)),
        }
        if integrations
        else {}
    )


def test_a_mapping_failure_runs_every_extra():
    def broken(_changed):
        raise RuntimeError("boom")

    slim = setup.select_slim("branch", "feature", ["tests/test_x.py"], broken)
    assert slim.jobs == ["extras"] and slim.integrations is None
    assert "fail-open" in slim.reason and "boom" in slim.reason


def test_no_parameters_when_every_integration_is_checked():
    # The continuation's defaults: every integration, on SLIM_EXTRAS_NODES nodes.
    assert setup.Slim(["extras"], "x").parameters() == {}
    names = [f"n{i}" for i in range(6)]
    assert (
        setup.Slim(["extras"], "x", names).parameters()["slim_extras_parallelism"] == 4
    )


def test_unknown_diff_fails_open():
    slim = setup.select_slim("branch", "feature", None)
    assert slim.jobs == BOTH
    assert "fail-open" in slim.reason


def test_main_runs_the_extras_matrix_on_every_merge():
    slim = setup.select_slim(setup.pipeline_kind("main", None), "main", None)
    assert slim.jobs == ["extras"] and slim.integrations is None


@pytest.mark.parametrize("changed", [None, [], ["app.py"], ["requirements.txt"]])
def test_merge_queue_runs_every_extra(changed):
    # The kind the setup itself computes for a queue branch, whatever the queue's diff is
    # (the setup lists a queue build's changed files only for Layer 3).
    branch = "gh-readonly-queue/main/pr-1-abc"
    kind = setup.pipeline_kind(branch, None)
    assert kind == "queue"
    slim = setup.select_slim(kind, branch, changed)
    assert slim.jobs == ["extras"] and slim.integrations is None
    assert "merge queue" in slim.reason


@pytest.mark.parametrize(
    "kind, branch",
    [
        ("protected", "dev"),
        ("tag", None),
    ],
)
def test_other_protected_builds_get_neither(kind, branch):
    assert setup.select_slim(kind, branch, ["requirements.txt"]).jobs == []


def test_long_change_lists_are_shortened():
    files = [f"requirements/n{i}.in" for i in range(8)]
    reason = setup.select_slim("branch", "feature", files).reason
    assert reason.endswith(" ...") and "n5" not in reason


# -- rendering ---------------------------------------------------------------------------

TEMPLATE = textwrap.dedent(
    """\
    jobs:
      - slim-core
      # slim:begin extras
      - slim-extras
      # slim:end extras
      # slim:begin image
      - image-check:
          name: slim-image-check-proxied
      # slim:end image
      # image-check:begin proxied
      - image-check-proxied
      # image-check:end proxied
      # image-check:begin cloudrun
      - image-check-cloudrun
      # image-check:end cloudrun
      # image-check:begin lambda
      - image-check-lambda
      # image-check:end lambda
      # image-check:begin azure
      - image-check-azure
      # image-check:end azure
      - build-ok:
          requires:
            - slim-core
            - slim-extras  # slim:extras
            - slim-image-check-proxied  # slim:image
    """
)


@pytest.mark.parametrize("jobs", [[], ["extras"], ["image"], BOTH])
def test_render_keeps_only_selected_slim_jobs(jobs):
    out = setup.render(TEMPLATE, [], None, jobs)
    assert "- slim-core" in out
    assert ("- slim-extras\n" in out) == ("extras" in jobs)
    assert ("- slim-extras  #" in out) == ("extras" in jobs)
    assert ("name: slim-image-check-proxied" in out) == ("image" in jobs)
    assert ("- slim-image-check-proxied  #" in out) == ("image" in jobs)


def test_render_rejects_an_unknown_slim_job():
    with pytest.raises(ValueError, match="unknown slim job 'nightly'"):
        setup.render(TEMPLATE.replace("# slim:image", "# slim:nightly"), [])


def test_render_without_slim_jobs_is_the_old_signature():
    out = setup.render(TEMPLATE, ["proxied"])
    assert "slim-extras" not in out and "- image-check-proxied" in out


@pytest.mark.parametrize("jobs", [[], ["extras"], BOTH])
def test_render_real_continuation_config(jobs):
    out = setup.render(CONTINUE.read_text(), [], None, jobs)
    build_and_deploy = out.split("\n  build-and-deploy:\n", 1)[1].split(
        "\n  slim-nightly:\n"
    )[0]
    assert "      - slim-core\n" in build_and_deploy
    assert ("      - slim-extras:\n" in build_and_deploy) == ("extras" in jobs)
    assert ("name: slim-image-check-proxied\n" in build_and_deploy) == ("image" in jobs)
    requires = build_and_deploy.split("      - build-ok:\n", 1)[1]
    assert "            - slim-core\n" in requires
    assert ("- slim-extras  # slim:extras" in requires) == ("extras" in jobs)
    assert ("- slim-image-check-proxied  # slim:image" in requires) == ("image" in jobs)


# -- the jobs in the continuation config -------------------------------------------------


def _manifest_names() -> list[str]:
    import tomllib

    text = (ROOT / "apollo" / "integrations" / "integrations.toml").read_text()
    return list(tomllib.loads(text)["integrations"])


def test_slim_image_selections_are_manifest_names():
    selections = re.findall(r"^\s+integrations: (\S+)$", CONTINUE.read_text(), re.M)
    assert selections, "no slim image job"
    names = set(_manifest_names())
    for selection in selections:
        assert set(selection.split(",")) <= names, selection


def test_nightly_covers_every_target_oracle_odbc_and_two_integrations():
    nightly = CONTINUE.read_text().split("\n  slim-nightly:\n", 1)[1]
    targets = re.findall(r"^\s+target: (\S+)$", nightly, re.M)
    selections = re.findall(r"^\s+integrations: (\S+)$", nightly, re.M)
    assert sorted(targets) == sorted(setup.TARGETS)
    assert any("," not in s for s in selections)
    assert any(len(s.split(",")) == 2 for s in selections)
    assert any("oracle" in s.split(",") for s in selections)
    assert any("sql-server" in s.split(",") for s in selections)
    assert "      - slim-extras\n" in nightly and "      - slim-core\n" in nightly
    # Nothing in the nightly workflow needs a context (no secret, no cloud access).
    assert "context:" not in nightly


def test_slim_jobs_use_no_context():
    text = CONTINUE.read_text()
    for job in ("slim-core", "slim-extras"):
        body = text.split(f"\n  {job}:\n", 1)[1].split("\n\n", 1)[0]
        assert "context" not in body, job
    # The workflow entries of the slim jobs either.
    for block in re.findall(r"# slim:begin \S+\n(.*?)# slim:end", text, re.S):
        assert "context:" not in block


def _parameter_default(config: Path, name: str) -> str:
    text = config.read_text()
    parameters = re.search(
        r"^parameters:[ \t]*(?:#.*)?\n((?:(?:[ \t]+.*)?\n)+)", text, re.M
    )
    assert parameters, f"{config.name} has no pipeline parameters"
    block = re.search(
        rf"^  {name}:[ \t]*(?:#.*)?\n((?:(?: {{3,}}.*)?\n)+)", parameters.group(1), re.M
    )
    assert block, f"{config.name} does not declare {name}"
    default = re.search(r"^    default:[ \t]*(.*?)[ \t]*$", block.group(1), re.M)
    assert default, f"{config.name}: {name} has no default"
    return default.group(1)


def test_slim_nightly_is_off_by_default_in_both_configs():
    assert _parameter_default(SETUP, "slim_nightly") == "false"
    assert _parameter_default(CONTINUE, "slim_nightly") == "false"


def test_slim_extras_parameters_default_to_every_integration_on_four_nodes():
    assert _parameter_default(CONTINUE, "slim_extras_integrations") == '""'
    assert _parameter_default(CONTINUE, "slim_extras_parallelism") == "4"
    assert _parameter_default(CONTINUE, "slim_extras_parallelism") == str(
        setup.SLIM_EXTRAS_NODES
    )


def test_build_and_deploy_slim_extras_takes_the_setup_parameters_and_runs_in_the_queue():
    text = CONTINUE.read_text()
    block = re.search(r"# slim:begin extras\n(.*?)# slim:end extras", text, re.S)
    assert block
    assert (
        "parallelism: << pipeline.parameters.slim_extras_parallelism >>"
        in block.group(1)
    )
    assert (
        "integrations: << pipeline.parameters.slim_extras_integrations >>"
        in block.group(1)
    )
    assert "gh-readonly-queue" not in block.group(1)
    job = text.split("\n  slim-extras:\n", 1)[1].split("\n\n", 1)[0]
    assert '--only "<< parameters.integrations >>"' in job


def test_image_check_asserts_the_selection_it_ships():
    job = CONTINUE.read_text().split("\n  image-check:\n", 1)[1].split("\n\n", 1)[0]
    assert '"$built" != "<< parameters.integrations >>"' in job
    assert job.index("The image ships the selection") < job.index(
        "image-contract-checks"
    )


def test_workflows_switch_on_slim_nightly():
    text = CONTINUE.read_text()
    assert (
        "  build-and-deploy:\n"
        "    # A scheduled slim-nightly pipeline runs only the slim-nightly workflow below.\n"
        "    when:\n"
        "      not: << pipeline.parameters.slim_nightly >>\n"
    ) in text
    assert "  slim-nightly:\n    when: << pipeline.parameters.slim_nightly >>\n" in text


# -- end to end: the setup script in a throwaway git repo --------------------------------


def _git(cwd, *args):
    subprocess.run(["git", *args], cwd=cwd, check=True, capture_output=True)


@pytest.fixture
def repo(tmp_path):
    origin = tmp_path / "origin"
    origin.mkdir()
    _git(origin, "init", "-q", "-b", "main")
    _git(origin, "config", "user.email", "t@example.com")
    _git(origin, "config", "user.name", "t")
    (origin / "app.py").write_text("x = 1\n")
    _git(origin, "add", ".")
    _git(origin, "commit", "-q", "-m", "init")
    clone = tmp_path / "clone"
    _git(tmp_path, "clone", "-q", str(origin), str(clone))
    _git(clone, "config", "user.email", "t@example.com")
    _git(clone, "config", "user.name", "t")
    _git(clone, "checkout", "-q", "-b", "feature")
    (clone / "template.yml").write_text(TEMPLATE)
    return clone


def _commit(repo, path, text):
    (repo / path).parent.mkdir(parents=True, exist_ok=True)
    (repo / path).write_text(text)
    _git(repo, "add", ".")
    _git(repo, "commit", "-q", "-m", f"change {path}")


def _run_setup(repo, branch):
    env = {k: v for k, v in os.environ.items() if not k.startswith("CIRCLE_")}
    env["CIRCLE_BRANCH"] = branch
    proc = subprocess.run(
        [
            sys.executable,
            str(SCRIPTS / "pipeline_setup.py"),
            "--template",
            "template.yml",
            "--out",
            "out.yml",
            "--parameters-out",
            "parameters.json",
        ],
        cwd=repo,
        env=env,
        capture_output=True,
        text=True,
    )
    assert proc.returncode == 0, proc.stderr
    return (repo / "out.yml").read_text(), proc.stderr


def test_e2e_code_only_branch_runs_only_slim_core(repo):
    _commit(repo, "app.py", "x = 2\n")
    out, log = _run_setup(repo, "feature")
    assert "slim-extras" not in out and "slim-image-check" not in out
    assert (
        "slim jobs: slim-core, nothing else (nothing slim installs depend on changed)"
        in log
    )


def test_e2e_manifest_change_runs_the_matrix_and_the_slim_image(repo):
    _commit(repo, "apollo/integrations/integrations.toml", "[core]\n")
    out, log = _run_setup(repo, "feature")
    assert "- slim-extras  # slim:extras" in out
    assert "- slim-image-check-proxied  # slim:image" in out
    assert "slim jobs: slim-core, extras, image (changed: " in log


def test_e2e_client_change_runs_extras_for_its_integration(repo):
    _commit(repo, "apollo/integrations/snowflake/snowflake_proxy_client.py", "x = 1\n")
    out, log = _run_setup(repo, "feature")
    assert "- slim-extras  # slim:extras" in out
    assert "slim-image-check" not in out
    assert "slim-extras: snowflake" in log
    parameters = json.loads((repo / "parameters.json").read_text())
    assert parameters["slim_extras_integrations"] == "snowflake"
    assert parameters["slim_extras_parallelism"] == 1


# -- tests/test_packages.py runs (and cannot skip) in run-linter -------------------------------


def test_run_linter_runs_the_package_test_with_pinned_setuptools():
    job = CONTINUE.read_text().split("\n  run-linter:\n", 1)[1].split("\n\n", 1)[0]
    install = job.split("name: Install dependencies", 1)[1].split("- run:", 1)[0]
    assert re.search(
        r"pip install --no-cache-dir \"?setuptools==\d+(\.\d+)*\"?\n", install
    )
    assert "tests/test_packages.py" in job
    text = (ROOT / "tests" / "test_packages.py").read_text()
    assert "importorskip" not in text and "\nimport setuptools  # noqa: E402\n" in text
