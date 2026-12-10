"""Slim build jobs in the CI setup (scripts/image_checks/pipeline_setup.py) and in the
continuation config (docs/slim-builds-ci.md).

Runs in run-linter's bare venv (stdlib + pytest): no YAML parser, the configs are read as text.
"""

import importlib.util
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
        ".circleci/continue_config.yml",
    ],
)
def test_slim_relevant_change_runs_both(path):
    slim = setup.select_slim("branch", "feature", ["apollo/agent/agent.py", path])
    assert slim.jobs == BOTH
    assert path in slim.reason


@pytest.mark.parametrize(
    "path",
    [
        "apollo/agent/agent.py",
        "apollo/integrations/snowflake/snowflake_proxy_client.py",
        "tests/test_slim_check.py",
        "docs/slim-builds-ci.md",
        "scripts/impact_map.py",
    ],
)
def test_other_changes_run_only_slim_core(path):
    slim = setup.select_slim("branch", "feature", [path])
    assert slim.jobs == []


def test_unknown_diff_fails_open():
    slim = setup.select_slim("branch", "feature", None)
    assert slim.jobs == BOTH
    assert "fail-open" in slim.reason


def test_main_runs_the_extras_matrix_on_every_merge():
    assert setup.select_slim("protected", "main", None).jobs == ["extras"]


@pytest.mark.parametrize(
    "kind, branch",
    [
        ("protected", "dev"),
        ("protected", "gh-readonly-queue/main/pr-1-abc"),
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
          name: slim-image-check-generic
      # slim:end image
      # image-check:begin generic
      - image-check-generic
      # image-check:end generic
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
            - slim-image-check-generic  # slim:image
    """
)


@pytest.mark.parametrize("jobs", [[], ["extras"], ["image"], BOTH])
def test_render_keeps_only_selected_slim_jobs(jobs):
    out = setup.render(TEMPLATE, [], None, jobs)
    assert "- slim-core" in out
    assert ("- slim-extras\n" in out) == ("extras" in jobs)
    assert ("- slim-extras  #" in out) == ("extras" in jobs)
    assert ("name: slim-image-check-generic" in out) == ("image" in jobs)
    assert ("- slim-image-check-generic  #" in out) == ("image" in jobs)


def test_render_rejects_an_unknown_slim_job():
    with pytest.raises(ValueError, match="unknown slim job 'nightly'"):
        setup.render(TEMPLATE.replace("# slim:image", "# slim:nightly"), [])


def test_render_without_slim_jobs_is_the_old_signature():
    out = setup.render(TEMPLATE, ["generic"])
    assert "slim-extras" not in out and "- image-check-generic" in out


@pytest.mark.parametrize("jobs", [[], ["extras"], BOTH])
def test_render_real_continuation_config(jobs):
    out = setup.render(CONTINUE.read_text(), [], None, jobs)
    build_and_deploy = out.split("\n  build-and-deploy:\n", 1)[1].split(
        "\n  slim-nightly:\n"
    )[0]
    assert "      - slim-core\n" in build_and_deploy
    assert ("      - slim-extras:\n" in build_and_deploy) == ("extras" in jobs)
    assert ("name: slim-image-check-generic\n" in build_and_deploy) == ("image" in jobs)
    requires = build_and_deploy.split("      - build-ok:\n", 1)[1]
    assert "            - slim-core\n" in requires
    assert ("- slim-extras  # slim:extras" in requires) == ("extras" in jobs)
    assert ("- slim-image-check-generic  # slim:image" in requires) == ("image" in jobs)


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
    default = re.search(r"^    default:[ \t]*(true|false)[ \t]*$", block.group(1), re.M)
    assert default, f"{config.name}: {name} has no boolean default"
    return default.group(1)


def test_slim_nightly_is_off_by_default_in_both_configs():
    assert _parameter_default(SETUP, "slim_nightly") == "false"
    assert _parameter_default(CONTINUE, "slim_nightly") == "false"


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
    assert "- slim-image-check-generic  # slim:image" in out
    assert "slim jobs: slim-core, extras, image (changed: " in log
