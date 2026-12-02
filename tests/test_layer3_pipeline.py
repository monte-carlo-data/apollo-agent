"""Layer 3 selection in scripts/image_checks/pipeline_setup.py and the Layer 3 CI config."""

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
SCRIPT = ROOT / "scripts" / "image_checks" / "pipeline_setup.py"
SETUP = ROOT / ".circleci" / "config.yml"
CONTINUE = ROOT / ".circleci" / "continue_config.yml"
if not SCRIPT.is_file():
    # The `tests` Docker stages copy tests/ but not scripts/; run-linter runs these.
    pytest.skip("scripts/image_checks is not in this checkout", allow_module_level=True)

spec = importlib.util.spec_from_file_location("layer3_pipeline_setup", SCRIPT)
setup = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = setup
spec.loader.exec_module(setup)

ALL_TARGETS = ["generic", "cloudrun", "lambda", "azure"]


def _impact(platforms, types, **extra):
    return {
        "schema_version": 1,
        "packaging_changed": True,
        "image_targets": ["lambda"],
        "platforms": platforms,
        "connection_types": types,
        **extra,
    }


def _selection(impact=None, packaging=("requirements.txt",)):
    return setup.Selection(["lambda"], "test", impact, list(packaging))


# -- selection -------------------------------------------------------------------------


def test_selects_impact_map_platforms_and_types():
    layer3 = setup.select_layer3(
        True,
        "branch",
        False,
        _selection(_impact(["aws"], ["sql-server", "postgres"])),
        ["aws"],
    )
    assert layer3.platforms == ["aws"]
    assert layer3.parameters() == {
        "layer3_platforms": "aws",
        "layer3_connection_types": "sql-server,postgres",
    }


@pytest.mark.parametrize(
    "enabled,kind,fork,reason",
    [
        (False, "branch", False, "layer3_enabled is false"),
        (True, "protected", False, "protected build"),
        (True, "tag", False, "tag build"),
        (True, "branch", True, "fork pull request"),
    ],
)
def test_off(enabled, kind, fork, reason):
    layer3 = setup.select_layer3(
        enabled, kind, fork, _selection(_impact(["aws"], ["postgres"])), ["aws"]
    )
    assert layer3.platforms == [] and reason in layer3.reason
    assert layer3.parameters() == {
        "layer3_platforms": "",
        "layer3_connection_types": "",
    }


def test_no_packaging_change_is_off():
    assert (
        setup.select_layer3(
            True, "branch", False, _selection(packaging=()), ["aws"]
        ).platforms
        == []
    )
    assert setup.select_layer3(True, "branch", False, None, ["aws"]).platforms == []


UNTRUSTED_BRANCHES = [
    ("dependabot/pip/requests-2.32.4", "dependabot/"),
    ("mcd-claude-orchestrator/yet-1-fix", "mcd-claude-orchestrator/"),
    ("tank/bump-deps", "tank/"),
    ("rybot/cleanup", "rybot/"),
]


def test_untrusted_prefixes_are_the_ones_the_roles_trust_excludes():
    # Security's trust policy for the Layer 3 roles: Dependabot and the AI-agent branches.
    assert setup.UNTRUSTED_BRANCH_PREFIXES == (
        "dependabot/",
        "mcd-claude-orchestrator/",
        "tank/",
        "rybot/",
    )


@pytest.mark.parametrize("branch,prefix", UNTRUSTED_BRANCHES)
def test_untrusted_branch_is_off(branch, prefix):
    # The Layer 3 roles' trust excludes these branches: the jobs could not assume them.
    selection = _selection(_impact(["aws"], ["postgres"]))
    layer3 = setup.select_layer3(
        True,
        "branch",
        False,
        selection,
        ["aws"],
        untrusted_prefix=setup.untrusted_branch_prefix(branch),
    )
    assert layer3.platforms == [] and layer3.connection_types == []
    assert layer3.reason == (
        f"{prefix}* branch (excluded from the Layer 3 roles' trust)"
    )
    on = setup.select_layer3(True, "branch", False, selection, ["aws"])
    assert on.platforms == ["aws"] and on.reason == "impact map selection"


@pytest.mark.parametrize(
    "enabled,kind,fork,reason",
    [
        (False, "branch", False, "layer3_enabled is false"),
        (True, "protected", False, "protected build"),
        (True, "branch", True, "fork pull request"),
    ],
)
def test_untrusted_check_comes_after_enabled_kind_and_fork(enabled, kind, fork, reason):
    layer3 = setup.select_layer3(
        enabled,
        kind,
        fork,
        _selection(_impact(["aws"], ["postgres"])),
        ["aws"],
        untrusted_prefix="tank/",
    )
    assert layer3.platforms == [] and reason in layer3.reason


def test_untrusted_check_comes_before_the_packaging_check():
    layer3 = setup.select_layer3(
        True,
        "branch",
        False,
        _selection(packaging=()),
        ["aws"],
        untrusted_prefix="rybot/",
    )
    assert "rybot/* branch" in layer3.reason


@pytest.mark.parametrize(
    "branch,expected",
    UNTRUSTED_BRANCHES
    + [
        ("dependabot/docker/python-3.12", "dependabot/"),
        ("fbenitez/dependabot/fix", None),
        ("fbenitez/tank/fix", None),
        ("dependabot", None),
        ("tank", None),
        ("tanker/x", None),
        ("rybot-fix", None),
        ("mcd-claude-orchestrator", None),
        ("feature", None),
        ("", None),
        (None, None),
    ],
)
def test_untrusted_branch_prefix(branch, expected):
    assert setup.untrusted_branch_prefix(branch) == expected


def test_missing_impact_map_runs_everything_wired():
    layer3 = setup.select_layer3(True, "branch", False, _selection(None), ["aws"])
    assert layer3.platforms == ["aws"] and layer3.connection_types == ["all"]
    assert "fail-open" in layer3.reason and "not wired yet: gcp, azure" in layer3.reason


def test_malformed_impact_fields_fail_open():
    impact = _impact("aws", None)
    layer3 = setup.select_layer3(True, "branch", False, _selection(impact), ["aws"])
    assert layer3.platforms == ["aws"] and layer3.connection_types == ["all"]


def test_unwired_platform_only_is_off():
    layer3 = setup.select_layer3(
        True, "branch", False, _selection(_impact(["gcp"], ["bigquery"])), ["aws"]
    )
    assert layer3.platforms == [] and "not wired yet: gcp" in layer3.reason


def test_no_connection_type_is_off():
    layer3 = setup.select_layer3(
        True, "branch", False, _selection(_impact(["aws"], [])), ["aws"]
    )
    assert layer3.platforms == [] and "no connection type" in layer3.reason


def test_connection_types_are_sanitized_and_deduplicated():
    impact = _impact(
        ["aws"], ["postgres", "x; rm -rf /", "postgres", 3, "Snowflake", "sql-server"]
    )
    layer3 = setup.select_layer3(True, "branch", False, _selection(impact), ["aws"])
    assert layer3.connection_types == ["postgres", "sql-server"]


# -- rendering -------------------------------------------------------------------------

TEMPLATE = textwrap.dedent(
    """\
    jobs:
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
      # layer3:begin aws
      - layer3-build-push-aws
      - layer3-run-aws
      # layer3:end aws
      - summary:
          requires:
            - layer3-run-aws  # layer3:aws
            - image-check-lambda  # image-check:lambda
    """
)


def test_render_layer3_markers():
    on = setup.render(TEMPLATE, ["lambda"], ["aws"])
    off = setup.render(TEMPLATE, ["lambda"], [])
    assert on.count("layer3-run-aws") == 2 and "layer3-build-push-aws" in on
    assert "layer3" not in off and "image-check-lambda" in off
    assert setup.render(TEMPLATE, ["lambda"]) == off
    assert setup.wired_platforms(TEMPLATE) == ["aws"]


@pytest.mark.parametrize(
    "template,error",
    [
        (TEMPLATE.replace("begin aws", "begin mars"), "unknown Layer 3 platform"),
        (
            TEMPLATE.replace("# layer3:end aws\n", ""),
            "does not close|never closed|opened inside",
        ),
        (
            TEMPLATE.replace("# layer3:end aws", "# image-check:end aws"),
            "does not close",
        ),
        (TEMPLATE.replace("# layer3:aws", "# layer3:gcpx"), "unknown Layer 3 platform"),
    ],
)
def test_render_rejects_bad_layer3_markers(template, error):
    with pytest.raises(ValueError, match=error):
        setup.render(template, ALL_TARGETS, ["aws"])


def _workflow_jobs(config):
    workflow = config[config.index("\nworkflows:") :]
    return set(re.findall(r"^\s+name: (layer3-\S+)$", workflow, flags=re.M))


def test_real_config_without_layer3_has_no_layer3_jobs():
    out = setup.render(CONTINUE.read_text(), ALL_TARGETS, [])
    assert _workflow_jobs(out) == set()
    assert "apollo-agent-layer3" not in out[out.index("\nworkflows:") :]


def test_real_config_with_layer3_aws():
    template = CONTINUE.read_text()
    assert setup.wired_platforms(template) == ["aws"]
    out = setup.render(template, ["lambda"], ["aws"])
    assert _workflow_jobs(out) == {"layer3-build-push-aws", "layer3-run-aws"}
    workflow = out[out.index("\nworkflows:") :]
    build_ok = workflow[workflow.index("- build-ok:") :]
    assert "layer3" not in build_ok


def _ignore_regex(prefix):
    """CircleCI branch filter for every branch under `prefix` (which ends with "/")."""
    assert prefix.endswith("/")
    return "/^" + prefix[:-1] + "\\/.*/"


@pytest.mark.parametrize("job", ["layer3-build-push-aws", "layer3-run-aws"])
def test_layer3_jobs_ignore_branches_the_roles_do_not_trust(job):
    config = CONTINUE.read_text()
    block = config[
        config.index("# layer3:begin aws") : config.index("# layer3:end aws")
    ]
    entry = re.split(r"(?m)^      - layer3-", block[block.index(f"name: {job}\n") :])[0]
    ignored = re.findall(
        r"(?m)^\s+- (\S+)$", entry[entry.index("ignore:") :].split("\n", 1)[1]
    )
    # Derived from the setup's list: a prefix added in one place only fails here.
    assert ignored == [
        *setup.UNCHECKED_BRANCHES,
        _ignore_regex(setup.QUEUE_PREFIX),
        "/^pull\\/.*/",
        *(_ignore_regex(prefix) for prefix in setup.UNTRUSTED_BRANCH_PREFIXES),
    ]
    assert len(ignored) == len(set(ignored))


# -- the job scripts keep secrets out of the public log --------------------------------


def _job(config, name):
    start = config.index(f"\n  {name}:\n")
    end = re.search(r"\n  \S[^\n]*:\n", config[start + 1 :])
    return config[start : start + 1 + (end.start() if end else len(config))]


@pytest.mark.parametrize("job", ["layer3-build-push", "layer3-run"])
def test_layer3_jobs_never_expose_logs(job):
    body = _job(CONTINUE.read_text(), job)
    for forbidden in (
        "set -x",
        "store_artifacts",
        "terraform",
        "cat ",
    ):
        assert forbidden not in body, forbidden
    assert body.count("-- docker push") == body.count("docker push")


def _steps(body):
    """The job's steps, each from its `      - ` line to the next one, without comments."""
    lines = body[body.index("\n    steps:\n") :].split("\n")
    text = "\n".join(line for line in lines if not line.lstrip().startswith("#"))
    return re.split(r"(?m)^      - ", text)[1:]


def _step(body, name):
    found = [s for s in _steps(body) if f"name: {name}\n" in s]
    assert len(found) == 1, name
    return found[0]


def test_build_job_persists_only_the_branch_image_record():
    body = _job(CONTINUE.read_text(), "layer3-build-push")
    steps_ = _steps(body)
    persist = [s for s in steps_ if s.startswith("persist_to_workspace:")]
    # .l3 also holds docker logs that name the registry: only the record leaves the job.
    assert [s.split() for s in persist] == [
        ["persist_to_workspace:", "root:", ".l3", "paths:", "-", "branch-image.json"]
    ]
    assert "attach_workspace" not in body
    record = _step(body, "Record the pushed branch image's digest")
    assert "ci_steps.py record-image --repository-env L3_IMAGE_REPOSITORY" in record
    assert '--tag "$NEXT_VERSION"' in record
    assert '--push-log "$L3_DIR/push-branch.log"' in record
    assert '--out "$L3_DIR/branch-image.json"' in record
    names = [s.split("\n", 1)[0] for s in steps_]
    push = next(i for i, s in enumerate(steps_) if "name: Push the branch image" in s)
    assert steps_.index(record) == push + 1
    assert names[push + 2] == "persist_to_workspace:"


def test_run_job_attaches_the_workspace_and_persists_nothing():
    body = _job(CONTINUE.read_text(), "layer3-run")
    steps_ = _steps(body)
    assert "persist_to_workspace" not in body
    attach = [s for s in steps_ if s.startswith("attach_workspace:")]
    assert [s.split() for s in attach] == [["attach_workspace:", "at:", ".l3"]]
    assert steps_.index(attach[0]) < steps_.index(
        _step(body, "Reset the agent to the latest release image")
    )


def test_layer3_run_has_no_terraform_and_no_raw_aws_calls():
    body = _job(CONTINUE.read_text(), "layer3-run")
    assert "terraform" not in body.lower()  # option B: humans apply the stack
    assert not re.search(r"^\s*aws ", body, flags=re.M)
    assert body.count("ci_steps.py update-image") == 2
    # the release digest is checked before the reset
    assert body.index("verify-release") < body.index("Reset the agent")


@pytest.mark.parametrize(
    "step,record,tag",
    [
        ("Reset the agent to the latest release image", "release", "$L3_RELEASE"),
        ("Upgrade the agent to the branch image", "branch", "$NEXT_VERSION"),
    ],
)
def test_run_job_updates_the_function_by_digest_never_by_tag(step, record, tag):
    # Security: UpdateFunctionCode by image digest. rc tags stay mutable, so another
    # branch could repoint one between push and update.
    text = _step(_job(CONTINUE.read_text(), "layer3-run"), step)
    assert text.count("ci_steps.py update-image") == 1
    assert (
        f'digest=$("$L3_PY" scripts/layer3/ci_steps.py image-digest '
        f'--file "$L3_DIR/{record}-image.json" --expect-tag "{tag}")' in text
    )
    update = text[text.index("ci_steps.py update-image") :]
    assert '--digest "$digest"' in update
    assert f'--label "{tag}"' in update
    assert "--tag" not in update
    assert "$L3_IMAGE_REPOSITORY:" not in text  # no <repository>:<tag> reference


def test_run_job_resets_to_the_digest_verify_release_checked():
    body = _job(CONTINUE.read_text(), "layer3-run")
    verify = _step(body, "Check the release image is the published one")
    assert '--digest-out "$L3_DIR/release-image.json"' in verify
    assert body.count("release-image.json") == 2  # written there, read by the reset


def test_run_job_health_expects_the_branch_image_digest():
    body = _job(CONTINUE.read_text(), "layer3-run")
    health = _step(body, "Agent health (expect the branch version, build and image)")
    assert (
        'image-digest --file "$L3_DIR/branch-image.json" --expect-tag "$NEXT_VERSION")'
        in health
    )
    assert '--expect-image-digest "$digest"' in health
    assert '--expect-version "$NEXT_VERSION"' in health
    assert "--expect-build << pipeline.number >>" in health
    assert "--expect-image-tag" not in body


def test_layer3_run_releases_the_lease_always():
    body = _job(CONTINUE.read_text(), "layer3-run")
    release = body[body.index("name: Release the test agent lease") :]
    assert "when: always" in release.split("command:")[0]
    assert "background: true" in body
    assert body.count("- layer3-lease-check") >= 4


def test_context_variables_are_documented():
    config = CONTINUE.read_text()
    body = _job(config, "layer3-build-push") + _job(config, "layer3-run")
    body += config[
        config.index("# layer3:begin aws") : config.index("# layer3:end aws")
    ]
    docs = (ROOT / "docs" / "layer3.md").read_text()
    names = set(re.findall(r"\b((?:L3|MCD_API|AWS_REGION)_?[A-Za-z0-9_]*)\b", body))
    names -= {
        "L3_DIR",
        "L3_PY",
        "L3_RELEASE",
        "L3_STACK",
        "L3_IMAGE_REPOSITORY",
        "L3_AGENT_ID",
    }
    missing = sorted(n for n in names if n not in docs)
    assert not missing, missing


# -- end to end: the setup script writes the continuation parameters -------------------


def _git(cwd, *args):
    subprocess.run(["git", *args], cwd=cwd, check=True, capture_output=True)


STUB_IMPACT_MAP = textwrap.dedent(
    """\
    import argparse, json
    p = argparse.ArgumentParser()
    p.add_argument("--base"); p.add_argument("--head"); p.add_argument("--format", default="json")
    a = p.parse_args()
    if a.format == "json":
        print(json.dumps({"schema_version": 1, "packaging_changed": True,
            "changed_files": ["requirements.txt"], "changed_packages": [],
            "image_targets": ["lambda"], "platforms": ["aws", "gcp"],
            "connection_types": ["sql-server"], "manual_checks": [], "unmapped_packages": []}))
    """
)


@pytest.fixture
def repo(tmp_path):
    origin = tmp_path / "origin"
    origin.mkdir()
    _git(origin, "init", "-q", "-b", "main")
    _git(origin, "config", "user.email", "t@example.com")
    _git(origin, "config", "user.name", "t")
    (origin / "requirements.txt").write_text("pyodbc==5.1.0\n")
    (origin / "scripts").mkdir()
    (origin / "scripts" / "impact_map.py").write_text(STUB_IMPACT_MAP)
    _git(origin, "add", ".")
    _git(origin, "commit", "-q", "-m", "init")
    clone = tmp_path / "clone"
    _git(tmp_path, "clone", "-q", str(origin), str(clone))
    _git(clone, "config", "user.email", "t@example.com")
    _git(clone, "config", "user.name", "t")
    _git(clone, "checkout", "-q", "-b", "feature")
    (clone / "template.yml").write_text(TEMPLATE)
    return clone


def _run(repo, enabled, env):
    full_env = {k: v for k, v in os.environ.items() if not k.startswith("CIRCLE_")}
    full_env.update(env)
    proc = subprocess.run(
        [
            sys.executable,
            str(SCRIPT),
            "--template",
            "template.yml",
            "--out",
            "out.yml",
            "--layer3-enabled",
            enabled,
            "--parameters-out",
            "params.json",
        ],
        cwd=repo,
        env=full_env,
        capture_output=True,
        text=True,
    )
    assert proc.returncode == 0, proc.stderr
    return (
        (repo / "out.yml").read_text(),
        json.loads((repo / "params.json").read_text()),
        proc.stderr,
    )


def _change_packaging(repo):
    (repo / "requirements.txt").write_text("pyodbc==5.2.0\n")
    _git(repo, "commit", "-qam", "bump")


def test_e2e_enabled_packaging_branch(repo):
    _change_packaging(repo)
    out, params, log = _run(repo, "true", {"CIRCLE_BRANCH": "feature"})
    assert "layer3-run-aws" in out
    assert params == {
        "layer3_platforms": "aws",
        "layer3_connection_types": "sql-server",
    }
    assert "layer 3: aws (impact map selection; not wired yet: gcp)" in log


def _declared_default(config):
    """The declared default of the layer3_enabled pipeline parameter in a CircleCI config.

    Read from the text: the bare venv these tests run in on CI has no YAML parser."""
    text = config.read_text()
    # The top-level parameters block, then the parameter's own block, wherever it is in it.
    parameters = re.search(
        r"^parameters:[ \t]*(?:#.*)?\n((?:(?:[ \t]+.*)?\n)+)", text, re.M
    )
    assert parameters, f"{config.name} has no pipeline parameters"
    block = re.search(
        r"^  layer3_enabled:[ \t]*(?:#.*)?\n((?:(?: {3,}.*)?\n)+)",
        parameters.group(1),
        re.M,
    )
    assert block, f"{config.name} does not declare layer3_enabled"
    default = re.search(
        r"^    default:[ \t]*(true|false)[ \t]*(?:#.*)?$", block.group(1), re.M
    )
    assert default, f"{config.name}: layer3_enabled has no boolean default"
    return default.group(1)


def test_layer3_is_on_by_default():
    # Layer 3 is on for every org packaging branch. Switching it off is a deliberate change:
    # it has to change this test too (docs/layer3.md, "Switching it off").
    assert _declared_default(SETUP) == "true"
    # What the default reaches: the setup hands the parameter to the script as is. What the
    # script then keeps and removes with "true" is what the e2e tests around this one check.
    assert (
        "--layer3-enabled << pipeline.parameters.layer3_enabled >> \\\n"
        in SETUP.read_text()
    )


def test_continuation_declares_the_setup_default():
    # The continuation never reads layer3_enabled; it declares it because a pipeline
    # triggered with the parameter passes it on. Two different defaults would read as two
    # different states.
    assert _declared_default(CONTINUE) == _declared_default(SETUP)
    assert "pipeline.parameters.layer3_enabled" not in CONTINUE.read_text()


def test_e2e_without_the_flag_is_off(repo):
    # The script's own default stays off: only the setup config turns Layer 3 on.
    _change_packaging(repo)
    parser_default = subprocess.run(
        [sys.executable, str(SCRIPT), "--template", "template.yml", "--out", "out.yml"],
        cwd=repo,
        env={
            **{k: v for k, v in os.environ.items() if not k.startswith("CIRCLE_")},
            "CIRCLE_BRANCH": "feature",
        },
        capture_output=True,
        text=True,
    )
    assert parser_default.returncode == 0, parser_default.stderr
    assert "layer3_enabled is false" in parser_default.stderr
    assert "layer3" not in (repo / "out.yml").read_text()


def test_e2e_disabled(repo):
    _change_packaging(repo)
    out, params, log = _run(repo, "false", {"CIRCLE_BRANCH": "feature"})
    assert "layer3" not in out
    assert params == {"layer3_platforms": "", "layer3_connection_types": ""}
    assert "layer3_enabled is false" in log


def test_e2e_code_only(repo):
    (repo / "app.py").write_text("x = 1\n")
    _git(repo, "add", ".")
    _git(repo, "commit", "-qm", "code")
    out, params, _ = _run(repo, "true", {"CIRCLE_BRANCH": "feature"})
    assert "layer3" not in out and params["layer3_platforms"] == ""


@pytest.mark.parametrize("branch,prefix", UNTRUSTED_BRANCHES)
def test_e2e_untrusted_branch_keeps_the_image_checks(repo, branch, prefix):
    _change_packaging(repo)
    out, params, log = _run(repo, "true", {"CIRCLE_BRANCH": branch})
    # Layers 1 and 2 still run on these branches.
    assert "layer3" not in out and "image-check-lambda" in out
    assert "image checks: lambda" in log
    assert params == {"layer3_platforms": "", "layer3_connection_types": ""}
    assert (
        f"layer 3: none ({prefix}* branch (excluded from the Layer 3 roles' trust))"
        in log
    )


@pytest.mark.parametrize(
    "env",
    [
        {"CIRCLE_BRANCH": "dev"},
        {"CIRCLE_BRANCH": "main"},
        {"CIRCLE_BRANCH": "gh-readonly-queue/main/pr-1-abc"},
        {"CIRCLE_TAG": "v1.2.3"},
        {"CIRCLE_BRANCH": "pull/123"},
        {"CIRCLE_BRANCH": "feature", "CIRCLE_PR_REPONAME": "apollo-agent"},
    ],
)
def test_e2e_never_on_protected_or_fork_builds(repo, env):
    _change_packaging(repo)
    out, params, _ = _run(repo, "true", env)
    assert "layer3" not in out and params["layer3_platforms"] == ""
