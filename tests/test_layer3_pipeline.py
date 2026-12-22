"""Layer 3 selection in scripts/image_checks/pipeline_setup.py and the Layer 3 CI config."""

import dataclasses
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

ALL_TARGETS = ["proxied", "cloudrun", "lambda", "azure"]


def _impact(platforms, types, **extra):
    return {
        "schema_version": 1,
        "packaging_changed": True,
        "image_targets": ["lambda"],
        "platforms": platforms,
        "connection_types": types,
        **extra,
    }


def _selection(impact=None, packaging=("requirements.txt",), layer3_files=()):
    return setup.Selection(
        ["lambda"], "test", impact, list(packaging), layer3_files=list(layer3_files)
    )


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


def test_merge_queue_follows_the_branch_rules_and_is_required():
    selection = _selection(_impact(["aws"], ["postgres"]))
    queue = setup.select_layer3(True, "queue", False, selection, ["aws"])
    branch = setup.select_layer3(True, "branch", False, selection, ["aws"])
    assert queue.platforms == branch.platforms == ["aws"]
    assert queue.parameters() == branch.parameters()
    assert queue.required and not branch.required


@pytest.mark.parametrize(
    "enabled,selection,reason",
    [
        (False, _selection(_impact(["aws"], ["postgres"])), "layer3_enabled is false"),
        (True, _selection(packaging=()), "no packaging change"),
        (True, None, "no packaging change"),
        (True, _selection(_impact(["gcp"], ["bigquery"])), "no wired platform"),
        (True, _selection(_impact(["aws"], [])), "no connection type"),
    ],
)
def test_merge_queue_without_layer3_requires_nothing(enabled, selection, reason):
    layer3 = setup.select_layer3(enabled, "queue", False, selection, ["aws"])
    assert layer3.platforms == [] and not layer3.required
    assert reason in layer3.reason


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


# -- Layer 3's own code ----------------------------------------------------------------


@pytest.mark.parametrize(
    "path,own",
    [
        ("scripts/layer3/ci_steps.py", True),
        ("scripts/layer3/agent_lease.py", True),
        ("scripts/layer3/mc_check.py", True),
        ("scripts/layer3/expected_warnings.toml", True),
        ("scripts/layer3/new/helper.py", True),
        ("scripts/layer3/README.md", False),
        ("scripts/layer3x/ci_steps.py", False),
        ("other/scripts/layer3/ci_steps.py", False),
        ("tests/test_layer3_pipeline.py", False),
        ("docs/layer3.md", False),
        # Not a trigger: a .circleci-only change is how Layer 3 is switched off for the
        # queue (docs/layer3.md, "Switching it off").
        (".circleci/config.yml", False),
        (".circleci/continue_config.yml", False),
        ("scripts/image_checks/pipeline_setup.py", False),
        ("requirements.txt", False),
    ],
)
def test_layer3_files(path, own):
    assert setup.is_layer3_file(path) == own
    # Never a packaging change because of it: the image checks and the impact map don't
    # run for Layer 3's own code.
    if own:
        assert not setup.is_packaging_file(path) and not setup.is_slim_file(path)


OWN = ("scripts/layer3/ci_steps.py",)


@pytest.mark.parametrize("kind", ["branch", "queue"])
@pytest.mark.parametrize(
    "impact,packaging",
    [
        (None, ()),
        # With a packaging change too: the map's narrower selection does not apply.
        (_impact(["gcp"], ["bigquery"]), ("requirements.txt",)),
        (_impact(["aws"], ["postgres"]), ("requirements.txt",)),
        (_impact(["aws"], []), ("requirements.txt",)),
    ],
)
def test_own_code_change_runs_everything_wired(kind, impact, packaging):
    selection = _selection(impact, packaging, OWN)
    layer3 = setup.select_layer3(True, kind, False, selection, ["aws"])
    assert layer3.platforms == ["aws"] and layer3.connection_types == ["all"]
    assert layer3.required == (kind == "queue")
    assert "Layer 3's own code changed (scripts/layer3/ci_steps.py)" in layer3.reason


@pytest.mark.parametrize(
    "enabled,kind,fork,prefix,reason",
    [
        (False, "queue", False, None, "layer3_enabled is false"),
        (False, "branch", False, None, "layer3_enabled is false"),
        (True, "protected", False, None, "protected build"),
        (True, "tag", False, None, "tag build"),
        (True, "branch", True, None, "fork pull request"),
        (True, "branch", False, "tank/", "tank/* branch"),
    ],
)
def test_own_code_change_does_not_widen_who_runs_layer3(
    enabled, kind, fork, prefix, reason
):
    layer3 = setup.select_layer3(
        enabled,
        kind,
        fork,
        _selection(None, (), OWN),
        ["aws"],
        untrusted_prefix=prefix,
    )
    assert layer3.platforms == [] and not layer3.required
    assert reason in layer3.reason


def test_own_code_change_with_no_wired_platform_requires_nothing():
    layer3 = setup.select_layer3(True, "queue", False, _selection(None, (), OWN), [])
    assert layer3.platforms == [] and not layer3.required


# -- the merge queue: values of the impact map that can't be used ----------------------


@pytest.mark.parametrize(
    "platforms,types",
    [
        (["AWS"], ["postgres"]),
        (["aws"], ["sql_server", "Postgres"]),
        (["AWS"], ["sql_server"]),
        # One value dropped is enough: what it stood for would not be validated.
        (["aws"], ["postgres", "sql_server"]),
        (["aws", "Azure"], ["postgres"]),
        (["aws"], ["postgres", 3]),
        (["aws", None], ["postgres"]),
    ],
)
def test_queue_runs_everything_when_the_map_has_values_it_cannot_use(platforms, types):
    selection = _selection(_impact(platforms, types))
    layer3 = setup.select_layer3(True, "queue", False, selection, ["aws"])
    assert layer3.platforms == ["aws"] and layer3.connection_types == ["all"]
    assert layer3.required
    assert "values the setup cannot use" in layer3.reason
    assert "a required check is not skipped" in layer3.reason


@pytest.mark.parametrize(
    "platforms,types,expected",
    [
        (["AWS"], ["postgres"], ([], [])),
        (["aws"], ["sql_server", "Postgres"], ([], [])),
        (["aws"], ["postgres", "sql_server"], (["aws"], ["postgres"])),
    ],
)
def test_branch_keeps_dropping_values_it_cannot_use(platforms, types, expected):
    # Unchanged on a branch, where nothing waits for Layer 3.
    selection = _selection(_impact(platforms, types))
    layer3 = setup.select_layer3(True, "branch", False, selection, ["aws"])
    assert (layer3.platforms, layer3.connection_types) == expected
    assert not layer3.required


@pytest.mark.parametrize(
    "platforms,types,reason",
    [
        # What the map itself says is still believed in the queue.
        ([], ["postgres"], "no wired platform"),
        (["gcp"], ["bigquery"], "no wired platform"),
        (["aws"], [], "no connection type"),
    ],
)
def test_queue_still_believes_a_usable_map(platforms, types, reason):
    selection = _selection(_impact(platforms, types))
    layer3 = setup.select_layer3(True, "queue", False, selection, ["aws"])
    assert layer3.platforms == [] and not layer3.required
    assert reason in layer3.reason
    assert "cannot use" not in layer3.reason


def test_queue_duplicates_in_the_map_are_not_unusable_values():
    selection = _selection(_impact(["aws", "aws"], ["postgres", "postgres"]))
    layer3 = setup.select_layer3(True, "queue", False, selection, ["aws"])
    assert layer3.connection_types == ["postgres"]
    assert layer3.reason == "impact map selection"


# -- the merge queue is never a fork ---------------------------------------------------


def test_fork_flag_does_not_switch_layer3_off_in_the_queue():
    # A gh-readonly-queue/* branch is created by GitHub in this repository.
    selection = _selection(_impact(["aws"], ["postgres"]))
    queue = setup.select_layer3(True, "queue", True, selection, ["aws"])
    assert queue.platforms == ["aws"] and queue.required
    branch = setup.select_layer3(True, "branch", True, selection, ["aws"])
    assert branch.platforms == [] and "fork pull request" in branch.reason


# -- rendering -------------------------------------------------------------------------

TEMPLATE = textwrap.dedent(
    """\
    jobs:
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
      # layer3:begin aws
      - layer3-build-push-aws
      - layer3-run-aws
      # layer3:end aws
      - summary:
          requires:
            - layer3-run-aws  # layer3:aws
            - image-check-lambda  # image-check:lambda
      - gate:
          requires:
            - run-linter
            - layer3-run-aws  # layer3-required:aws
    """
)


def test_render_layer3_markers():
    on = setup.render(TEMPLATE, ["lambda"], ["aws"])
    off = setup.render(TEMPLATE, ["lambda"], [])
    assert on.count("layer3-run-aws") == 2 and "layer3-build-push-aws" in on
    assert "layer3" not in off and "image-check-lambda" in off
    assert setup.render(TEMPLATE, ["lambda"]) == off
    assert setup.wired_platforms(TEMPLATE) == ["aws"]


def _gate(out):
    return out[out.index("- gate:") :].splitlines()[2:]


def test_render_layer3_required_marker():
    required = setup.render(TEMPLATE, ["lambda"], ["aws"], layer3_required=["aws"])
    assert _gate(required) == [
        "        - run-linter",
        "        - layer3-run-aws  # layer3-required:aws",
    ]
    # Not required: the jobs stay, the gate's line goes.
    for not_required in (
        setup.render(TEMPLATE, ["lambda"], ["aws"]),
        setup.render(TEMPLATE, ["lambda"], ["aws"], layer3_required=[]),
    ):
        assert "layer3-build-push-aws" in not_required
        assert _gate(not_required) == ["        - run-linter"]
    # Never a requires on a removed job.
    removed = setup.render(TEMPLATE, ["lambda"], [], layer3_required=["aws"])
    assert "layer3" not in removed
    assert _gate(removed) == ["        - run-linter"]


@pytest.mark.parametrize(
    "template,error",
    [
        (
            TEMPLATE.replace("# layer3-required:aws", "# layer3-required:mars"),
            "unknown Layer 3 platform",
        ),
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
    # Not required on a feature branch.
    assert "layer3" not in _entries(out)["build-ok"]
    assert "layer3-run-aws" not in _requires(out)["build-ok"]


def test_real_config_with_layer3_aws_required():
    # What a merge-queue build with a packaging change gets.
    out = setup.render(CONTINUE.read_text(), [], ["aws"], layer3_required=["aws"])
    assert _workflow_jobs(out) == {"layer3-build-push-aws", "layer3-run-aws"}
    requires = _requires(out)
    assert "layer3-run-aws" in requires["build-ok"]
    # Layer 3 and the queue's own jobs don't wait for each other.
    assert requires["layer3-build-push-aws"] == ["run-linter"]
    assert requires["layer3-run-aws"] == ["layer3-build-push-aws"]
    waiting_on_layer3 = [
        name for name, needs in requires.items() if any("layer3" in n for n in needs)
    ]
    assert sorted(waiting_on_layer3) == ["build-ok", "layer3-run-aws"]
    _assert_requires_exist(out)


def test_real_config_never_requires_a_removed_layer3_job():
    out = setup.render(CONTINUE.read_text(), [], [], layer3_required=["aws"])
    assert _workflow_jobs(out) == set()
    assert not any("layer3" in name for name in _requires(out)["build-ok"])
    _assert_requires_exist(out)


def test_real_config_has_one_required_line_per_wired_platform():
    template = CONTINUE.read_text()
    build_ok = _entries(template)["build-ok"]
    assert re.findall(r"- (\S+)  # layer3-required:(\S+)", build_ok) == [
        (f"layer3-run-{platform}", platform)
        for platform in setup.wired_platforms(template)
    ]
    assert template.count("layer3-required:") == len(setup.wired_platforms(template))


def _entries(config):
    """{job name: text of its entry} for the build-and-deploy workflow of a config.

    Read from the text: the bare venv these tests run in on CI has no YAML parser."""
    workflow = config[config.index("\n  build-and-deploy:\n") + 1 :]
    # Up to the next workflow (slim-nightly has jobs of the same names).
    following = re.search(r"(?m)^  \S[^\n]*:\n", workflow.split("\n", 1)[1])
    if following:
        workflow = workflow[: workflow.index("\n") + 1 + following.start()]
    entries = {}
    for chunk in re.split(r"(?m)^      - ", workflow)[1:]:
        named = re.search(r"(?m)^          name: (\S+)$", chunk)
        name = named.group(1) if named else re.match(r"[a-z0-9-]+", chunk).group(0)
        assert name not in entries, f"two entries named {name}"
        entries[name] = chunk
    return entries


def _requires(config):
    """{job name: the names in its `requires`} for the build-and-deploy workflow."""
    result = {}
    for name, entry in _entries(config).items():
        needs, inside = [], False
        for line in entry.splitlines():
            if line.lstrip().startswith("#"):
                continue
            item = re.match(r"^            - (\S+)", line)
            if inside and item:
                needs.append(item.group(1))
            else:
                inside = line.startswith("          requires:")
        result[name] = needs
    return result


def _assert_requires_exist(config):
    """Every `requires` names a job of the workflow, and the text is well formed enough
    for that to mean something: no markers left, no tabs, the entries all parsed."""
    assert "\t" not in config
    assert not re.search(r"(image-check|layer3|slim):(begin|end)", config)
    requires = _requires(config)
    assert {"run-linter", "run-test-docker", "build-ok"} <= set(requires)
    for name, needs in requires.items():
        missing = [n for n in needs if n not in requires]
        assert (
            not missing
        ), f"{name} requires jobs that are not in the workflow: {missing}"
        assert len(needs) == len(set(needs)), name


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
    # The merge queue is not in it: Layer 3 runs there too.
    assert _ignore_regex(setup.QUEUE_PREFIX) not in ignored
    assert "only:" not in entry and "tags:" not in entry
    assert ignored == [
        *setup.UNCHECKED_BRANCHES,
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


def _run(repo, enabled, env, *extra):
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
            *extra,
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
        {"CIRCLE_TAG": "v1.2.3"},
        {"CIRCLE_BRANCH": "pull/123"},
        {"CIRCLE_BRANCH": "feature", "CIRCLE_PR_REPONAME": "apollo-agent"},
    ],
)
def test_e2e_never_on_protected_or_fork_builds(repo, env):
    _change_packaging(repo)
    out, params, _ = _run(repo, "true", env)
    assert "layer3" not in out and params["layer3_platforms"] == ""


# -- end to end: the merge queue -------------------------------------------------------

QUEUE = {"CIRCLE_BRANCH": "gh-readonly-queue/main/pr-1-abc"}
ON = {"layer3_platforms": "aws", "layer3_connection_types": "sql-server"}
OFF = {"layer3_platforms": "", "layer3_connection_types": ""}


def _change_code(repo):
    (repo / "app.py").write_text("x = 1\n")
    _git(repo, "add", ".")
    _git(repo, "commit", "-qm", "code")


def test_e2e_queue_with_a_packaging_change_is_required(repo):
    _change_packaging(repo)
    out, params, log = _run(repo, "true", QUEUE, "--checklist", "checklist.md")
    assert params == ON
    assert "layer3-build-push-aws" in out
    assert _gate(out) == [
        "        - run-linter",
        "        - layer3-run-aws  # layer3-required:aws",
    ]
    assert "image checks: none (queue build: its build jobs check every image" in log
    assert (
        "layer 3: aws (impact map selection; not wired yet: gcp); "
        "connection types: sql-server; required by build-ok" in log
    )
    # No image-check job and no checklist for the PR comment: those are for branches.
    assert "image-check-lambda" not in out
    assert not (repo / "checklist.md").exists()


def test_e2e_branch_with_a_packaging_change_is_not_required(repo):
    _change_packaging(repo)
    out, params, log = _run(repo, "true", {"CIRCLE_BRANCH": "feature"})
    assert params == ON and "layer3-build-push-aws" in out
    assert _gate(out) == ["        - run-linter"]
    assert "required by build-ok" not in log


def test_e2e_queue_without_a_packaging_change(repo):
    _change_code(repo)
    out, params, log = _run(repo, "true", QUEUE)
    assert "layer3" not in out and params == OFF
    assert _gate(out) == ["        - run-linter"]
    assert "layer 3: none (no packaging change)" in log


def test_e2e_queue_disabled(repo):
    _change_packaging(repo)
    out, params, log = _run(repo, "false", QUEUE)
    assert "layer3" not in out and params == OFF
    assert _gate(out) == ["        - run-linter"]
    assert "layer 3: none (layer3_enabled is false)" in log
    # Switched off, the queue build does not look at the diff at all.
    assert "packaging files changed" not in log


def test_e2e_queue_diff_holds_the_entries_ahead_until_they_merge(repo):
    # The queue branch is main + the entries ahead + this one. Here the entry ahead
    # changes packaging and this one only code: the image built has both.
    _change_packaging(repo)
    ahead = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=repo, capture_output=True, text=True
    ).stdout.strip()
    _change_code(repo)
    assert _run(repo, "true", QUEUE)[1] == ON
    # The entry ahead merges: main moves to it, and only this entry is left in the diff.
    origin = repo.parent / "origin"
    _git(origin, "fetch", "-q", str(repo), "feature")
    _git(origin, "reset", "-q", "--hard", ahead)
    out, params, _ = _run(repo, "true", QUEUE)
    assert "layer3" not in out and params == OFF


EVERYTHING = {"layer3_platforms": "aws", "layer3_connection_types": "all"}
REQUIRED_GATE = [
    "        - run-linter",
    "        - layer3-run-aws  # layer3-required:aws",
]


def _change(repo, path, text="x = 1\n"):
    (repo / path).parent.mkdir(parents=True, exist_ok=True)
    (repo / path).write_text(text)
    _git(repo, "add", ".")
    _git(repo, "commit", "-qm", f"change {path}")


def _stub_impact_map(platforms, types):
    return STUB_IMPACT_MAP.replace('["aws", "gcp"]', json.dumps(platforms)).replace(
        '["sql-server"]', json.dumps(types)
    )


def test_e2e_queue_with_pr_reponame_set_is_still_required(repo):
    _change_packaging(repo)
    env = {**QUEUE, "CIRCLE_PR_REPONAME": "apollo-agent"}
    out, params, log = _run(repo, "true", env)
    assert params == ON and _gate(out) == REQUIRED_GATE
    assert "fork pull request" not in log
    # Outside the queue the same variable still means a fork.
    env = {"CIRCLE_BRANCH": "feature", "CIRCLE_PR_REPONAME": "apollo-agent"}
    out, params, log = _run(repo, "true", env)
    assert params == OFF and "layer 3: none (fork pull request" in log


@pytest.mark.parametrize(
    "platforms,types",
    [(["AWS"], ["sql-server"]), (["aws"], ["sql_server", "Postgres"])],
)
def test_e2e_queue_map_with_unusable_values_runs_everything(repo, platforms, types):
    _change(repo, "scripts/impact_map.py", _stub_impact_map(platforms, types))
    _change_packaging(repo)
    out, params, log = _run(repo, "true", QUEUE)
    assert params == EVERYTHING and _gate(out) == REQUIRED_GATE
    assert "values the setup cannot use" in log and "required by build-ok" in log
    # A branch still gets nothing for the same map, and nothing waits for it.
    out, params, _ = _run(repo, "true", {"CIRCLE_BRANCH": "feature"})
    assert params == OFF and _gate(out) == REQUIRED_GATE[:1]


@pytest.mark.parametrize(
    "path",
    ["scripts/layer3/ci_steps.py", "scripts/layer3/agent_lease.py"],
)
def test_e2e_own_code_change_runs_layer3_in_full(repo, path):
    _change(repo, path)
    out, params, log = _run(repo, "true", QUEUE)
    assert params == EVERYTHING and _gate(out) == REQUIRED_GATE
    assert f"layer 3: aws (Layer 3's own code changed ({path})" in log
    assert "connection types: all; required by build-ok" in log
    out, params, log = _run(
        repo, "true", {"CIRCLE_BRANCH": "feature"}, "--checklist", "checklist.md"
    )
    assert params == EVERYTHING and "layer3-build-push-aws" in out
    assert _gate(out) == REQUIRED_GATE[:1]
    # Not a packaging change: no image check, no impact map, an empty checklist.
    assert "image checks: none (no packaging change; no image is built)" in log
    assert "packaging files changed" not in log
    assert "image-check-lambda" not in out
    assert (repo / "checklist.md").read_text() == ""


@pytest.mark.parametrize("branch,prefix", UNTRUSTED_BRANCHES)
def test_e2e_own_code_change_on_an_untrusted_branch_is_off(repo, branch, prefix):
    _change(repo, "scripts/layer3/ci_steps.py")
    out, params, log = _run(repo, "true", {"CIRCLE_BRANCH": branch})
    assert "layer3" not in out and params == OFF
    assert f"layer 3: none ({prefix}* branch" in log


@pytest.mark.parametrize("enabled", ["true", "false"])
def test_e2e_own_code_change_follows_the_switch(repo, enabled):
    _change(repo, "scripts/layer3/ci_steps.py")
    out, params, _ = _run(repo, enabled, QUEUE)
    assert params == (EVERYTHING if enabled == "true" else OFF)
    assert _gate(out) == (REQUIRED_GATE if enabled == "true" else REQUIRED_GATE[:1])


@pytest.mark.parametrize("env", [QUEUE, {"CIRCLE_BRANCH": "feature"}])
@pytest.mark.parametrize(
    "path",
    [
        ".circleci/config.yml",
        ".circleci/continue_config.yml",
        "scripts/layer3/README.md",
        "tests/test_layer3_pipeline.py",
        "docs/layer3.md",
    ],
)
def test_e2e_changes_that_are_not_a_layer3_trigger(repo, env, path):
    # .circleci above all: a pull request that only changes it is how Layer 3 is switched
    # off for the queue, so it must get through the queue without Layer 3.
    _change(repo, path)
    out, params, log = _run(repo, "true", env)
    assert "layer3" not in out and params == OFF
    assert _gate(out) == REQUIRED_GATE[:1]
    assert "layer 3: none (no packaging change)" in log


@pytest.mark.parametrize("env", [QUEUE, {"CIRCLE_BRANCH": "feature"}])
def test_e2e_real_config_own_code_change_only_adds_layer3(repo, env):
    # Against a code-only change: the same workflow plus the Layer 3 jobs (and, in the
    # queue, build-ok's line for the run job). No image check, no slim job, no parameter
    # other than Layer 3's changes.
    (repo / "template.yml").write_text(CONTINUE.read_text())
    _change_code(repo)
    code, code_params, _ = _run(repo, "true", env)
    _change(repo, "scripts/layer3/mc_check.py")
    own, own_params, _ = _run(repo, "true", env)
    assert code_params == OFF and own_params == EVERYTHING
    added = {"layer3-build-push-aws", "layer3-run-aws"}
    assert set(_entries(own)) - set(_entries(code)) == added
    assert set(_entries(code)) <= set(_entries(own))
    code_gate, own_gate = _requires(code)["build-ok"], _requires(own)["build-ok"]
    if env is QUEUE:
        assert [name for name in own_gate if name != "layer3-run-aws"] == code_gate
        assert "layer3-run-aws" in own_gate
    else:
        assert own_gate == code_gate

    def body(entry):
        # Without comments: the one before the Layer 3 jobs ends the entry ahead of them.
        return [
            line for line in entry.splitlines() if not line.lstrip().startswith("#")
        ]

    for name, entry in _entries(code).items():
        if name != "build-ok":
            assert body(_entries(own)[name]) == body(entry), name
    _assert_requires_exist(own)


def _break_the_diff(repo):
    _git(repo, "remote", "set-url", "origin", str(repo.parent / "missing"))


def _break_the_impact_map(repo):
    (repo / "scripts" / "impact_map.py").write_text("raise SystemExit(3)\n")


@pytest.mark.parametrize("packaging", [True, False])
def test_e2e_queue_that_cannot_be_diffed_runs_everything(repo, packaging):
    # Required in the queue: unknown changes must not pass as "no packaging change".
    _change_packaging(repo) if packaging else _change_code(repo)
    _break_the_diff(repo)
    out, params, log = _run(repo, "true", QUEUE)
    assert "could not diff against origin/main" in log
    assert "merge queue: the changed files are unknown" in log
    assert (
        "layer 3: aws (the changed files of this merge-queue build are unknown; "
        "every platform and connection type (a required check is not skipped); "
        "not wired yet: gcp, azure); connection types: all; required by build-ok" in log
    )
    assert params == EVERYTHING
    assert "layer3-build-push-aws" in out and _gate(out) == REQUIRED_GATE
    # Still no image-check job: the queue's build jobs check every image.
    assert "image-check-lambda" not in out


def test_e2e_queue_that_cannot_be_diffed_stays_off_when_disabled(repo):
    _change_packaging(repo)
    _break_the_diff(repo)
    out, params, _ = _run(repo, "false", QUEUE)
    assert "layer3" not in out and params == OFF


def test_e2e_branch_that_cannot_be_diffed_has_no_layer3(repo):
    # Unchanged: nothing waits for Layer 3 on a branch.
    _change_packaging(repo)
    _break_the_diff(repo)
    out, params, log = _run(repo, "true", {"CIRCLE_BRANCH": "feature"})
    assert "could not diff against origin/main" in log
    assert "layer 3: none (no packaging change)" in log
    assert "layer3" not in out and params == OFF
    assert _gate(out) == ["        - run-linter"]
    assert "image-check-lambda" in out  # the image checks fail open, as before


@pytest.mark.parametrize(
    "env,gate", [(QUEUE, REQUIRED_GATE), (None, REQUIRED_GATE[:1])]
)
def test_e2e_failing_impact_map_runs_everything(repo, env, gate):
    # The same on a branch and in the queue; only the queue requires the run.
    _change_packaging(repo)
    _break_the_impact_map(repo)
    out, params, log = _run(repo, "true", env or {"CIRCLE_BRANCH": "feature"})
    assert "no usable impact map; every platform and connection type (fail-open)" in log
    assert params == EVERYTHING
    assert "layer3-build-push-aws" in out and _gate(out) == gate


@pytest.mark.parametrize("env", [QUEUE, {"CIRCLE_BRANCH": "feature"}])
def test_e2e_failing_impact_map_without_a_packaging_change_is_off(repo, env):
    # The impact map is not even run: the diff says there is nothing for it to map.
    _change_code(repo)
    _break_the_impact_map(repo)
    out, params, log = _run(repo, "true", env)
    assert "layer3" not in out and params == OFF
    assert "layer 3: none (no packaging change)" in log


def test_queue_selection_error_runs_everything(tmp_path, monkeypatch):
    (tmp_path / "t.yml").write_text(TEMPLATE)
    monkeypatch.setenv("CIRCLE_BRANCH", QUEUE["CIRCLE_BRANCH"])
    monkeypatch.delenv("CIRCLE_TAG", raising=False)
    monkeypatch.delenv("CIRCLE_PR_REPONAME", raising=False)

    def boom(args, checklist):
        raise RuntimeError("unexpected")

    monkeypatch.setattr(setup, "select_branch", boom)
    out, params = tmp_path / "out.yml", tmp_path / "params.json"
    argv = ["--template", str(tmp_path / "t.yml"), "--out", str(out)]
    argv += ["--parameters-out", str(params), "--layer3-enabled"]
    assert setup.main([*argv, "true"]) == 0
    assert json.loads(params.read_text()) == EVERYTHING
    assert _gate(out.read_text()) == REQUIRED_GATE
    # The same error on a branch: the image checks fail open, Layer 3 does not run.
    monkeypatch.setenv("CIRCLE_BRANCH", "feature")
    assert setup.main([*argv, "true"]) == 0
    assert json.loads(params.read_text()) == OFF
    assert _gate(out.read_text()) == REQUIRED_GATE[:1]


def test_queue_selection_carries_every_field_of_the_diff(tmp_path, monkeypatch):
    # main() takes the queue's selection whole, so a field added to Selection later is
    # not left behind; only the image-check targets and their reason are the queue's own.
    (tmp_path / "t.yml").write_text(TEMPLATE)
    monkeypatch.setenv("CIRCLE_BRANCH", QUEUE["CIRCLE_BRANCH"])
    monkeypatch.delenv("CIRCLE_TAG", raising=False)
    monkeypatch.delenv("CIRCLE_PR_REPONAME", raising=False)
    diff = setup.Selection(
        ["lambda"],
        "from the diff",
        _impact(["aws"], ["postgres"]),
        ["requirements.txt"],
        changed_files=["requirements.txt", "scripts/layer3/ci_steps.py"],
        layer3_files=["scripts/layer3/ci_steps.py"],
    )
    names = {f.name for f in dataclasses.fields(setup.Selection)}
    assert names == {
        "targets",
        "reason",
        "impact",
        "packaging_files",
        "changes_unknown",
        "changed_files",
        "layer3_files",
    }, "a new Selection field: give it a value in `diff` above"
    monkeypatch.setattr(setup, "select_branch", lambda args, checklist: diff)
    seen = {}
    real = setup.select_layer3

    def spy(enabled, kind, fork, selection, wired, **kwargs):
        seen["selection"] = selection
        return real(enabled, kind, fork, selection, wired, **kwargs)

    monkeypatch.setattr(setup, "select_layer3", spy)
    out = tmp_path / "out.yml"
    argv = ["--template", str(tmp_path / "t.yml"), "--out", str(out)]
    assert setup.main([*argv, "--layer3-enabled", "true"]) == 0
    used = seen["selection"]
    assert used.targets == [] and "queue build" in used.reason
    for name in names - {"targets", "reason"}:
        assert getattr(used, name) == getattr(diff, name), name
    # The queue's build jobs check every image: no image-check job from the diff.
    assert "image-check-lambda" not in out.read_text()


def test_unknown_changes_cannot_come_with_a_list_of_changes():
    # changes_unknown says the diff was tried and failed; changed_files is then None.
    # (None alone does not say that: a build whose diff was never taken has it too.)
    with pytest.raises(ValueError, match="changes_unknown"):
        setup.Selection([], "test", changes_unknown=True, changed_files=[])
    not_listed = setup.Selection([], "test")
    assert not_listed.changed_files is None and not not_listed.changes_unknown


def test_a_selection_cannot_be_changed_after_it_is_checked():
    # The check runs when a Selection is built; frozen, so it holds for as long as the
    # object lives. A changed copy (dataclasses.replace) is checked again.
    selection = setup.Selection([], "test", changes_unknown=True)
    with pytest.raises(dataclasses.FrozenInstanceError):
        selection.changed_files = ["requirements.txt"]
    with pytest.raises(ValueError, match="changes_unknown"):
        dataclasses.replace(selection, changed_files=["requirements.txt"])


def _main_args(tmp_path, monkeypatch, branch):
    (tmp_path / "t.yml").write_text(TEMPLATE)
    monkeypatch.setenv("CIRCLE_BRANCH", branch)
    monkeypatch.delenv("CIRCLE_TAG", raising=False)
    monkeypatch.delenv("CIRCLE_PR_REPONAME", raising=False)
    out, params = tmp_path / "out.yml", tmp_path / "params.json"
    argv = ["--template", str(tmp_path / "t.yml"), "--out", str(out)]
    argv += ["--parameters-out", str(params), "--layer3-enabled", "true"]
    return argv, out, params


def _contradictory_selection(monkeypatch):
    """The real select_branch, fed a diff that works and a selection that says it failed."""
    monkeypatch.setattr(
        setup, "changed_files_against_main", lambda: ("base", ["requirements.txt"])
    )
    monkeypatch.setattr(
        setup,
        "select_targets",
        lambda changed, run: setup.Selection([], "test", changes_unknown=True),
    )


def test_queue_with_a_contradictory_selection_runs_everything(
    tmp_path, monkeypatch, capsys
):
    # A selection error like any other in the queue: Layer 3 in full, required.
    argv, out, params = _main_args(tmp_path, monkeypatch, QUEUE["CIRCLE_BRANCH"])
    _contradictory_selection(monkeypatch)
    assert setup.main(argv) == 0
    log = capsys.readouterr().err
    assert "queue selection failed (ValueError: changes_unknown with a list" in log
    assert json.loads(params.read_text()) == EVERYTHING
    assert _gate(out.read_text()) == REQUIRED_GATE
    assert "image-check-lambda" not in out.read_text()


def test_branch_with_a_contradictory_selection_fails_open(
    tmp_path, monkeypatch, capsys
):
    # A selection error like any other on a branch: every image check, no Layer 3.
    argv, out, params = _main_args(tmp_path, monkeypatch, "feature")
    _contradictory_selection(monkeypatch)
    assert setup.main(argv) == 0
    log = capsys.readouterr().err
    assert "selection failed (ValueError: changes_unknown with a list" in log
    assert "checking every target (fail-open)" in log
    assert json.loads(params.read_text()) == OFF
    assert _gate(out.read_text()) == REQUIRED_GATE[:1]
    assert "image-check-lambda" in out.read_text()


def test_queue_whose_selection_cannot_be_used_at_all_runs_everything(
    tmp_path, monkeypatch, capsys
):
    # Nothing between the diff and the Layer 3 selection is outside the queue's
    # fail-closed handling, taking the selection over included.
    argv, out, params = _main_args(tmp_path, monkeypatch, QUEUE["CIRCLE_BRANCH"])
    monkeypatch.setattr(setup, "select_branch", lambda args, checklist: object())
    assert setup.main(argv) == 0
    assert "queue selection failed (TypeError" in capsys.readouterr().err
    assert json.loads(params.read_text()) == EVERYTHING
    assert _gate(out.read_text()) == REQUIRED_GATE


def test_unknown_changes_only_count_in_the_queue():
    unknown = setup.Selection([], "test", changes_unknown=True)
    queue = setup.select_layer3(True, "queue", False, unknown, ["aws"])
    assert queue.platforms == ["aws"] and queue.connection_types == ["all"]
    assert queue.required and "are unknown" in queue.reason
    branch = setup.select_layer3(True, "branch", False, unknown, ["aws"])
    assert branch.platforms == [] and branch.reason == "no packaging change"
    assert not setup.select_layer3(False, "queue", False, unknown, ["aws"]).platforms
    # No platform wired: nothing to run, nothing required.
    none = setup.select_layer3(True, "queue", False, unknown, [])
    assert none.platforms == [] and not none.required


def test_lease_wait_fits_the_merge_queue_check_timeout():
    # GitHub drops a queue entry whose checks take over 60 minutes (docs/layer3.md).
    config = CONTINUE.read_text()
    jobs = config[config.index("\njobs:\n") : config.index("\nworkflows:\n")]
    acquiring = []
    for name in re.findall(r"(?m)^  ([a-z0-9-]+):$", jobs):
        for step in (
            _steps(_job(config, name)) if "\n    steps:\n" in _job(config, name) else []
        ):
            if "agent_lease.py acquire" in step:
                acquiring.append((name, step))
    assert [name for name, _ in acquiring] == ["layer3-run"]
    # And nowhere else (a command, another workflow's job).
    assert config.count("agent_lease.py acquire") == len(acquiring)
    for name, step in acquiring:
        wait = re.findall(r"--wait (\d+)\b", step)
        timeout = re.findall(r"(?m)^\s+no_output_timeout: (\d+)m$", step)
        # Both stated in the step: neither left to a default.
        assert len(wait) == 1 and len(timeout) == 1, name
        wait_s, timeout_s = int(wait[0]), int(timeout[0]) * 60
        # CircleCI must not end the step for silence before the script gives up with its
        # own message (exit 3), even if a wait printed nothing.
        assert 0 < wait_s < timeout_s, name
        assert timeout_s < QUEUE_CHECK_TIMEOUT_S, name
        # The script's own default is the same wait, for a run outside CI.
        assert wait_s == _lease_wait_default(), name


QUEUE_CHECK_TIMEOUT_S = 60 * 60


def _lease_wait_default():
    source = (ROOT / "scripts" / "layer3" / "agent_lease.py").read_text()
    acquire = source[source.index('"acquire"') : source.index('"hold"')]
    default = re.search(r'"--wait",\s*type=int,\s*default=(\d+)', acquire)
    assert default, "agent_lease.py acquire has no --wait default"
    return int(default.group(1))


def test_docs_state_the_lease_wait_and_the_queue_timeout():
    docs = (ROOT / "docs" / "layer3.md").read_text()
    wait = _lease_wait_default()
    assert f"`--wait {wait}`" in docs and f"up to {wait // 60} minutes" in docs
    assert f"{QUEUE_CHECK_TIMEOUT_S // 60} minutes" in docs


def test_build_ok_runs_in_the_merge_queue():
    # build-ok is the check the queue waits for: its filter must keep queue branches.
    entry = _entries(CONTINUE.read_text())["build-ok"]
    filters = entry[entry.index("          filters:") :]
    assert "only:" not in filters and "tags:" not in filters
    ignored = re.findall(r"(?m)^                - (\S+)$", filters)
    assert ignored == list(setup.UNCHECKED_BRANCHES)
    assert not any("gh-readonly-queue" in line for line in filters.splitlines())


REAL_CASES = [
    # (name, CircleCI environment, packaging change, enabled, Layer 3 jobs, required)
    ("queue-packaging", QUEUE, True, "true", True, True),
    ("queue-code-only", QUEUE, False, "true", False, False),
    ("queue-disabled", QUEUE, True, "false", False, False),
    ("feature-packaging", {"CIRCLE_BRANCH": "feature"}, True, "true", True, False),
    ("feature-code-only", {"CIRCLE_BRANCH": "feature"}, False, "true", False, False),
    ("dev", {"CIRCLE_BRANCH": "dev"}, True, "true", False, False),
    ("main", {"CIRCLE_BRANCH": "main"}, True, "true", False, False),
    ("tag", {"CIRCLE_TAG": "v1.2.3"}, True, "true", False, False),
    ("fork", {"CIRCLE_BRANCH": "pull/123"}, True, "true", False, False),
    *(
        (branch, {"CIRCLE_BRANCH": branch}, True, "true", False, False)
        for branch, _ in UNTRUSTED_BRANCHES
    ),
]


@pytest.mark.parametrize(
    "env,packaging,enabled,jobs,required",
    [case[1:] for case in REAL_CASES],
    ids=[case[0] for case in REAL_CASES],
)
def test_e2e_real_config(repo, env, packaging, enabled, jobs, required):
    (repo / "template.yml").write_text(CONTINUE.read_text())
    _change_packaging(repo) if packaging else _change_code(repo)
    out, params, _ = _run(repo, enabled, env)
    expected = {"layer3-build-push-aws", "layer3-run-aws"} if jobs else set()
    assert _workflow_jobs(out) == expected
    assert params == (ON if jobs else OFF)
    assert ("layer3-run-aws" in _requires(out)["build-ok"]) == required
    assert ("apollo-agent-layer3" in out[out.index("\nworkflows:") :]) == jobs
    _assert_requires_exist(out)
    # Rendering only removes lines: the jobs' definitions are the template's.
    template = CONTINUE.read_text()
    assert (
        out[: out.index("\nworkflows:")] == template[: template.index("\nworkflows:")]
    )


@pytest.mark.parametrize("packaging", [True, False])
@pytest.mark.parametrize("enabled", ["true", "false"])
def test_e2e_real_config_queue_keeps_the_slim_extras_gate(repo, packaging, enabled):
    # The queue runs the whole slim-extras matrix and build-ok waits for it, whatever
    # Layer 3 does with the same build.
    (repo / "template.yml").write_text(CONTINUE.read_text())
    _change_packaging(repo) if packaging else _change_code(repo)
    out, params, log = _run(repo, enabled, QUEUE)
    assert (
        "slim jobs: slim-core, extras (merge queue: every entry runs the extras matrix)"
        in log
    )
    assert "slim-extras: every integration" in log
    entries, gate = _entries(out), _requires(out)["build-ok"]
    assert {"slim-core", "slim-extras"} <= set(entries)
    assert "slim-core" in gate and "slim-extras" in gate
    # The slim image check is for feature branches.
    assert "slim-image-check-proxied" not in entries
    assert "slim-image-check-proxied" not in gate
    # Every integration, on the continuation's default number of nodes.
    assert not [name for name in params if name.startswith("slim_")]
    _assert_requires_exist(out)


def test_e2e_real_config_gates_of_main_are_all_kept_in_the_queue(repo):
    # Layer 3 only adds to what build-ok waits for in the queue: with a packaging change
    # the gate is the code-only gate plus the Layer 3 run job.
    (repo / "template.yml").write_text(CONTINUE.read_text())
    _change_code(repo)
    code_only = _requires(_run(repo, "true", QUEUE)[0])["build-ok"]
    _change_packaging(repo)
    packaging = _requires(_run(repo, "true", QUEUE)[0])["build-ok"]
    assert [name for name in packaging if name != "layer3-run-aws"] == code_only
    assert packaging.count("layer3-run-aws") == 1
    # And the code-only gate is every line of the template's that is not a branch-only
    # one (image checks, the slim image check) or Layer 3's.
    template = _entries(CONTINUE.read_text())["build-ok"]
    kept = [
        line.split()[1]
        for line in template[template.index("requires:") :].splitlines()
        if re.match(r"^            - \S+", line)
        and not re.search(r"# (image-check|layer3-required|slim:image)", line)
    ]
    assert code_only == kept
