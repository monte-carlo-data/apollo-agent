#!/usr/bin/env python3
"""Setup step of the CircleCI pipeline: decide which images a branch build checks.

Runs in the setup workflow (``.circleci/config.yml``) with a bare Python (stdlib
only, Python >= 3.9). It renders ``.circleci/continue_config.yml`` into the config
the pipeline continues with, keeping only the ``image-check-<target>`` jobs that
this build needs:

* tags, ``dev``, ``main`` and merge-queue branches: none. Those pipelines check
  every image they build inside their build jobs.
* other branches that change the checks (check_image.py, in_image.py): all four.
* other branches with no packaging change (requirements*, Dockerfile, .dockerignore,
  resources/, the build's scripts/select_*.py): none, so code-only PRs build no images.
* other branches with a packaging change: the ``image_targets`` reported by
  ``scripts/impact_map.py`` (contract C1 of YET-3659). Fail-open: when the script is
  missing, exits non-zero or prints something unexpected, all four targets.

Markers in the template, for each target in TARGETS:
    # image-check:begin <target>   ... lines ...   # image-check:end <target>
    <a single line>  # image-check:<target>
Blocks and lines of targets that are not selected are removed.

Layer 3 (YET-3659, docs/layer3.md): the ``layer3-*-<platform>`` jobs deploy the branch
image to a standing test agent. They are kept only with ``--layer3-enabled true``, on
an org feature branch or a merge-queue branch (not tags, ``dev``, ``main``, a fork PR or
a branch under UNTRUSTED_BRANCH_PREFIXES: Dependabot and the AI agents' branches, which
the Layer 3 roles don't trust; Layers 1 and 2 still run there), with a packaging change,
for the impact map's ``platforms`` (all of them, with every connection type, when the
impact map is missing or fails), or with a change to Layer 3's own code (LAYER3_PATTERNS:
``scripts/layer3/``), for every platform and connection type. Markers, per platform:
    # layer3:begin <platform>   ... lines ...   # layer3:end <platform>
    <a single line>  # layer3:<platform>
    <a single line>  # layer3-required:<platform>
Only platforms with markers are wired. A ``layer3-required`` line (the run job in
``build-ok``'s ``requires``) is kept only in the merge queue, and only when the platform's
jobs are: Layer 3 blocks a merge there and nowhere else. ``--parameters-out`` writes
the continuation's pipeline parameters ``layer3_platforms`` and
``layer3_connection_types`` (csv; ``all`` = every type the agent has a test connection
for).

Slim builds (YET-4029, docs/slim-builds-ci.md): ``slim-core`` runs on every build and has no
marker. The ``slim-extras`` matrix (core plus one extra at a time) and the slim image check are
kept on a feature branch that changes a file slim installs depend on (SLIM_PATTERNS: packaging,
setup.py, the integration manifest, the slim checks, the CI config; both when the diff fails).
A feature branch that changes only integration client code or tests gets ``slim-extras`` for
the integrations they belong to (``slim_check.py affected``; every one for shared code). On
``main`` and in the merge queue ``slim-extras`` checks every integration. The pipeline
parameters ``slim_extras_integrations`` (csv, empty = all) and ``slim_extras_parallelism`` say
which, and on how many nodes. Markers, per job:
    # slim:begin <job>   ... lines ...   # slim:end <job>
    <a single line>  # slim:<job>
with <job> in SLIM_JOBS.
"""

from __future__ import annotations

import argparse
import dataclasses
import importlib.util
import json
import os
import re
import subprocess
import sys
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable

TARGETS: tuple[str, ...] = ("proxied", "cloudrun", "lambda", "azure")
DEFAULT_IMPACT_MAP = "scripts/impact_map.py"
MAIN_BRANCH = "main"
UNCHECKED_BRANCHES = ("dev", "main")
QUEUE_PREFIX = "gh-readonly-queue/"
PACKAGING_PATTERNS = (
    re.compile(r"^requirements[^/]*$"),
    re.compile(r"^requirements/"),
    # The build runs these to pick each image's requirements (Dockerfile MCD_INTEGRATIONS).
    re.compile(r"^scripts/select_(integrations|requirements)\.py$"),
    re.compile(r"^Dockerfile$"),
    re.compile(r"^\.dockerignore$"),
    re.compile(r"^resources/"),
)
# The checks themselves: a change to them is exercised on every target.
CHECK_FILES = (
    "scripts/image_checks/check_image.py",
    "scripts/image_checks/in_image.py",
)
# A change to any of these can break a slim install or a slim image in a way slim-core (which
# always runs) does not see: what an extra or a selection installs, which modules each
# integration owns, the slim checks themselves, or the jobs that run them.
SLIM_PATTERNS = PACKAGING_PATTERNS + (
    re.compile(r"^setup\.py$"),
    re.compile(r"^apollo/integrations/integrations\.toml$"),
    re.compile(r"^scripts/slim_checks/"),
    re.compile(r"^scripts/image_checks/(check_image|in_image|pipeline_setup)\.py$"),
    re.compile(r"^\.circleci/"),
    re.compile(r"^tests/test_(slim_check|image_checks_slim)\.py$"),
)
# Layer 3's own code: what its jobs run on the test agent (the scripts, the expected-warning
# lists). A change here runs Layer 3 in full, so a break shows on the pull request that makes
# it and not on the next packaging change in the merge queue. It is not a packaging change:
# no image check, no impact map, no slim job. .circleci/ is deliberately not here, although
# the jobs are defined there: a pull request that only changes it is how Layer 3 is switched
# off for the merge queue (docs/layer3.md, "Switching it off"), so it must not need Layer 3.
LAYER3_PATTERNS = (re.compile(r"^scripts/layer3/(?!.*\.md$)"),)
SLIM_JOBS: tuple[str, ...] = ("extras", "image")
SLIM_CHECK = (
    Path(__file__).resolve().parents[2] / "scripts" / "slim_checks" / "slim_check.py"
)
# Nodes of slim-extras: at most this many, and no more than the integrations it checks.
SLIM_EXTRAS_NODES = 4
IMPACT_MAP_TIMEOUT = 300
PLATFORMS: tuple[str, ...] = ("aws", "gcp", "azure")
ALL_CONNECTION_TYPES = "all"
FORK_BRANCH = re.compile(r"^pull/\d+")
# The Layer 3 roles' trust policy excludes these branches (Dependabot, and branches pushed
# by AI agents: none may reach AWS without a person), so their jobs could not assume the
# roles. Keep in step with the trust policy and with the layer3-* jobs' branch filters in
# continue_config.yml (tests/test_layer3_pipeline.py compares the filters with this list).
UNTRUSTED_BRANCH_PREFIXES: tuple[str, ...] = (
    "dependabot/",
    "mcd-claude-orchestrator/",
    "tank/",
    "rybot/",
)
_CONNECTION_TYPE = re.compile(r"^[a-z0-9][a-z0-9-]*$")

IMAGE_CHECK, LAYER3, LAYER3_REQUIRED, SLIM = (
    "image-check",
    "layer3",
    "layer3-required",
    "slim",
)
BRANCH, QUEUE = "branch", "queue"
_BEGIN = re.compile(r"^\s*# (image-check|layer3|slim):begin (\S+)\s*$")
_END = re.compile(r"^\s*# (image-check|layer3|slim):end (\S+)\s*$")
_LINE = re.compile(r"#\s*(image-check|layer3-required|layer3|slim):(\S+)\s*$")


def log(message: str) -> None:
    print(message, file=sys.stderr, flush=True)


# Frozen: the check in __post_init__ then holds for as long as a Selection lives. To change
# one, make a copy with dataclasses.replace, which runs the check again.
@dataclass(frozen=True)
class Selection:
    targets: list[str]
    reason: str
    impact: dict[str, Any] | None = None
    packaging_files: list[str] = field(default_factory=list)
    # The diff against main was tried and failed, so a packaging change can't be ruled out.
    # Not the same as ``changed_files is None``, which is also the case when the diff was
    # never taken (dev, main, tags, a queue build with Layer 3 off, --targets): there
    # nothing is unknown, the changes are just not looked at. Of the two, only this flag
    # makes a merge-queue build run Layer 3 in full. It is never set together with a list.
    changes_unknown: bool = False
    # Files changed since the merge base with main; None when there is no list (the diff
    # failed, see ``changes_unknown``, or was not taken).
    changed_files: list[str] | None = None
    # Changed files that are Layer 3's own code (LAYER3_PATTERNS). Not a packaging change.
    layer3_files: list[str] = field(default_factory=list)

    def __post_init__(self) -> None:
        if self.changes_unknown and self.changed_files is not None:
            raise ValueError("changes_unknown with a list of changed files")


def is_packaging_file(path: str) -> bool:
    return any(p.search(path) for p in PACKAGING_PATTERNS)


def is_layer3_file(path: str) -> bool:
    return any(p.search(path) for p in LAYER3_PATTERNS)


def is_slim_file(path: str) -> bool:
    return any(p.search(path) for p in SLIM_PATTERNS)


@dataclass
class Slim:
    jobs: list[str]
    reason: str
    # The integrations slim-extras checks; None for every one in the manifest.
    integrations: list[str] | None = None

    def parameters(self) -> dict[str, str | int]:
        """Only when slim-extras checks a subset: the continuation's defaults (every
        integration, SLIM_EXTRAS_NODES nodes) cover the rest."""
        if not self.integrations:
            return {}
        return {
            "slim_extras_integrations": ",".join(self.integrations),
            "slim_extras_parallelism": min(SLIM_EXTRAS_NODES, len(self.integrations)),
        }


# changed files -> the integrations whose extra they can break, None for all of them.
Affected = Callable[[list[str]], "set[str] | None"]


def _shown(files: list[str]) -> str:
    return ", ".join(files[:5]) + (" ..." if len(files) > 5 else "")


def select_slim(
    kind: str,
    branch: str | None,
    changed_files: list[str] | None,
    affected: Affected | None = None,
) -> Slim:
    """Which of SLIM_JOBS run, and for which integrations slim-extras does (slim-core always
    runs and is not selected here)."""
    if kind == "protected" and branch == MAIN_BRANCH:
        return Slim(["extras"], "main: every merge runs the extras matrix")
    if kind == QUEUE:
        return Slim(["extras"], "merge queue: every entry runs the extras matrix")
    if kind != BRANCH:
        return Slim([], f"{kind} build")
    if changed_files is None:
        return Slim(list(SLIM_JOBS), "could not list the changed files (fail-open)")
    slim_files = [f for f in changed_files if is_slim_file(f)]
    if slim_files:
        return Slim(list(SLIM_JOBS), f"changed: {_shown(slim_files)}")
    code = [f for f in changed_files if f.startswith(("apollo/", "tests/"))]
    if not code:
        return Slim([], "nothing slim installs depend on changed")
    try:
        names = (affected or affected_integrations)(code)
    except Exception as exc:  # the setup must not fail; check them all instead
        return Slim(
            ["extras"],
            f"could not map {_shown(code)} to integrations ({exc}); all (fail-open)",
        )
    if names is None:
        return Slim(
            ["extras"], f"changed shared integration code or tests: {_shown(code)}"
        )
    if not names:
        return Slim([], "nothing slim installs depend on changed")
    ordered = sorted(names)
    return Slim(
        ["extras"], f"changed client code or tests of: {', '.join(ordered)}", ordered
    )


def affected_integrations(changed: list[str]) -> set[str] | None:
    """scripts/slim_checks/slim_check.py's ``affected``: what the slim-extras job itself runs,
    so the setup and the job agree on which test files belong to which integration."""
    spec = importlib.util.spec_from_file_location(
        "pipeline_setup_slim_check", SLIM_CHECK
    )
    if not spec or not spec.loader:
        raise ImportError(f"cannot load {SLIM_CHECK}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    integrations = module.load_manifest()
    own = module.ownership(
        integrations, module.client_modules(), module.core_connection_types()
    )
    return module.affected(changed, own)


def pipeline_kind(branch: str | None, tag: str | None) -> str:
    if tag:
        return "tag"
    if not branch or branch in UNCHECKED_BRANCHES:
        return "protected"
    return QUEUE if branch.startswith(QUEUE_PREFIX) else BRANCH


def validate_impact(impact: Any) -> list[str]:
    """The image targets of a C1 impact-map result; raises ValueError when it doesn't match C1."""
    if not isinstance(impact, dict) or impact.get("schema_version") != 1:
        raise ValueError("schema_version is not 1")
    targets = impact.get("image_targets")
    if not isinstance(targets, list) or not all(isinstance(t, str) for t in targets):
        raise ValueError("image_targets is not a list of strings")
    unknown = sorted(set(targets) - set(TARGETS))
    if unknown:
        raise ValueError(f"unknown image_targets {unknown}")
    if not isinstance(impact.get("packaging_changed"), bool):
        raise ValueError("packaging_changed is not a boolean")
    return [t for t in TARGETS if t in targets]


ImpactRunner = Callable[[], "tuple[int, str, str] | None"]


def _select_by_packaging(
    changed_files: list[str] | None, run_impact_map: ImpactRunner
) -> Selection:
    """``run_impact_map`` returns (exit code, stdout, stderr), or None when the script is absent."""
    if changed_files is None:
        return Selection(
            list(TARGETS),
            "could not list the changed files; checking every target (fail-open)",
            changes_unknown=True,
        )
    packaging = [f for f in changed_files if is_packaging_file(f)]
    if not packaging:
        return Selection([], "no packaging change; no image is built")
    result = run_impact_map()
    if result is None:
        return Selection(
            list(TARGETS),
            f"{DEFAULT_IMPACT_MAP} not found; checking every target (fail-open)",
            packaging_files=packaging,
        )
    code, stdout, stderr = result
    if code != 0:
        detail = "\n".join(stderr.strip().splitlines()[-5:])
        return Selection(
            list(TARGETS),
            f"impact map exited {code}; checking every target (fail-open)\n{detail}".rstrip(),
            packaging_files=packaging,
        )
    try:
        impact = json.loads(stdout)
        targets = validate_impact(impact)
    except ValueError as exc:  # json.JSONDecodeError is a ValueError
        return Selection(
            list(TARGETS),
            f"impact map output not understood ({exc}); checking every target (fail-open)",
            packaging_files=packaging,
        )
    if not targets:
        return Selection([], "impact map: no image affected", impact, packaging)
    return Selection(targets, "impact map selection", impact, packaging)


def select_targets(
    changed_files: list[str] | None, run_impact_map: ImpactRunner
) -> Selection:
    """``run_impact_map`` returns (exit code, stdout, stderr), or None when the script is absent."""
    selection = _select_by_packaging(changed_files, run_impact_map)
    checks = [f for f in changed_files or [] if f in CHECK_FILES]
    if checks and selection.targets != list(TARGETS):
        # Keep the impact map result: the checklist still applies to the packaging change.
        selection = dataclasses.replace(
            selection,
            targets=list(TARGETS),
            reason=f"the image checks changed ({', '.join(checks)}); checking every target",
        )
    return selection


def render(
    template: str,
    targets: list[str],
    layer3_platforms: list[str] | None = None,
    slim_jobs: list[str] | None = None,
    *,
    layer3_required: list[str] | None = None,
) -> str:
    """Drop the blocks and lines of image targets not in ``targets``, of Layer 3
    platforms not in ``layer3_platforms`` and of slim jobs not in ``slim_jobs``;
    ``layer3-required`` lines are kept for the platforms in both ``layer3_platforms`` and
    ``layer3_required`` (a ``requires`` on a removed job would break the workflow). Raises
    ValueError on bad markers."""
    layer3 = set(layer3_platforms or [])
    selected = {
        IMAGE_CHECK: set(targets),
        LAYER3: layer3,
        LAYER3_REQUIRED: layer3 & set(layer3_required or []),
        SLIM: set(slim_jobs or []),
    }
    seen: set[tuple[str, str]] = set()
    out: list[str] = []
    open_block: tuple[str, str] | None = None
    for number, line in enumerate(template.splitlines(keepends=True), start=1):
        begin, end = _BEGIN.match(line), _END.match(line)
        if begin:
            if open_block:
                raise ValueError(
                    f"line {number}: block {begin.group(2)} opened inside {open_block[1]}"
                )
            open_block = (begin.group(1), begin.group(2))
            _known(*open_block, number)
            seen.add(open_block)
            continue
        if end:
            if open_block != (end.group(1), end.group(2)):
                closing = open_block[1] if open_block else None
                raise ValueError(
                    f"line {number}: end {end.group(2)} does not close {closing}"
                )
            open_block = None
            continue
        if open_block:
            if open_block[1] in selected[open_block[0]]:
                out.append(line)
            continue
        tagged = _LINE.search(line)
        if tagged:
            family, name = tagged.group(1), tagged.group(2)
            _known(family, name, number)
            seen.add((family, name))
            if name not in selected[family]:
                continue
        out.append(line)
    if open_block:
        raise ValueError(f"block {open_block[1]} is never closed")
    missing = sorted(t for t in TARGETS if (IMAGE_CHECK, t) not in seen)
    if missing:
        raise ValueError(f"template has no markers for {missing}")
    return "".join(out)


def wired_platforms(template: str) -> list[str]:
    """Layer 3 platforms the template has jobs for."""
    begins = [_BEGIN.match(line) for line in template.splitlines()]
    names = {m.group(2) for m in begins if m and m.group(1) == LAYER3}
    return [p for p in PLATFORMS if p in names]


def _known(family: str, name: str, number: int) -> None:
    if family == IMAGE_CHECK and name not in TARGETS:
        raise ValueError(f"line {number}: unknown target {name!r}")
    if family in (LAYER3, LAYER3_REQUIRED) and name not in PLATFORMS:
        raise ValueError(f"line {number}: unknown Layer 3 platform {name!r}")
    if family == SLIM and name not in SLIM_JOBS:
        raise ValueError(f"line {number}: unknown slim job {name!r}")


@dataclass
class Layer3:
    platforms: list[str]
    connection_types: list[str]
    reason: str
    # build-ok requires the run jobs (merge queue only).
    required: bool = False

    def parameters(self) -> dict[str, str]:
        return {
            "layer3_platforms": ",".join(self.platforms),
            "layer3_connection_types": ",".join(self.connection_types),
        }


def untrusted_branch_prefix(branch: str | None) -> str | None:
    """The UNTRUSTED_BRANCH_PREFIXES entry the branch is under, None when it is trusted."""
    for prefix in UNTRUSTED_BRANCH_PREFIXES:
        if branch and branch.startswith(prefix):
            return prefix
    return None


def select_layer3(
    enabled: bool,
    kind: str,
    fork: bool,
    selection: Selection | None,
    wired: list[str],
    *,
    untrusted_prefix: str | None = None,
) -> Layer3:
    """Which Layer 3 platforms run, given the image-check selection of the build.

    Checked in this order: the switch, then who the build is for (kind, fork, a branch
    prefix the roles don't trust),
    then what it changes: packaging, or Layer 3's own code (``selection.layer3_files``),
    which runs every wired platform with every connection type. A merge-queue build
    follows the same rules as a branch, and its run is required. So it must not be skipped
    by accident: when the changed files of a merge-queue build are unknown, or the impact
    map has a platform or connection type the setup cannot use, every wired platform runs
    with every connection type (on a branch, where nothing waits for Layer 3, unknown
    changes mean no run and unusable values are dropped). ``fork`` is ignored for a
    merge-queue build: GitHub creates those branches in this repository."""
    if not enabled:
        return Layer3([], [], "layer3_enabled is false")
    if kind not in (BRANCH, QUEUE):
        return Layer3([], [], f"{kind} build")
    if fork and kind != QUEUE:
        return Layer3([], [], "fork pull request (no access to the Layer 3 context)")
    if untrusted_prefix:
        return Layer3(
            [],
            [],
            f"{untrusted_prefix}* branch (excluded from the Layer 3 roles' trust)",
        )
    unknown = kind == QUEUE and selection is not None and selection.changes_unknown
    own = selection.layer3_files if selection else []
    if not (unknown or own) and (selection is None or not selection.packaging_files):
        return Layer3([], [], "no packaging change")
    impact = (selection.impact if selection else None) or {}
    raw_platforms, raw_types = impact.get("platforms"), impact.get("connection_types")
    if unknown:
        platforms, types = list(PLATFORMS), [ALL_CONNECTION_TYPES]
        reason = (
            "the changed files of this merge-queue build are unknown; "
            "every platform and connection type (a required check is not skipped)"
        )
    elif own:
        # Whatever else changed: the map's selection is about packages, not this code.
        platforms, types = list(PLATFORMS), [ALL_CONNECTION_TYPES]
        reason = (
            f"Layer 3's own code changed ({_shown(own)}); "
            "every platform and connection type"
        )
    elif not isinstance(raw_platforms, list) or not isinstance(raw_types, list):
        platforms, types = list(PLATFORMS), [ALL_CONNECTION_TYPES]
        reason = "no usable impact map; every platform and connection type (fail-open)"
    else:
        platforms = [p for p in PLATFORMS if p in raw_platforms]
        # Only plain type names: the value ends up in a job's shell command.
        usable = [
            t for t in raw_types if isinstance(t, str) and _CONNECTION_TYPE.match(t)
        ]
        types = list(dict.fromkeys(usable))
        reason = "impact map selection"
        dropped = len([p for p in raw_platforms if p not in PLATFORMS]) + (
            len(raw_types) - len(usable)
        )
        if dropped and kind == QUEUE:
            # A value that is dropped stood for something the change affects. On a branch
            # the rest of the selection still runs; here the run is required.
            platforms, types = list(PLATFORMS), [ALL_CONNECTION_TYPES]
            reason = (
                f"the impact map has {dropped} platform or connection type values the "
                "setup cannot use; every platform and connection type "
                "(a required check is not skipped)"
            )
    unwired = [p for p in platforms if p not in wired]
    if unwired:
        reason += f"; not wired yet: {', '.join(unwired)}"
    platforms = [p for p in platforms if p in wired]
    if not platforms:
        return Layer3([], [], f"no wired platform affected ({reason})")
    if not types:
        return Layer3([], [], f"no connection type affected ({reason})")
    return Layer3(platforms, types, reason, required=kind == QUEUE)


def git(*args: str) -> str:
    return subprocess.run(
        ["git", *args], check=True, capture_output=True, text=True, timeout=120
    ).stdout


def changed_files_against_main() -> tuple[str, list[str] | None]:
    """(merge base with main, files changed since it); ("", None) when git fails."""
    try:
        # The setup job's checkout may not have main; a failure here falls back to fail-open.
        git(
            "fetch",
            "--quiet",
            "origin",
            f"+refs/heads/{MAIN_BRANCH}:refs/remotes/origin/{MAIN_BRANCH}",
        )
        base = git("merge-base", f"origin/{MAIN_BRANCH}", "HEAD").strip()
        return base, [
            f for f in git("diff", "--name-only", base, "HEAD").splitlines() if f
        ]
    except (subprocess.SubprocessError, OSError) as exc:
        log(f"could not diff against origin/{MAIN_BRANCH}: {exc}")
        return "", None


def impact_map_runner(script: Path, base: str, fmt: str = "json") -> ImpactRunner:
    def run() -> tuple[int, str, str] | None:
        if not script.is_file():
            return None
        try:
            proc = subprocess.run(
                [
                    sys.executable,
                    str(script),
                    "--base",
                    base,
                    "--head",
                    "HEAD",
                    "--format",
                    fmt,
                ],
                capture_output=True,
                text=True,
                timeout=IMPACT_MAP_TIMEOUT,
            )
        except (subprocess.SubprocessError, OSError) as exc:
            return 1, "", str(exc)
        return proc.returncode, proc.stdout, proc.stderr

    return run


def write_checklist(script: Path, base: str, path: Path) -> None:
    """Best effort: the impact map's markdown checklist for the PR comment (empty if none)."""
    result = impact_map_runner(script, base, "markdown")()
    text = result[1] if result and result[0] == 0 else ""
    path.write_text(text)
    log(
        f"manual checklist: {'%d lines' % len(text.splitlines()) if text.strip() else 'none'}"
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--template", required=True, type=Path)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument(
        "--checklist", type=Path, help="write the impact map's markdown checklist here"
    )
    parser.add_argument("--impact-map", type=Path, default=Path(DEFAULT_IMPACT_MAP))
    parser.add_argument(
        "--targets", help="override: comma-separated targets, skipping selection"
    )
    parser.add_argument(
        "--layer3-enabled",
        default="false",
        choices=["true", "false"],
        help="the setup config's layer3_enabled pipeline parameter",
    )
    parser.add_argument(
        "--parameters-out",
        type=Path,
        help="write the continuation's pipeline parameters (JSON) here",
    )
    args = parser.parse_args(sys.argv[1:] if argv is None else argv)

    kind = pipeline_kind(os.environ.get("CIRCLE_BRANCH"), os.environ.get("CIRCLE_TAG"))
    if args.targets is not None:
        targets = [t for t in args.targets.split(",") if t]
        selection = Selection(
            [t for t in TARGETS if t in targets], "--targets override"
        )
    elif kind == BRANCH:
        try:
            selection = select_branch(args, args.checklist)
        except Exception as exc:  # a setup failure would stop the whole pipeline
            selection = Selection(
                list(TARGETS),
                f"selection failed ({type(exc).__name__}: {exc}); checking every target (fail-open)",
            )
    else:
        reason = f"{kind} build: its build jobs check every image they build"
        if kind == QUEUE and args.layer3_enabled == "true":
            selection = queue_packaging(args, reason)
        else:
            selection = Selection([], reason)
    log(f"image checks: {', '.join(selection.targets) or 'none'} ({selection.reason})")
    template = args.template.read_text()
    branch = os.environ.get("CIRCLE_BRANCH") or ""
    layer3 = select_layer3(
        args.layer3_enabled == "true",
        kind,
        bool(FORK_BRANCH.match(branch) or os.environ.get("CIRCLE_PR_REPONAME")),
        selection,
        wired_platforms(template),
        untrusted_prefix=untrusted_branch_prefix(branch),
    )
    log(
        f"layer 3: {', '.join(layer3.platforms) or 'none'} ({layer3.reason})"
        + (
            f"; connection types: {','.join(layer3.connection_types)}"
            if layer3.platforms
            else ""
        )
        + ("; required by build-ok" if layer3.required else "")
    )
    required = layer3.platforms if layer3.required else []
    slim = select_slim(kind, os.environ.get("CIRCLE_BRANCH"), selection.changed_files)
    log(
        f"slim jobs: slim-core, {', '.join(slim.jobs) or 'nothing else'} ({slim.reason})"
    )
    if "extras" in slim.jobs:
        log(
            "slim-extras: "
            + (
                ", ".join(slim.integrations)
                if slim.integrations
                else "every integration"
            )
        )
    args.out.write_text(
        render(
            template,
            selection.targets,
            layer3.platforms,
            slim.jobs,
            layer3_required=required,
        )
    )
    if args.parameters_out:
        parameters = {**layer3.parameters(), **slim.parameters()}
        args.parameters_out.write_text(json.dumps(parameters) + "\n")
    return 0


def queue_packaging(args: argparse.Namespace, reason: str) -> Selection:
    """Merge queue: the impact map result, the packaging files and the Layer 3 files
    changed, for Layer 3 only: everything the diff found, with no image-check target
    and ``reason`` for why.

    The diff is the same as on a branch: HEAD against its merge base with main. HEAD is
    main plus the queued pull request and the ones ahead of it in the queue, so the diff
    holds all of those, which is what the image built here contains. The image-check
    selection is not used (the queue's build jobs check every image) and no checklist is
    written. Layer 3 is required here, so a failure never reads as "no packaging change":
    it is reported as unknown changes, and select_layer3 then runs everything."""
    try:
        selection = dataclasses.replace(
            select_branch(args, None), targets=[], reason=reason
        )
    except Exception as exc:  # a setup failure would stop the whole pipeline
        log(f"queue selection failed ({type(exc).__name__}: {exc})")
        return Selection([], reason, changes_unknown=True)
    if selection.changes_unknown:
        log("merge queue: the changed files are unknown, so Layer 3 runs in full")
    return selection


def select_branch(args: argparse.Namespace, checklist: Path | None) -> Selection:
    base, changed = changed_files_against_main()
    # A copy, so the Selection's own check sees the list it is given.
    selection = dataclasses.replace(
        select_targets(changed, impact_map_runner(args.impact_map, base)),
        changed_files=changed,
        layer3_files=[f for f in changed or [] if is_layer3_file(f)],
    )
    if checklist and selection.impact is not None:
        write_checklist(args.impact_map, base, checklist)
    elif checklist and changed is not None and not selection.packaging_files:
        # Definitely nothing to check; clears an earlier checklist. When the impact map
        # is missing or failed, no file is written and the comment is left alone.
        checklist.write_text("")
    if selection.packaging_files:
        log(f"packaging files changed: {', '.join(selection.packaging_files)}")
    if selection.layer3_files:
        log(f"Layer 3 files changed: {', '.join(selection.layer3_files)}")
    log_impact(selection.impact)
    return selection


def log_impact(impact: dict[str, Any] | None) -> None:
    """Log the package changes; fields beyond image_targets aren't validated, so str() them."""
    if not impact:
        return
    packages = impact.get("changed_packages")
    for pkg in packages if isinstance(packages, list) else []:
        if isinstance(pkg, dict):
            log(f"  {pkg.get('name')}: {pkg.get('from')} -> {pkg.get('to')}")
    unmapped = impact.get("unmapped_packages")
    if isinstance(unmapped, list) and unmapped:
        log(f"  unmapped packages: {', '.join(str(p) for p in unmapped)}")


if __name__ == "__main__":
    sys.exit(main())
