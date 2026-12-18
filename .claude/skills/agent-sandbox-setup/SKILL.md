---
name: agent-sandbox-setup
description: Use when an automated coding agent works on apollo-agent in a fresh, non-interactive sandbox (a dependency bump, a vulnerability fix) — sets up the environment so lint and tests run, says what CI checks on the branch and what it does not, and what the pull request must report as unverified. Not needed in an interactive session on a machine that is already set up.
disable-model-invocation: true
---

# Agent sandbox setup

This repo ships one agent as several Docker images that run in customers'
infrastructure. CI publishes `azure`, `cloudrun`, `aws_proxied` and `lambda`;
customers build `proxied` (old name `generic`) themselves
(`docs/custom-images.md`). A change that breaks an image costs far more than a
failing unit test, so say exactly what you ran and what you did not.

This file is a guide to the repo's own tooling, not a copy of it. When it
disagrees with one of these, follow that file and say so in your report:

| Topic | Source of truth |
|---|---|
| Stages, base images, Python versions | `Dockerfile` |
| CI jobs and their commands | `.circleci/continue_config.yml` (`.circleci/config.yml` is only the setup job that renders it) |
| Which jobs a branch gets | `scripts/image_checks/pipeline_setup.py` |
| Requirements layout | `docs/requirements.md` |
| Changing a pin, checking it in an image | `README.md`, "Fixing Vulnerabilities and Verifying Library Upgrades" |
| Image checks | `docs/image-contract-tests.md`, `Makefile` |
| What a packaging change can break | `docs/impact-map.md` |
| Slim installs and slim images | `docs/slim-builds-ci.md` |
| Branch image on a test agent (Layer 3) | `docs/layer3.md` |

## Ground rules

- Run everything non-interactively. Never wait on a prompt.
- Never pipe a downloaded script into a shell (`curl … | sh`). Install tools
  through a package manager (`uv` is on PyPI: `pip install uv`).
- Never claim a check passed if you did not run it. If a check can't run here,
  report it as blocked and say why. "CI will run it" is not a pass.
- Don't rename the branch, change pipeline parameters or trigger pipelines to
  get a CI job the branch would not get by itself.
- This repository is public, and so are its CI logs and pull requests. Put no
  secrets, account ids, internal host names or internal test results in a
  commit, a PR description or a comment.

## 1. Environment

**Python version.** Read it from the `Dockerfile`, don't hardcode it: the
`system-base` stage (`FROM python:<version>-slim`) for most images, and the
`azure` stage's base image tag (`…/python:4-python<version>`), which is newer.

**System packages.** `pyodbc` loads unixODBC (`libodbc.so.2`) at import time.
Install it with the OS package manager (Debian/Ubuntu: `unixodbc`, as the
`slim-extras` CI job does). Without it the SQL Server, T-SQL ODBC driver,
Fabric and dedicated SQL pool test modules fail to collect, and a test in
`tests/test_integrations.py` fails. The install also needs `git` (one pin is a
`git+https` URL).

**Virtual environment.** Create it at `.venv` in the repo root: pyright is
configured to look there (`pyproject.toml`). Install what the `run-linter` CI
job installs: all five requirements files, plus `setuptools` at that job's pin.

```bash
uv venv --python <version from system-base> .venv
uv pip install --python .venv \
  "$(grep -o 'setuptools==[0-9.]*' .circleci/continue_config.yml | head -1)" \
  -r requirements.txt -r requirements-dev.txt -r requirements-cloudrun.txt \
  -r requirements-lambda.txt -r requirements-azure.txt
```

What goes wrong when this is cut short:

- `setuptools` is in no requirements file, and a new venv does not include it.
  The git client imports `distutils`, which on Python 3.12+ only exists through
  the setuptools shim, and `tests/test_packages.py` needs it too.
- With only `requirements.txt` and `requirements-dev.txt`, the tests that
  import the Azure Functions and Google Cloud logging SDKs fail to collect.
- An interpreter that `uv` downloaded may have no default CA file. If the tests
  in `tests/test_aws_ca_bundle.py` fail, check
  `ssl.get_default_verify_paths().cafile`. When it is `None`, install the OS
  `ca-certificates` package and set
  `SSL_CERT_FILE=/etc/ssl/certs/ca-certificates.crt`.

## 2. Lint and tests

```bash
.venv/bin/black --check .
.venv/bin/pyright
MCD_REQUIRE_ALL_DRIVERS=1 .venv/bin/python -m pytest -p no:cacheprovider \
  tests/test_requirements.py tests/test_image_checks_selection.py tests/test_packages.py
.venv/bin/python -m pytest -p no:cacheprovider tests
```

The first three are steps of the `run-linter` job. That job has one more, "CI
script tests", in a bare venv with only `pytest` and `boto3`: run it as
written there when the change touches `scripts/`, `.circleci/` or the
`Dockerfile`, which those tests guard. (`make test-image-checks` runs only some
of those files, with the `python3` on `PATH`.)

The last command is not a CI job. CI runs the suite in the `run-test-docker`
job, inside the `tests` Docker stage, which has no `scripts/`, `.in` files or
`setup.py`, so some tests skip there. A run from the full checkout is a
combination CI does not run: report it as that.

`pyright` needs Node.js. With none on `PATH` the pip package downloads one at
first run. Where only the package index is reachable, install
`pyright[nodejs]` at the version `requirements-dev.txt` pins: it brings Node
as a wheel (one extra, unpinned package, in the sandbox only).

If test modules fail to collect, fix the sandbox (step 1) before you report.
If you can't, report the suite as blocked for those modules and name them.
Don't report a pass with modules left out.

### The azure lane

`requirements.txt` is compiled for the `system-base` Python and installed on
the azure image's newer one as well, so a new pin must install on both. CI
runs the suite on the newer one in `run-test-docker-azure` (the `tests-azure`
target) on every branch. Run it here too when the change touches
`requirements.txt`, `requirements-azure*` or the `azure` stage and that
interpreter is available; otherwise report it as blocked.

Create a second venv outside the repo, so git, black and pyright never see it.
Install `setuptools`, `requirements.txt`, `requirements-azure.txt`,
`requirements-dev.txt` and `requirements-cloudrun.txt`, as the `azure` and
`tests-azure` stages do, and run `pytest tests` again.

## 3. Changing dependency pins

Follow the README section "Fixing Vulnerabilities and Verifying Library
Upgrades", step 1, and `docs/requirements.md`. The points that are easy to get
wrong:

- **Where the pin lives.** Agent packages: the file under `requirements/` that
  lists the package; `requirements.in` only includes them, and a package in
  several of those files has the same specifier in each. Per-image additions:
  `requirements-{dev,azure,cloudrun,lambda}.in`.
- **A transitive package** is in no `.in` file. The repo does it two ways:
  `--upgrade-package <pkg>` on the lock alone, or a version floor in the `.in`
  file of what pulls it in, plus a `scope = "transitive"` entry in
  `scripts/impact_map_manifest.toml` (`docs/impact-map.md`). Any dependency
  added to or removed from a `.in` file needs its manifest entry.
- **Tool.** `pip-compile`, at the `pip-tools` version the README names. Not
  `uv pip compile`: the tests and `scripts/select_requirements.py` parse
  pip-compile's `# via` lines.
- **Platform.** The `system-base` Python on linux/x86_64. The README runs it in
  a container. Without Docker, a throwaway venv with pip (`uv venv --seed`)
  and `git`, on a linux/x86_64 sandbox, should give the same result: check the
  diff. On any other platform this step is blocked: environment markers
  resolve differently and packages drop out of the lock.
- **Order and scope.** Compile `requirements.txt` first; it constrains the
  other four. Bump with `--upgrade-package <pkg>`, never a full `--upgrade`.
- **The diff.** Explain every pin that moved: a bump can move its own
  dependencies and `# via` lines. Leave out header-only changes (the README
  names the one pip-tools adds).

Then run `tests/test_requirements.py` and `tests/test_impact_map_manifest.py`.

**Vulnerability fixes.** A lock bump may not clear a scanner finding on an
image. The `Dockerfile` carries other copies: packages vendored inside
setuptools and pip, the `lambda` and `azure` base images' own packages, and
OS packages. README steps 2 and 3 build an image and read the installed
version (`pip show`, `dpkg -l`). If you did not do that for each image the
finding names, report "fixed version present in each image: not verified". If
the fix needs a `Dockerfile` change: it selects every image target in CI, and
a pinned download's version and its SHA-256 change together.

## 4. What CI checks on your branch

The setup job decides per branch. The rules are in
`scripts/image_checks/pipeline_setup.py`; the impact map (step 5) prints what
they select for your change.

- Every branch: `run-linter`, `run-test-docker`, `run-test-docker-azure`,
  `slim-core`.
- A branch that changes packaging, or the image checks themselves: an
  `image-check-<target>` job per selected target. Each builds that image and
  runs the image contract checks on it (native driver imports, `ldd`,
  entrypoint health; `docs/image-contract-tests.md`). `aws_proxied` is not
  built on a branch; the `proxied` checks cover its entry module.
- The slim jobs (`slim-extras`, `slim-image-check-proxied`) for the paths and
  integrations `docs/slim-builds-ci.md` lists.

`build-ok`, the required check, needs every job the branch got. So a broken
image fails the PR, for the selected targets only: a packaging change can
select none (a dev-only bump), and then no image is built. You don't need to
write your own import smoke tests for images.

What does **not** run on an automated agent's branch:

- **Layer 3** (`docs/layer3.md`, "What runs when"): deploying the branch image
  to a test agent and validating real connections. The setup keeps it only when
  the branch is not a fork's and not under `UNTRUSTED_BRANCH_PREFIXES` (the
  automated agents' and Dependabot's prefixes), `layer3_enabled` is true, the
  branch changes packaging and the impact map names a wired platform.
- Anything else against a live data source: connection validation, metadata
  collection, query logs, monitors. No branch job covers these.

The merge queue builds `azure`, `cloudrun`, `aws_proxied` and `lambda` again,
runs the image checks on them and upgrades the golden agents (README, "Where
CI pushes images"). That is after the PR is opened, so it does not replace
the report below.

## 5. Checks you can run before pushing

**Impact map.** Standard library only, Python 3.11 or newer. It reads git
refs: commit first (uncommitted edits are invisible to it and it reports no
packaging change) and fetch the base branch.

```bash
python3 scripts/impact_map.py --base origin/main --head HEAD
python3 scripts/impact_map.py --base origin/main --head HEAD --format markdown
```

The JSON lists `image_targets`, `platforms`, `connection_types`,
`manual_checks` and `unmapped_packages` (non-empty means it selected
everything). The markdown form is the manual checklist; it prints nothing when
there are no manual checks.

**Image checks.** Only with a working Docker daemon and several GB of free
disk per image:

```bash
make image-check TARGET=<target from image_targets>
```

Without Docker, or when a build runs out of disk, report it as blocked in the
sandbox and name the `image-check-<target>` CI jobs that cover it.

**Slim installs** (`make slim-core`, `make slim-extras
SLIM_INTEGRATIONS="<name> <name>"`). No Docker; needs the package index.
`scripts/slim_checks/run.sh` uses the interpreter in `PYTHON` (default:
`python3` on `PATH`), which must be the `system-base` version with the `pip`
and `venv` modules. A `uv venv` has no pip: pass `PYTHON=<path>` to a seeded
venv's or a system interpreter, or report it as blocked. Extras that use
`pyodbc`, such as `sql-server`, need unixODBC.

## Report

In the pull request description, say:

- Which of the commands above you ran, and the result of each, with the test
  counts. For each one you did not run: blocked, and why.
- For a dependency change: every pin that moved, and why.
- For a vulnerability fix: whether you read the fixed version in each image.
- From the impact map: the image targets, the connection types and the manual
  checklist.
- What is still unverified when the PR opens. For a packaging change on an
  automated agent's branch that is always at least: Layer 3 did not run, so
  no real connection has been validated with this image. Name the connection
  types a person should check, on a branch of their own or a deployed agent.
