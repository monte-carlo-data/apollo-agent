---
name: agent-sandbox-setup
description: >-
  Use when an automated coding agent works on apollo-agent in a fresh,
  non-interactive sandbox, for example to prepare a dependency bump or a
  vulnerability fix: sets up the environment so lint and tests run, says what
  CI checks on the branch and what it does not, and what the pull request must
  report as unverified. Not needed in an interactive session on a machine that
  is already set up.
---

# Agent sandbox setup

This repo ships one agent as several Docker images (`proxied`, `cloudrun`,
`lambda`, `azure`, plus `aws_proxied` and the old name `generic`) that
customers run in their own infrastructure. A change that breaks an image costs
far more than a failing unit test, so say exactly what you ran and what you
did not.

This file is a guide to the repo's own tooling, not a copy of it. When it
disagrees with one of these, follow that file and say so in your report:

| Topic | Source of truth |
|---|---|
| Stages, base images, Python versions | `Dockerfile` |
| CI jobs and their commands | `.circleci/continue_config.yml` (`.circleci/config.yml` is only the setup job that renders it) |
| Which jobs a branch gets | `scripts/image_checks/pipeline_setup.py` |
| Requirements layout | `docs/requirements.md` |
| Changing a pin | `README.md`, "Fixing Vulnerabilities and Verifying Library Upgrades" |
| Image checks | `docs/image-contract-tests.md`, `Makefile` |
| What a packaging change can break | `docs/impact-map.md` |
| Slim installs and slim images | `docs/slim-builds-ci.md`, `docs/custom-images.md` |
| Branch image on a test agent (Layer 3) | `docs/layer3.md` |

## Ground rules

- Run everything non-interactively. Never wait on a prompt.
- Never pipe a downloaded script into a shell (`curl … | sh`). Install tools
  through a package manager.
- Never claim a check passed if you did not run it. If a check can't run here,
  report it as blocked and say why. "CI will run it" is not a pass.
- This repository is public, and so are its CI logs and pull requests. Put no
  secrets, account ids, internal host names or internal test results in a
  commit, a PR description or a comment.

## 1. Environment

**Python version.** Read it from the `Dockerfile`, don't hardcode it:

- Most images: the `system-base` stage (`FROM python:<version>-slim`). The
  `requirements*.txt` headers are compiled for the same `major.minor`.
- `azure`: the `azure` stage's base image tag (`…/python:4-python<version>`).
  It runs a newer Python than the other images.

**System library.** `pyodbc` loads unixODBC (`libodbc.so.2`) at import time.
Install it with the OS package manager (Debian/Ubuntu: `unixodbc`, as the
`slim-extras` CI job does). Without it the SQL Server, Fabric and dedicated
SQL pool test modules fail to collect, and so does part of
`tests/test_integrations.py`.

**Virtual environment.** Create it at `.venv` in the repo root: pyright is
configured to look there (`[tool.pyright]` in `pyproject.toml`). Install what
the `run-linter` CI job installs: all five requirements files, plus
`setuptools` at the version that job pins.

```bash
uv venv --python <version from system-base> .venv
uv pip install --python .venv \
  "$(grep -o 'setuptools==[0-9.]*' .circleci/continue_config.yml | head -1)" \
  -r requirements.txt -r requirements-dev.txt -r requirements-cloudrun.txt \
  -r requirements-lambda.txt -r requirements-azure.txt
```

Two things go wrong when this is cut short:

- `setuptools` is in no requirements file, and a new venv does not include it.
  The git client imports `distutils`, which on Python 3.12+ only exists through
  the setuptools shim, and `tests/test_packages.py` needs it too.
- With only `requirements.txt` and `requirements-dev.txt`, the tests that
  import the Azure Functions and Google Cloud logging SDKs fail to collect.

## 2. Lint and tests

Run what the `run-linter` job runs. The pip `pyright` package needs Node.js,
which CI's lint image has. If the sandbox has no Node.js, install the `nodejs`
extra at the pinned version first:

```bash
uv pip install --python .venv "$(grep -E '^pyright==' requirements-dev.txt | sed 's/pyright/pyright[nodejs]/')"
```

```bash
.venv/bin/black --check .
.venv/bin/pyright
.venv/bin/python -m pytest -p no:cacheprovider tests
MCD_REQUIRE_ALL_DRIVERS=1 .venv/bin/python -m pytest -p no:cacheprovider \
  tests/test_requirements.py tests/test_image_checks_selection.py tests/test_packages.py
```

The last command is the job's "requirements layout and package tests" step:
with `MCD_REQUIRE_ALL_DRIVERS=1` the tests that need every driver installed
run and do not skip.

If the change touches `scripts/`, also run that job's "CI script tests" step
as written there. It uses a bare venv with only `pytest` and `boto3`, because
those scripts must work with the standard library alone. `make
test-image-checks` runs the image-check part of it.

If test modules fail to collect, fix the sandbox (see step 1) before you
report. If you can't, report the suite as blocked for those modules and name
them. Don't report a pass with modules left out.

### The azure lane

The `azure` image runs a newer Python, and CI runs the suite against it in the
`run-test-docker-azure` job (the `tests-azure` Docker target) on every branch.
Run it here as well when the change touches `requirements.txt`,
`requirements-azure*` or the `azure` stage and that interpreter is available.

Create a second venv outside the repo (only `.venv` is ignored by git and
excluded from black) with the azure Python version. Install `setuptools`,
`requirements.txt`, `requirements-azure.txt`, `requirements-dev.txt` and
`requirements-cloudrun.txt`, as the `azure` and `tests-azure` stages do, and
run `pytest tests` again.

If `uv` downloaded that interpreter and the tests in
`tests/test_aws_ca_bundle.py` fail, check
`ssl.get_default_verify_paths().cafile`. When it is `None`, point the
interpreter at the system bundle with
`SSL_CERT_FILE=/etc/ssl/certs/ca-certificates.crt` and run again.

## 3. Changing dependency pins

Follow the README section "Fixing Vulnerabilities and Verifying Library
Upgrades", step 1, and `docs/requirements.md`. The points that are easy to get
wrong:

- Edit the file under `requirements/` that lists the package (`core.in`, a
  cloud's file or an integration's file). `requirements.in` only includes
  them. A package listed in several integration files must have the same
  specifier in each.
- Compile with the `pip-tools` version the README names, on the `system-base`
  Python version, on linux/x86_64. The README runs it in a container. Without
  Docker, a throwaway venv with that Python on a linux/x86_64 sandbox gives
  the same result. On any other platform this step is blocked: environment
  markers resolve differently and packages drop out of the lock.
- Compile `requirements.txt` first. It constrains the other four files.
- Bump only what you need, with `--upgrade-package <pkg>`. A full `--upgrade`
  moves dozens of deliberate pins.
- The diff against the base branch must show only the pins you meant to
  change. Leave out header-only changes (the README names the one pip-tools
  adds).
- A dependency added to or removed from a `.in` file also needs its entry in
  `scripts/impact_map_manifest.toml` (`docs/impact-map.md`, "Maintaining it").

`tests/test_requirements.py` and `tests/test_impact_map_manifest.py` check the
layout and the manifest. Run them after any change to these files.

## 4. What CI checks on your branch

Read the job list from `.circleci/continue_config.yml` and the rules from
`scripts/image_checks/pipeline_setup.py`. At the time of writing:

| Runs on | Jobs |
|---|---|
| Every branch | `run-linter`, `run-test-docker`, `run-test-docker-azure`, `slim-core` |
| A branch that changes packaging (`requirements*`, `Dockerfile`, `.dockerignore`, `resources/`, `scripts/select_*.py`) | also `image-check-<target>` for the targets the impact map selects: each builds the shipped image and runs the image contract checks on it (imports of every native driver, `ldd`, entrypoint health; see `docs/image-contract-tests.md`). Also `slim-extras` and `slim-image-check-proxied` |
| A branch that changes integration client code or its tests | also `slim-extras` for those integrations |

`build-ok`, the required check, needs every one of these that the branch got.
So a broken shipped image fails the PR. You don't need to write your own
import smoke tests for images.

What does **not** run on an automated agent's branch:

- **Layer 3** (`docs/layer3.md`): deploying the branch image to a test agent
  and validating real connections. It runs only on branches pushed by a
  person. Branches under the prefixes in `UNTRUSTED_BRANCH_PREFIXES`
  (`scripts/image_checks/pipeline_setup.py`), which include the automated
  agents' and Dependabot's, and pull requests from forks never get it.
- Anything else against a live data source: connection validation, metadata
  collection, query logs, monitors. No branch job covers these.

The merge queue builds every image again, runs the same image checks and
upgrades the golden agents (README, "Where CI pushes images"). That happens
after a person has approved the PR, so it does not replace the report below.

## 5. Checks you can run before pushing

**Impact map.** No dependencies, no Docker. Fetch the base branch first.

```bash
python3 scripts/impact_map.py --base origin/main --head HEAD
python3 scripts/impact_map.py --base origin/main --head HEAD --format markdown
```

The JSON lists the image targets CI will build (`image_targets`), the
connection types the change can affect (`connection_types`), what a person
should check by hand (`manual_checks`) and packages it could not map
(`unmapped_packages`; non-empty means it selected everything). The markdown
form is the manual checklist. It needs Python 3.11 or newer.

**Image checks.** Only with a working Docker daemon and several GB of free
disk per image. Use the Makefile target, which builds for `linux/amd64` and
runs the same checks as CI:

```bash
make image-check TARGET=<target from image_targets>
```

Without Docker, report this as blocked in the sandbox and say that the
`image-check-<target>` CI jobs cover it. A build that fails for lack of disk
space is the sandbox, not the change: report it as blocked.

**Slim installs.** No Docker; needs network access to the package index and
the `system-base` Python on Linux. Worth running when the change moves a
package between files under `requirements/` or changes what an integration's
client imports:

```bash
make slim-core
make slim-extras SLIM_INTEGRATIONS="<integration> <integration>"
```

## Report

In the pull request description, say:

- Which of the commands above you ran, and the result of each, with the test
  counts. For each one you did not run: blocked, and why.
- For a dependency change: the pins that moved, and that nothing else did.
- From the impact map: the image targets, the connection types and the manual
  checklist.
- What is still unverified when the PR opens. For a packaging change on an
  automated agent's branch that is always at least: Layer 3 did not run, so
  no real connection has been validated with this image. Name the connection
  types a person should check, by pushing the change to a branch of their own
  or on a deployed agent.
