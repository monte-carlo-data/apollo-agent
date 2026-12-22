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

When this file disagrees with one of these, follow that file and say so in
your report:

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
  through a package manager. Use the sandbox's own `uv` when it has one, and
  upgrade it only if a command here needs a newer one. If it has none, install
  it from PyPI with `pipx`, or with `pip` inside a venv outside the repo (a
  Debian or Ubuntu system Python refuses a plain `pip install`), and make
  sure the directory it lands in is on `PATH` (`~/.local/bin` for `pipx`).
- Never claim a check passed if you did not run it. If a check can't run here,
  report it as blocked and say why. "CI will run it" is not a pass.
- Don't rename the branch, change pipeline parameters or trigger pipelines to
  get a CI job the branch would not get by itself.
- This repository is public, and so are its CI logs and pull requests. Results
  of what you ran in the sandbox belong in the PR. Secrets, account ids,
  internal host names, and results or identifiers from company environments
  (deployed agents, real connections) do not.

## 1. Environment

**Python version.** Read it from the `Dockerfile`, don't hardcode it: the
`system-base` stage (`FROM python:<version>-slim`) for most images, and the
`azure` stage's base image tag (`…/python:4-python<version>`), which is newer.

**System packages.** `pyodbc` loads unixODBC (`libodbc.so.2`) at import time.
Install it with the OS package manager (Debian/Ubuntu: `unixodbc`, as the
`slim-extras` CI job does). Without it the SQL Server, T-SQL ODBC driver,
Fabric and dedicated SQL pool test modules fail to collect, and a test in
`tests/test_integrations.py` fails. The install also needs `git` (one pin is a
`git+https` URL), and step 5 needs `make`.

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

`uv venv --python` downloads that interpreter from outside the package index
when the sandbox doesn't have it. Such an interpreter may have no default CA
file. Check right after creating a venv:

```bash
.venv/bin/python -c "import ssl; print(ssl.get_default_verify_paths().cafile)"
```

If it prints `None`, install the OS `ca-certificates` package and set
`SSL_CERT_FILE=/etc/ssl/certs/ca-certificates.crt` for every pytest run below,
in both lanes. Without it tests in `tests/test_aws_ca_bundle.py` fail.

Don't cut the install short. `setuptools` is in no requirements file and a
new venv has none: the git client imports `distutils`, which on Python 3.12+
exists only through the setuptools shim, and `tests/test_packages.py` needs it.
Without the cloudrun and azure files, the tests that import those platforms'
SDKs fail to collect; without the lambda file pyright reports a missing import.

## 2. Lint and tests

```bash
.venv/bin/black --check .
.venv/bin/pyright
MCD_REQUIRE_ALL_DRIVERS=1 .venv/bin/python -m pytest -p no:cacheprovider \
  tests/test_requirements.py tests/test_image_checks_selection.py tests/test_packages.py
.venv/bin/python -m pytest -p no:cacheprovider tests
```

The first three are steps of the `run-linter` job. That job has one more, "CI
script tests", in a bare venv with only `pytest`, `boto3` and `botocore`: run
it as written there when the change touches `scripts/`, `.circleci/` or the
`Dockerfile`, which those tests guard, or bumps `pytest`, `boto3` or
`botocore`. Its first line calls `python`; where the
sandbox has none, create the bare venv with `.venv/bin/python -m venv` instead.
(`make test-image-checks` runs only some of those files, with the `python3` on
`PATH`.)

The last command is not a CI job. CI runs the suite in the `run-test-docker`
job, inside the `tests` Docker stage, which has no `scripts/`, `.in` files or
`setup.py`, so some tests skip there. A run from the full checkout is a
combination CI does not run: report it as that.

`pyright` needs Node.js. With none on `PATH`, install `pyright[nodejs]` into
`.venv`, at the version `requirements-dev.txt` pins, before running it: it
brings Node as a wheel (one extra, unpinned package, in the sandbox only).
Without it the wrapper tries to download Node itself, which may fail.

```bash
uv pip install --python .venv \
  "pyright[nodejs]==$(grep -oE '^pyright==[0-9.]+' requirements-dev.txt | cut -d= -f3)"
```

If test modules fail to collect, fix the sandbox (step 1). If you can't,
report the suite as blocked for those modules, by name, not as a pass.

### The azure lane

`requirements.txt` is compiled for the `system-base` Python and installed on
the azure image's newer one as well, so a new pin must install on both. CI
runs the suite on the newer one in `run-test-docker-azure` (the `tests-azure`
target) on every branch. Run it here too when the change touches
`requirements.txt`, `requirements-azure*` or the `azure` stage. An interpreter
`uv` can download counts as available; if there is none, report the lane as
blocked.

Create a second venv outside the repo, so git, black and pyright never see it,
and run the suite again:

```bash
uv venv --python <version from the azure stage> /tmp/azure-venv
uv pip install --python /tmp/azure-venv \
  "$(grep -o 'setuptools==[0-9.]*' .circleci/continue_config.yml | head -1)" \
  -r requirements.txt -r requirements-azure.txt -r requirements-dev.txt \
  -r requirements-cloudrun.txt
/tmp/azure-venv/bin/python -m pytest -p no:cacheprovider tests
```

Do the step 1 CA file check on this interpreter too. This is close to the
`tests-azure` stage, not identical: the stage runs inside the image.

## 3. Changing dependency pins

Follow the README section "Fixing Vulnerabilities and Verifying Library
Upgrades", step 1, and `docs/requirements.md`. The points that are easy to get
wrong:

- **Where the pin lives.** Agent packages: the file under `requirements/` that
  lists the package; `requirements.in` only includes them, and a package in
  several of those files has the same specifier in each. Per-image additions:
  `requirements-{dev,azure,cloudrun,lambda}.in`.
- **A transitive package** is in no `.in` file. For a vulnerability fix, add
  a version floor (`<pkg>>=<fixed version>`), with the advisory id in a
  comment. Where it goes: walk up its `# via` lines in `requirements.txt`,
  through parents that are transitive themselves, until you reach `-r
  requirements/<name>.in` lines. If `requirements/core.in` is one of them,
  the floor goes in `core.in` only: an integration or cloud file never
  repeats a core package (`docs/requirements.md`; `idna` is one). Otherwise
  it goes in each file reached, with the same specifier in each (`pyasn1` is
  one, in several files). `tests/test_requirements.py` checks both. A package
  that is only in a per-image lock gets its floor in that image's
  `requirements-<image>.in` (`multidict` in `requirements-azure.in`). Add a
  `<pkg> = { scope = "transitive" }` entry to
  `scripts/impact_map_manifest.toml` (`docs/impact-map.md`); for a package of
  `requirements-dev.in` the scope is `dev`. The floor keeps a later recompile
  from going below the fixed version. The README states no rule. For any
  other bump, `--upgrade-package <pkg>` on the lock alone is enough. Any
  dependency added to or removed from a `.in` file needs its manifest entry.
- **Tool.** `pip-compile`, at the `pip-tools` version the README names. Not
  `uv pip compile`: the tests and `scripts/select_requirements.py` parse
  pip-compile's `# via` lines.
- **Platform.** The `system-base` Python on linux/x86_64. The README runs it in
  a container. Without Docker, a throwaway venv with pip (`uv venv --seed`)
  and `git`, on a linux/x86_64 sandbox, should give the same result: check the
  diff. On any other platform this step is blocked: environment markers
  resolve differently and packages drop out of the lock.
- **Order and scope.** Compile all five files as the README does,
  `requirements.txt` first. Add `--upgrade-package <pkg>` to the command of
  each file that pins the package in its own `.in` or, for a transitive
  package, of `requirements.txt` when that lock has it, otherwise of each
  per-image lock that has it. For a package of `requirements.txt` that is
  that command alone, and the constraint carries the version to the other
  four. Never a full `--upgrade`.
- **The diff.** Explain every pin that moved: a bump can move its own
  dependencies and `# via` lines. Keep each file's header as it is on the base
  branch (pip-tools may add or drop `--no-index` in the command line): revert
  a file whose only change is the header, and in a file with a real change
  restore the header line.

**Then test the new lock, not the old venv.** Re-run the step 1 install, check
the installed version is the new one (`uv pip show --python .venv <pkg>`), and
run all of step 2 again, and the azure lane if it applies. The install never
removes a package: if the recompile dropped one from a lock, recreate the venv.
`tests/test_requirements.py` and `tests/test_impact_map_manifest.py` read the
files, not the venv: they pass with the old version still installed.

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
select none (a dev-only bump). Don't write your own image smoke tests.

What does **not** run on an automated agent's branch:

- **Layer 3** (`docs/layer3.md`, "What runs when"): deploying the branch image
  to a test agent and validating real connections. The setup removes its jobs
  on a fork's branch and on a branch under `UNTRUSTED_BRANCH_PREFIXES` (the
  automated agents' and Dependabot's prefixes), whatever the branch changes.
- Anything else against a live data source: connection validation, metadata
  collection, query logs, monitors. No branch job covers these.

After a person approves the PR and queues it, the merge-queue pipeline
(`docs/layer3.md`, "In the merge queue"; README, "Where CI pushes images"):

- checks `azure`, `cloudrun`, `aws_proxied` and `lambda` again and upgrades
  the golden agents;
- runs Layer 3 when the queued change changes packaging or `scripts/layer3/`,
  for the wired platforms, and `build-ok` requires it there: a failed run
  blocks the merge.

None of that has happened when you open the PR, you cannot start it, and it
covers neither platforms that are not wired nor the manual checklist. It does
not replace the report below.

## 5. Checks you can run before pushing

**Impact map.** Standard library only, Python 3.11 or newer. It reads git
refs: commit first (uncommitted edits are invisible to it and it reports no
packaging change) and fetch the base branch. In a shallow clone, deepen it
(`git fetch --unshallow origin`) until `git merge-base origin/main HEAD`
prints a commit.

```bash
.venv/bin/python scripts/impact_map.py --base origin/main --head HEAD
.venv/bin/python scripts/impact_map.py --base origin/main --head HEAD --format markdown
```

A non-zero exit is not "no impact": report the impact map as blocked.

`docs/impact-map.md` describes the JSON fields. The markdown form is the
manual checklist; it prints nothing when there are no manual checks.

**Image checks.** Only with a working Docker daemon and several GB of free
disk per image:

```bash
make image-check TARGET=<target from image_targets>
```

Without Docker, or when a build runs out of disk, report it as blocked in the
sandbox and name the `image-check-<target>` CI jobs that cover it.

**Slim installs.** No Docker; needs the package index.

```bash
make slim-core PYTHON=<interpreter>
make slim-extras PYTHON=<interpreter> SLIM_INTEGRATIONS="<name> <name>"
```

`PYTHON` (default: `python3` on `PATH`) must be the `system-base` version
with the `pip` and `venv` modules: a `uv venv --seed` one or a system one. If
there is none, report it as blocked. An empty `SLIM_INTEGRATIONS` runs every
integration, which is what CI runs for a requirements change and takes long.
Run at least the integrations whose `requirements/<name>.in` is on the changed
package's `# via` chain in `requirements.txt`, and report the rest as left to
the `slim-extras` CI job. `requirements/core.in` or a
`requirements/cloud-<name>.in` on that chain is not an integration:
`slim-core` covers core and the clouds. Extras that use
`pyodbc` need unixODBC.

## Report

In the pull request description, say:

- Which of the commands above you ran, on which platform and interpreter
  versions, and the result of each: passed, failed and skipped counts, with
  every failure named. For each one you did not run: not applicable or
  blocked, and why.
- Each place you departed from this file or from the README's commands (locks
  compiled outside the README's container, slim integrations left to CI, the
  suite run from the full checkout), and anything here that disagreed with
  its source of truth.
- For a dependency change: every pin that moved, and why.
- For a vulnerability fix: whether you read the fixed version in each image.
  A version installed in the venv is not evidence for an image.
- From the impact map: the image targets, the connection types and the manual
  checklist.
- What is still unverified when the PR opens. For a packaging change on an
  automated agent's branch that is always at least: Layer 3 did not run on
  this branch, so no real connection has been validated with this image yet.
  Say that the merge queue runs it, as a required check, for the wired
  platforms (`docs/layer3.md`), and name the connection types and manual
  checks that leaves to a person.
