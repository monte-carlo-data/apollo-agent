# Slim builds in CI

An agent can be built with only some integrations ([custom-images.md](custom-images.md)), and
the package installs core plus the extras you ask for ([requirements.md](requirements.md)). The
full image CI builds and tests on every pull request has every driver installed, so on its own
it cannot see a slim build break. These jobs can:

| Breakage | Caught by |
|---|---|
| A driver imported at module level on the agent's start-up path | `slim-core` |
| A driver package added to `requirements/core.in` (it ships in every slim image) | `slim-core` |
| An extra that no longer installs everything its driver or client modules import | `slim-extras` |
| An integration whose unit tests need another integration's driver | `slim-extras` |
| A slim image whose selection, system libraries or entry points are broken | slim image checks |

Every failure prints one line naming the integration (or `core`) and the module that is missing
or leaking, and the job repeats all of them at the end. For example:

```text
slim-check core: entry point apollo.interfaces.generic.main imports psycopg2 (integration postgres) at start-up; import it inside the client that uses it
slim-check core: driver module psycopg2 (integration postgres) is installed without its extra (by core or a platform add-on); its package belongs in requirements/postgres.in only
slim-check snowflake: snowflake.connector needs module snowflake, which mcd-agent[snowflake] does not install (add its package to requirements/snowflake.in)
```

## The jobs

All of them run without secrets or contexts. Names, driver modules and connection types come
from the integration manifest (`apollo/integrations/integrations.toml`): adding an integration
there adds it to the matrix, with no CI change.

### `slim-core` (every pipeline, required)

Installs the agent's wheel with no extra, at the lock's versions (`pip install mcd-agent -c
requirements.txt`), plus the platform add-ons the images install on top of it
(`requirements-azure.txt`, `requirements-cloudrun.txt`, `requirements-lambda.txt`), in a plain
venv. Then:

1. none of the manifest's driver modules (`imports`) is installed;
2. each entry point of the shipped images (generic, AWS, Azure, Lambda) imports in a fresh
   interpreter;
3. `tests/test_core_starts_alone.py`: the entry points import no driver, and with every driver
   blocked the agent answers health, lists the connector types and refuses a Snowflake request
   with `IntegrationNotAvailableError`;
4. the slim check script's own tests (`tests/test_slim_check.py`).

`build-ok` requires it, on feature branches and in the merge queue.

### `slim-extras` (matrix over the manifest)

For each integration, a fresh venv with the agent's wheel and that one extra
(`mcd-agent[<name>]`, the lock as constraints) and the test tools (`pytest`, `responses`,
`python-box`). The venv starts bare (no `setuptools` on Python 3.13), so an extra
must install everything its driver imports, and the host has unixODBC (`pyodbc` loads `libodbc` at
import); other system libraries are the slim image checks' job. Then:

1. the integration's `imports` and the client modules of its connection types import (the
   modules the proxy client factory loads; no connection is made);
2. its unit tests pass: the test files that import a client module of this integration and of no
   other one. A test file that imports clients of two integrations is left to the full test
   run.

The integrations are split across 4 parallel nodes (round-robin in manifest order,
`--shard <node>/<nodes>`); one node's log covers its share.

Runs on a feature branch that changes something slim installs depend on (`requirements*`,
`requirements/`, `setup.py`, the manifest, `Dockerfile`, `.dockerignore`, `resources/`,
`scripts/select_*.py`, the image checks, `scripts/slim_checks/`, `.circleci/`), on every merge
to `main`, and nightly. When the setup cannot list the changed files, it runs (fail-open).
`build-ok` requires it when it runs.

### Slim image checks

The `image-check` job with `integrations` set builds the image with `--build-arg
MCD_INTEGRATIONS=<selection>` and runs the [image contract checks](image-contract-tests.md),
which follow the image's own selection.

- Pull requests, on the same changes as `slim-extras` (not on `main`):
  `slim-image-check-generic`, `generic` with `oracle,sql-server`. Oracle (Instant Client) and SQL
  Server (ODBC) need the most from the image, and two integrations at once exercise the
  selection's merge, so one build covers all three. `build-ok` requires it when it runs.
- Nightly, one per shipped target: `lambda` with `snowflake` (one integration), `cloudrun` with
  `databricks,postgres` (two), `generic` with `oracle`, `azure` with `sql-server` (ODBC).

### Nightly

The `slim-nightly` workflow: `slim-core`, `slim-extras` and the four nightly slim images. It runs
in a pipeline on `main` triggered with the pipeline parameter `slim_nightly=true` (a CircleCI
scheduled trigger, or by hand), which runs that workflow instead of `build-and-deploy`.

### Layer 3

Layer 3 ([layer3.md](layer3.md)) keeps deploying the full image. Its test agent has
connections of several types, and a slim image refuses the ones it was not built for, so a slim
image fails that gate by design. A slim Layer 3 run needs a per-selection expectation and stays
manual.

## How the setup decides

`scripts/image_checks/pipeline_setup.py` (see [image-contract-tests.md](image-contract-tests.md))
keeps or drops the blocks between `# slim:begin <job>` / `# slim:end <job>` and the lines tagged
`# slim:<job>` in `.circleci/continue_config.yml`, for `<job>` in `extras` and `image`.
`slim-core` has no marker. The setup log says what it kept and why:

```text
slim jobs: slim-core, extras, image (changed: requirements/snowflake.in)
```

## Cost

Measured on CircleCI in the pipeline of the pull request that added these jobs (docker
`medium` for the venv jobs, the `image-check` machine for the image):

| Job | Time | When |
|---|---|---|
| `slim-core` | about 1 minute | every pipeline |
| `slim-extras` | 4 nodes of 3.5 to 5 minutes (about 16 node-minutes, 21 to 53 seconds per integration) | slim-relevant branches, `main` merges, nightly |
| `slim-image-check-generic` (`oracle,sql-server`) | about 1.5 minutes | slim-relevant branches |
| four nightly slim images | not measured yet; at most the full image check of the same target (2.5 to 3.5 minutes) | nightly |

Added CI minutes: about 1 per pipeline everywhere; about 18 more on a branch that changes what
slim installs depend on; about 17 per merge to `main`; at most about 31 per night. The jobs run in
parallel with the Docker test jobs and take less time than they do, so the time to `build-ok`
does not grow.

## Running locally

Plain venvs under `/tmp/slim-venvs` (override with `SLIM_VENVS`), no Docker. CI runs them on
Linux with Python 3.13; some drivers only ship Linux wheels, so run them in a container on other
systems:

```bash
make slim-core
```

```bash
make slim-extras SLIM_INTEGRATIONS="snowflake postgres"
```

```bash
docker run --rm --platform linux/amd64 -v "$PWD":/src:ro cimg/python:3.13 bash -c 'cp -r /src /tmp/w && cd /tmp/w && scripts/slim_checks/run.sh extras snowflake'
```

A slim image: `make image-check TARGET=generic MCD_INTEGRATIONS=oracle,sql-server`.

The check script alone, in a venv you prepared: `python scripts/slim_checks/slim_check.py core`,
`... extra <name>`, `... tests <name>` (the test files of one integration), `... names`.
