# Slim builds in CI

An agent can be built with only some integrations ([custom-images.md](custom-images.md)), and
the package installs core plus the extras you ask for ([requirements.md](requirements.md)). The
full image CI builds and tests on every pull request has every driver installed, so on its own
it cannot see a slim build break. These jobs can:

| Breakage | Caught by |
|---|---|
| A driver imported at module level on the agent's start-up path | `slim-core` |
| A driver package added to `requirements/core.in` (it ships in every slim image) | `slim-core` |
| A cloud's SDK that no longer installs with its cloud, or that comes with another cloud (or core) | `slim-core` (clouds) |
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
2. the installed agent (`apollo.agent.agent`) and its manifest load from the wheel, run from a
   directory outside the checkout;
3. each entry point of the shipped images (proxied (`apollo.interfaces.generic`), AWS, Azure,
   Lambda) imports in a fresh interpreter. The entry points live in `apollo/interfaces/`, which the package does not ship,
   so these import from the checkout (with the rest of `apollo` from the wheel or the checkout,
   whichever comes first on the path);
4. `tests/test_core_starts_alone.py`: the entry points import no driver, and with every driver
   blocked the agent answers health, lists the connector types and refuses a Snowflake request
   with `IntegrationNotAvailableError`;
5. the slim check script's own tests (`tests/test_slim_check.py`);
6. for each cloud of the manifest's `[clouds]`, a fresh venv without the platform add-ons, with
   the wheel and that cloud's extra (`mcd-agent[cloud-<name>]`; plain `mcd-agent` for `aws`,
   which runs on core), run from outside the checkout: the cloud's SDK modules (`imports`) and
   the agent's credential backend and storage modules for it import, and no other cloud's SDK
   module is installed (`slim_check.py cloud <name>`).

The unit tests (here and in `slim-extras`) run from the checkout, against the checkout's
`apollo`: they test the code, the venv decides which drivers are there.

`build-ok` requires it, on feature branches and in the merge queue.

### `slim-extras` (matrix over the manifest)

For each integration, a fresh venv with the agent's wheel and that one extra
(`mcd-agent[<name>]`, the lock as constraints) and the test tools (`pytest`, `responses`,
`python-box`). The venv starts bare (no `setuptools` on Python 3.13), so an extra
must install everything its driver imports, and the host has unixODBC (`pyodbc` loads `libodbc` at
import); other system libraries are the slim image checks' job. Then:

1. the integration's `imports` and the client modules of its connection types import (the
   modules the proxy client factory loads; no connection is made), from the installed wheel:
   the check runs outside the checkout and fails if an `apollo` module comes from it;
2. its unit tests pass: the test files named after it (`test_<name>[_client|_proxy_client|_ctp].py`,
   `<name>` an integration name or connection type) or referencing its driver or client
   modules, and tied to no other integration (an agent module no integration owns ties a file
   to the integrations its name contains: `ctp.transforms.resolve_databricks_oauth`). A file tied to two integrations is left to the
   full test run. Core's own clients (`http`, `storage`) belong to no integration, even where an
   integration's client uses them.

An integration that selects no test file fails the job, unless it is listed in `NO_UNIT_TESTS`
in `scripts/slim_checks/slim_check.py` with the reason (empty today: every integration selects
at least its own test files). `tests/test_slim_check.py` checks that every integration selects
the files named after it.

The integrations are split across 4 parallel nodes (round-robin in manifest order,
`--shard <node>/<nodes>`); one node's log covers its share.

When it runs, and for which integrations:

- every integration, on a feature branch that changes something slim installs depend on
  (`requirements*`, `requirements/`, `setup.py`, the manifest, `Dockerfile`, `.dockerignore`,
  `resources/`, `scripts/select_*.py`, the image checks and the CI setup, `scripts/slim_checks/`,
  the slim tests, `.circleci/`), or when the setup cannot list the changed files (fail-open);
- every integration, on a feature branch that changes other agent code the clients can import
  (any `apollo/**/*.py` outside `apollo/integrations/` and `apollo/interfaces/`; slim-core
  covers the entry points);
- the integrations a feature branch's client code or tests belong to, when it changes files
  under `apollo/integrations/` or `tests/` and nothing above (Markdown files never count) (`slim_check.py affected`: a
  client module or a helper named after an integration, or a test file, maps to its
  integration; shared code such as `apollo/integrations/db/base_db_proxy_client.py`, core code
  such as the storage readers in `apollo/integrations/s3/`, a client module that agent code
  outside `apollo/integrations/` imports (the AWS secrets and KMS clients, for example), a
  helper that code outside its own package or such a client imports, directly or through
  another module of its package (`aws/aws_utils.py`), the
  CTP defaults, the proxy client factory or a test helper maps to all of them);
- every integration in the merge queue and on every merge to `main`.

`build-ok` requires it when it runs, so it gates the merge queue.

### Slim image checks

The `image-check` job with `integrations` set builds the image with `--build-arg
MCD_INTEGRATIONS=<selection>` (and, for `proxied`, `cloud`: `--build-arg MCD_CLOUD=<cloud>`) and
runs the [image contract checks](image-contract-tests.md),
which follow the image's own selection.

A step before the contract checks fails if the image's `MCD_INTEGRATIONS` is not the
selection it was built with.

- Pull requests, on the same packaging changes as `slim-extras` (not on client-only changes, not
  on `main` or in the merge queue):
  `slim-image-check-proxied`, `proxied` with `oracle,sql-server` and `MCD_CLOUD=none`. Oracle
  (Instant Client) and SQL Server (ODBC) need the most from the image, and two integrations at
  once exercise the selection's merge, so one build covers all three; with no cloud the image
  must ship no cloud SDK at all. `build-ok` requires it when it runs.
- Nightly, one per shipped target: `lambda` with `snowflake` (one integration), `cloudrun` with
  `databricks,postgres` (two), `proxied` with `oracle` and `MCD_CLOUD=gcp`, `azure` with
  `sql-server` (ODBC). Each ships its own cloud's SDK and no other cloud's (the `imports`
  check).

### Nightly

The `slim-nightly` workflow: `slim-core`, `slim-extras` and the four nightly slim images. It runs
in a pipeline on `main` triggered with the pipeline parameter `slim_nightly=true`, which runs
that workflow instead of `build-and-deploy`.

**Nothing triggers it yet.** It needs a CircleCI scheduled trigger on `main` with
`slim_nightly=true` (project settings, by a project admin), or a manual trigger. Until then the
four nightly slim images (`lambda`, `cloudrun`, `proxied` with `oracle` alone, `azure`) run
nowhere: pull requests build only the `proxied` slim image, and no build covers the slim
`lambda`, `cloudrun` or `azure` images. `slim-extras` does not depend on it: it runs in the
merge queue and on `main`.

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
slim jobs: slim-core, extras (changed client code or tests of: snowflake)
slim-extras: snowflake
```

When it narrows `slim-extras`, it passes the pipeline parameters `slim_extras_integrations`
(csv) and `slim_extras_parallelism` (at most 4 nodes, no more than the integrations) to the
continuation; their defaults (empty, 4) mean every integration on 4 nodes.

## Cost

Measured on CircleCI in the pipeline of the pull request that added these jobs (docker
`medium` for the venv jobs, the `image-check` machine for the image):

| Job | Time | When |
|---|---|---|
| `slim-core` | about 1 minute | every pipeline |
| `slim-extras`, every integration | 4 nodes of 3.5 to 5 minutes (about 16 node-minutes, 21 to 53 seconds per integration) | slim-relevant branches, merge queue, `main` merges, nightly |
| `slim-extras`, the integrations a branch's client code or tests touch | one node per integration up to 4: each node's setup (checkout, unixODBC, wheel) plus 21 to 53 seconds per integration; not measured on its own yet | client-only branches |
| `slim-image-check-proxied` (`oracle,sql-server`) | about 1.5 minutes | slim-relevant branches |
| four nightly slim images | not measured yet; at most the full image check of the same target (2.5 to 3.5 minutes) | nightly |

Added CI minutes: about 1 per pipeline everywhere; about 18 more on a branch that changes what
slim installs depend on; on a branch that changes only client code or tests, one node's setup
and 21 to 53 seconds per integration it touches; about 17 per merge queue entry and per merge to `main`; at most about 31 per
night once it is scheduled. The jobs need nothing upstream and run in parallel with the Docker
test jobs. On a branch they finish before those do; in the merge queue `build-ok` waits about
18 minutes for the image builds, vulnerability scans and golden agents, so `slim-extras`
(about 5 minutes of wall time) does not delay it.

## Running locally

Plain venvs under `/tmp/slim-venvs` (override with `SLIM_VENVS`), no Docker. The wheel is built
from a copy of the checkout without `build/` and `*.egg-info`, so a stale local build cannot hide
a missing package. CI runs them on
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

A slim image: `make image-check TARGET=proxied MCD_INTEGRATIONS=oracle,sql-server MCD_CLOUD=none`.

The check script alone, in a venv you prepared: `python scripts/slim_checks/slim_check.py core`,
`... extra <name>`, `... cloud <name>`, `... clouds` (the manifest's cloud names), `... tests
<name>` (the test files of one integration), `... names`,
`... affected <changed files>` (the integrations a change can break, or `all`).
