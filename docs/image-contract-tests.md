# Image contract tests

The agent images run in customers' infrastructure, so a dependency bump that breaks an
image must fail CI before merge, with a message a person or the orchestrator bot can act
on. These checks run against a built image, with the image's own interpreter, and are the
same everywhere they run (YET-3659, layer 1).

## What is checked

`scripts/image_checks/check_image.py --target <target> --image <image>` runs, in fresh
containers with no network:

| Check | What it does |
|---|---|
| `version` | `apollo/agent/settings.py` prints the expected `<code_version>,<build_number>` (`--expected-version`). For an image built with a selection, also without `--expected-version`: the version must not be `local` or start with `v`, and the build must be a positive integer (the shape only) (a custom image must report its release's build number, see [custom-images.md](custom-images.md#before-you-build)). |
| `selection` | Reads the image's integration selection (`MCD_INTEGRATIONS` in the image's environment, see [custom-images.md](custom-images.md)). A full image (`all`, or no value: an image built before selections) must have no custom build marker (`apollo/agent/custom_build`); an image built with a selection must have one, readable by the agent's user, listing exactly the selection (canonical names, sorted). An empty value, `all` with names, or a name the image's `apollo/integrations/integrations.toml` doesn't list fails. Clouds (when the image's manifest has `[clouds]`): a full image must have no cloud marker (`apollo/agent/custom_build_cloud`); an image built with a selection must have one, readable, naming a known cloud (or `none`) and, for every target but `proxied`, the target's own cloud (`lambda` and `aws_proxied` `aws`, `cloudrun` `gcp`, `azure` `azure`). |
| `system` | The system packages of `apollo/integrations/integrations.toml` (`[system_packages.<name>]`, owned by core or by the integrations whose `system_packages` list them) that have `paths`: for a full image every one must be there; for an image built with a selection, those of core and the selected integrations must be there and the others' must be absent (for example `/opt/microsoft/msodbcsql17`, `/usr/bin/kinit`, `/opt/oracle/instantclient`, `/opt/oracle-pki/lib/oraclepki.jar`, `/usr/bin/ssh`), except where a core package brings a piece anyway (`core_brings_on`: ssh on Lambda, which `git` requires there). Licence terms: no image may have `ACCEPT_EULA` in its environment, a Microsoft ODBC driver under `/opt/microsoft` unless `sql-server` is selected (Driver 17), or Microsoft's SQL Server tools (`/opt/mssql-tools*`, which the build never installs), except what the `azure` base image brings: `ACCEPT_EULA`, Driver 18 and `mssql-tools18` (`Target.base_microsoft_odbc`, `base_microsoft_tools`); there the check reports which of them are actually present. Skipped for images whose manifest has no `[system_packages]`. |
| `imports` | Imports every native driver and compiled library the agent uses (`oracledb`, `pyodbc`, `ibm_db`, `teradatasql`, `psycopg2`, `snowflake.connector`, `hdbcli`, `duckdb`, `pyarrow`, ... see `NATIVE_MODULES`) and the target's entry modules. Also runs probes: loads the Oracle Instant Client (thick mode); connects with the registered SQL Server ODBC driver (17 or 18) to a closed local port and requires the driver's own error, so the driver library and what it links (unixODBC, Kerberos) load; runs `kinit`; creates an Oracle wallet with `orapki` on the bundled Java runtime; runs `ssh -V`. For an image built with a selection: core's native modules, the selected integrations' driver modules (the manifest's `imports`) and the entry modules must import; the SDK modules of the image's cloud (the manifest's `[clouds.<name>] imports`) must import and every other cloud's must be absent (a full image imports every cloud's); every other integration's driver modules must be absent (not merely failing to import), unless every package providing one is a package the selection's locked requirements install (dremio's `pyarrow.flight` in a `databricks` image, which needs `pyarrow`; the locked requirements are those of the checkout running the checks, so check an image from the checkout it was built from): then it must import; the rest of `NATIVE_MODULES` (transitive libraries) must import when the image ships them; each probe runs only when its integration (`PROBE_OWNERS`) is selected. |
| `ldd` | Runs `ldd` (or the dynamic loader's `--list`) on every shared object on the interpreter's path, `/opt/oracle/instantclient` and `/opt/microsoft`; fails on any `not found`. Known, harmless gaps are listed with a reason in `LDD_IGNORED`. |
| `health` | Starts the entrypoint and hits health: gunicorn on `/api/v1/test/health` for `proxied` (and the `aws_proxied` entry module, run in the `proxied` image), `aws_proxied` and `cloudrun`; the Lambda handler from the image's `CMD`, called with an API Gateway event; for `azure`, the image's own Functions host entrypoint is started with an [Azurite](https://github.com/Azure/Azurite) storage emulator (Durable Functions needs storage) and a pre-seeded placeholder function key, and health is called through the host. Only `version` and `build` are read from the health response. The Azure host may download its extension bundle from Microsoft's CDN at startup, so `azure` health (and `image-check-azure`) depends on the network: an occasional timeout there is a flake to rerun, not an image problem. |
| `tls` | Starts a TLS 1.3 server in the container that accepts only the hybrid post-quantum group `X25519MLKEM768`, and handshakes with it through `ssl.create_default_context()` and urllib3's `create_urllib3_context()` (what boto3 and requests use), each client in a fresh process: with the image's default OpenSSL config, and for `lambda` also with `OPENSSL_CONF=/var/task/openssl_tls1.cnf` (the opt-in TLS 1.0 policy). Each client must send an `X25519MLKEM768` key share in its first ClientHello: a second ClientHello (a HelloRetryRequest) fails the check. Two control clients keep the check honest, and it fails itself if either misbehaves: one limited to classical groups must be refused, and one that offers `X25519MLKEM768` without a key share must be reported as a HelloRetryRequest. Skipped for `azure` (`Target.no_post_quantum`): its base image links OpenSSL 3.0, which has no ML-KEM. |

Entry modules per target: `proxied`: `apollo.interfaces.generic.main`,
`apollo.interfaces.aws.main`; `cloudrun`: `apollo.interfaces.cloudrun.main`; `lambda`:
`apollo.interfaces.lambda_function.handler`; `azure`: `function_app`.

Placeholders the checks provide, because the real values only exist in a customer's
deployment: an `authorized_user` GCP credentials file and `GOOGLE_CLOUD_PROJECT` for
`cloudrun` (its main module builds a logging client at import), a zero
`APPLICATIONINSIGHTS_CONNECTION_STRING`, Azurite and a function key for `azure`, and `AWS_REGION` for `lambda`.

### Reading a failure

Each failure is one line naming the check, the module or library, and the image, followed
by the underlying error, indented:

```
IMAGE CHECK FAILED: pyodbc import failed in the lambda image
    ImportError: libodbc.so.2: cannot open shared object file: No such file or directory
      File "/var/task/pyodbc/__init__.py", ...
```

The job ends with a summary of every failed check for that image. `grep 'IMAGE CHECK FAILED'`
finds them all.

## Where they run

| Pipeline | Images checked |
|---|---|
| Feature branch, no packaging change | none: no image is built |
| Feature branch, packaging change (`requirements*`, `Dockerfile`, `.dockerignore`, `resources/`, `scripts/select_integrations.py`, `scripts/select_requirements.py`) | the targets `scripts/impact_map.py` selects, built locally by `image-check-<target>` jobs (never pushed). If the impact map is missing, fails or prints something unexpected: all four. |
| Merge queue (`gh-readonly-queue/*`), `dev` | every image the pipeline builds (`azure`, `cloudrun`, `aws_proxied`, `lambda`), inside its build job, before the push (to `queue-agent` / `mcd-queue-agent` from the merge queue, `pre-release-agent` / `mcd-pre-release-agent` from `dev`; see the README's "Where CI pushes images") |
| `v*` tags | none: the release jobs only build and push (`check_image: false`) |

Releases skip the checks because their targets build and push in parallel: a check failing
in one job while another has already pushed would leave the release partially published.
The same commit has already passed every check in the merge queue and on `dev`. In the
release jobs, `check_image: false` drops the local `--load` build (it only feeds the checks)
and the checks; the lambda job's ECR build is the image it pushes, so there only the checks
go.

`build-ok` requires the branch's `image-check-<target>` jobs, so a broken image fails the
required check. `aws_proxied` is not built on branches: it is `proxied` with a different
`CMD`, so `proxied`'s checks cover its entry module and start it.

### How the pipeline is put together

CircleCI dynamic config (project setting "Enable dynamic config using setup workflows"):

1. `.circleci/config.yml` is the setup config. Its `setup` job runs
   `scripts/image_checks/pipeline_setup.py`, which renders `.circleci/continue_config.yml`
   and continues the pipeline with it. All the real jobs live in `continue_config.yml`.
2. In `continue_config.yml`, the branch image jobs sit between
   `# image-check:begin <target>` / `# image-check:end <target>` markers, and lines tagged
   `# image-check:<target>` (in `build-ok`'s `requires`). The setup job drops the ones for
   targets it didn't select. Tags, `dev`, `main` and the merge queue get none of them, so
   their workflows are exactly what they were before dynamic config. The one addition is
   in the merge queue: a queued change that changes packaging or Layer 3's own code
   (`scripts/layer3/`) also gets the [Layer 3](layer3.md) jobs, which `build-ok` requires
   there.
3. The setup job also posts the impact map's `--format markdown` manual checklist as one
   sticky PR comment (`scripts/image_checks/pr_comment.py`). It never fails the build, and
   it is a no-op until a token is provided in `IMPACT_MAP_GITHUB_TOKEN`. The setup job runs
   the branch's own scripts, so whatever token is added there is readable by any branch
   that can trigger a build: use a fine-grained token limited to this repository with only
   pull-request write access.

A change to the checks themselves (`check_image.py`, `in_image.py`) builds and checks all
four targets on the branch.

Slim images (built with `MCD_INTEGRATIONS`) and slim installs have their own jobs, kept by the
same setup step with `# slim:` markers: see [slim-builds-ci.md](slim-builds-ci.md).

## Running locally

Needs Docker and Python 3.11 or newer (`check_image.py` stops with one line on an older one).
Images are built for `linux/amd64` (emulated on Apple Silicon, so slower). Each build gets a tag
of its own (`apollo-check:<target>-<time>-<pid>`, printed at the end), so runs sharing a Docker
daemon don't overwrite each other; `make image-check TARGET=lambda IMAGE=<tag>` checks an
existing image without building. Only values on make's command line count, not exported ones.

```bash
make image-check TARGET=lambda
```

```bash
make image-checks
```

An image with only some integrations (the checks follow the image's own selection):

```bash
make image-check TARGET=lambda MCD_INTEGRATIONS=snowflake
```

Check an image you already built, or run a subset of checks:

```bash
python3 scripts/image_checks/check_image.py --target azure --image my-azure:tag --checks imports,ldd
```

Unit tests for the scripts (they also run in the `run-linter` job, since the `tests` Docker
stages don't copy `scripts/`):

```bash
make test-image-checks
```

## Adding to the checks

- A new native driver: add its module to `NATIVE_MODULES` in `check_image.py`, and to its
  integration's `imports` in `apollo/integrations/integrations.toml` (for images built with
  a selection). A new probe needs an owner in `PROBE_OWNERS`.
- A new image target: add a `Target` to `TARGETS`, a marker block and `build-ok` line in
  `continue_config.yml`, and the name to `TARGETS` in `pipeline_setup.py`.
- A library `ldd` can't resolve and that is never loaded: add it to `LDD_IGNORED` with the
  reason. Don't ignore a library a driver needs.
