# Building an agent image with only some integrations

By default every agent image ships the Python packages of every integration. If you only use a
few integrations, you can build your own image with core plus those integrations: fewer
packages to install, scan and audit. Pass the integrations as the `MCD_INTEGRATIONS` build
argument:

```shell
docker build --platform linux/amd64 --target lambda \
  --build-arg MCD_INTEGRATIONS=snowflake,postgres \
  --build-arg code_version=<version> --build-arg build_number=<build_number> \
  -t my-agent:lambda .
```

`MCD_INTEGRATIONS` takes a comma-separated list of integration names: the
`[integrations.<name>]` tables of `apollo/integrations/integrations.toml`, the same names the
agent's `MCD_INTEGRATIONS` environment variable takes (see [integrations.md](integrations.md)).
For example `snowflake`, `bigquery`, `databricks`, `postgres`, `sql-server`, `looker`,
`tableau`. Names are case-insensitive.

Some names cover more than one connection type, and some products have two names:

- `postgres` serves Postgres and Redshift connections; there is no separate `redshift`.
- `databricks` serves both Databricks connection types (SQL warehouse and REST); there is no
  separate `databricks-rest`.
- `sql-server` serves SQL Server, Azure SQL and Fabric connections.
- `looker` serves the Looker API connection. `looker-git` serves the Git connection Monte Carlo
  uses to read a Looker project's LookML from its repository. Neither needs the other to work:
  select `looker` alone if you only connect Looker's API, and add `looker-git` if you also
  connect the project's Git repository.
- `salesforce-crm` (Salesforce CRM) and `salesforce-data-cloud` (Salesforce Data Cloud) are
  separate integrations with separate packages; select the ones you connect.

The default, `all`, builds the full image: the same packages and files as without the
argument. Its environment sets `MCD_INTEGRATIONS=all`, which the agent treats like an unset
variable: it serves every integration.

## Targets

Build from a checkout of the agent version you want to run. Every target takes the argument
the same way; only the target and, for your own registry, the tag change:

| Platform | Target | Example |
|---|---|---|
| AWS Lambda | `lambda` | `docker build --platform linux/amd64 --target lambda --build-arg MCD_INTEGRATIONS=snowflake -t my-agent:lambda .` |
| Generic container (Docker, Kubernetes, ECS) | `generic` | `docker build --platform linux/amd64 --target generic --build-arg MCD_INTEGRATIONS=snowflake -t my-agent:generic .` |
| AWS behind a proxy | `aws_proxied` | `docker build --platform linux/amd64 --target aws_proxied --build-arg MCD_INTEGRATIONS=snowflake -t my-agent:aws-proxied .` |
| GCP Cloud Run | `cloudrun` | `docker build --platform linux/amd64 --target cloudrun --build-arg MCD_INTEGRATIONS=snowflake -t my-agent:cloudrun .` |
| Azure Functions | `azure` | `docker build --platform linux/amd64 --target azure --build-arg MCD_INTEGRATIONS=snowflake -t my-agent:azure .` |

Add `--build-arg code_version=<version> --build-arg build_number=<build_number>` to have the
agent report its version (the defaults are `local` and `0`).

## What the image contains

- Core (the agent itself, its web server and the cloud SDKs it runs on) plus the Python
  packages of the listed integrations, at the versions pinned in `requirements.txt`: the image
  installs the subset of the lock those integrations need (`scripts/select_requirements.py`,
  see [requirements.md](requirements.md)). Nothing is resolved anew and nothing is downloaded
  when the agent runs.
- System libraries (ODBC driver, Oracle Instant Client, Kerberos tools) are installed whatever
  the selection.
- `MCD_INTEGRATIONS` set in the image's environment: the agent serves only those integrations
  (plus core connection types) and answers any other connection with
  `IntegrationNotAvailableError` ([integrations.md](integrations.md)).
- A custom build marker, `apollo/agent/custom_build`, listing the integrations. The agent's
  health response reports `platform_info.custom_build: true` and the integrations
  (`platform_info.custom_build_integrations`), and the agent refuses every remote update
  request (new image, new parameters, restart) with `RemoteUpgradeNotSupportedError`, whatever
  `MCD_AGENT_IS_REMOTE_UPGRADABLE` says: an upgrade would replace your image with a full one.
  To upgrade, build a new image from the new agent version and redeploy it
  ([integrations.md](integrations.md#custom-images-and-remote-upgrades)).

An image built with `all` has no marker, its environment says `MCD_INTEGRATIONS=all`, and it
behaves like the images Monte Carlo publishes.

## Errors

The build fails, before installing anything, when `MCD_INTEGRATIONS` is empty, names an
integration the manifest doesn't list, or combines `all` with names:

```
select_integrations: MCD_INTEGRATIONS='snowflak': unknown integration(s): snowflak. Known: ...
```

## Checking an image

With Docker and Python 3 on the build host, `make image-check` builds a target and runs the
same image contract checks the agent's CI runs ([image-contract-tests.md](image-contract-tests.md)):
the selected integrations' drivers import, the others are absent (except modules of a package
the selection itself needs), the marker matches, the entrypoint answers health.

```shell
make image-check TARGET=lambda MCD_INTEGRATIONS=snowflake
```

To check an image you built yourself:

```shell
python3 scripts/image_checks/check_image.py --target lambda --image my-agent:lambda
```
