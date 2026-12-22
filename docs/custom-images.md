# Building an agent image with only some integrations

By default every agent image ships the Python packages of every integration. If you only use a
few integrations, you can build your own image with core plus those integrations: fewer
packages to install, scan and audit. Pass the integrations as the `MCD_INTEGRATIONS` build
argument.

## Before you build

- **Source.** Clone the agent repository and check out the version you want to run. Agent
  version `X.Y.Z` is built from the git tag `vX.Y.Z`. Only versions whose checkout contains
  this file (`docs/custom-images.md`) take `MCD_INTEGRATIONS`: an older one ignores the
  argument (Docker only warns about an unused build argument) and builds a full image.

  ```shell
  git clone https://github.com/monte-carlo-data/apollo-agent.git
  cd apollo-agent
  git checkout v<version>
  test -f docs/custom-images.md  # selections supported
  ```

- **Version and build number (required).** A custom image must report the version it was
  built from: pass `--build-arg code_version=<version> --build-arg build_number=<build_number>`
  with the release's own values. Monte Carlo decides which features and connection types an
  agent supports from its build number. A number that is too low (or missing) makes Monte Carlo
  treat the agent as older, and its connections fail with an "agent needs to be upgraded" error;
  one that is too high makes Monte Carlo use features the agent does not have. A build with
  `MCD_INTEGRATIONS` set to a list fails when `code_version` is missing (`local`) or starts with
  `v`, or `build_number` is not a positive integer, but it checks only that shape: it cannot tell
  whether the number is the right one for that version. `code_version` is the version without
  the `v` (`1.15.9` for `v1.15.9`); the two values go in separate arguments. The build number is
  not in the repository: use the exact pair that Monte Carlo's published image of the same
  version prints as `<version>,<build_number>`:

  ```shell
  docker run --rm --platform linux/amd64 --entrypoint python \
    montecarlodata/agent:<version>-cloudrun apollo/agent/settings.py
  # e.g. for 1.15.9 it prints 1.15.9,4339
  ```

  This pulls the published `cloudrun` image (about 600 MB to download, 1.8 GB on disk); remove
  it afterwards with `docker rmi montecarlodata/agent:<version>-cloudrun`.
- **Docker.** BuildKit (the default builder since Docker 23) builds only the stages a target
  needs; the legacy builder works but builds every stage, and does not take `--provenance`
  (needed for Lambda, see [AWS Lambda](#aws-lambda)). Images are `linux/amd64`. On
  an ARM machine (Apple Silicon, Graviton) Docker emulates amd64, and a build takes several
  times longer than on an amd64 host: expect tens of minutes for a first, uncached build.
- **Python 3.11 or newer** on the build host, only to list the integration names and to run
  the image checks below; the build itself runs its scripts inside Docker. With an older
  Python they stop with one line saying so (macOS ships 3.9: install a newer `python3`).

Then build, from the checkout's root:

```shell
docker build --platform linux/amd64 --target lambda --provenance=false \
  --build-arg MCD_INTEGRATIONS=snowflake,postgres \
  --build-arg code_version=<version> --build-arg build_number=<build_number> \
  -t my-agent:lambda .
```

(`--provenance=false` is for Lambda; see [Deploy and register](#aws-lambda).)

`MCD_INTEGRATIONS` takes a comma-separated list of integration names: the
`[integrations.<name>]` tables of `apollo/integrations/integrations.toml`, the same names the
agent's `MCD_INTEGRATIONS` environment variable takes (see [integrations.md](integrations.md)).
For example `snowflake`, `bigquery`, `databricks`, `postgres`, `sql-server`, `looker`,
`tableau`. Names are case-insensitive. To list every name the checkout knows:

```shell
python3 scripts/select_integrations.py --list
```

Some names cover more than one connection type, and some products have two names:

- `postgres` serves Postgres and Redshift connections; there is no separate `redshift`.
- `databricks` serves both Databricks connection types (SQL warehouse and REST); there is no
  separate `databricks-rest`.
- `sql-server` serves SQL Server, Azure SQL and Fabric connections.
- `looker` serves the Looker API connection. `looker-git` serves the Git connection Monte Carlo
  uses to read a Looker project's LookML from its repository, as part of Looker view
  collection, so it is only useful together with `looker`. `looker` works without it: select
  `looker` alone if you only connect Looker's API, and `looker,looker-git` if you also connect
  the project's Git repository.
- `salesforce-crm` (Salesforce CRM) and `salesforce-data-cloud` (Salesforce Data Cloud) are
  separate integrations with separate packages; select the ones you connect.
- `fivetran` is needed only when the Fivetran API credentials are self-hosted (kept in your
  environment and read by the agent). With credentials stored in Monte Carlo, Fivetran
  connections are served by the agent's core connection types and work on any image, with or
  without `fivetran`.
- `azure-data-factory` is always needed for Azure Data Factory connections: its connection
  type is the only one that serves them.

The default, `all`, builds the full image: the same packages and files as without the
argument. Its environment sets `MCD_INTEGRATIONS=all`, which the agent treats like an unset
variable: it serves every integration.

## Targets

Build from a checkout of the agent version you want to run. Every target takes the arguments
the same way; only the target and, for your own registry, the tag change. Each example needs
the version and build number (see [Before you build](#before-you-build)), shown here as
`<version args>` for `--build-arg code_version=<version> --build-arg build_number=<build_number>`:

| Platform | Target | Example |
|---|---|---|
| AWS Lambda | `lambda` | `docker build --platform linux/amd64 --target lambda --provenance=false --build-arg MCD_INTEGRATIONS=snowflake <version args> -t my-agent:lambda .` |
| Your own container platform (Docker, Kubernetes, ECS), on any cloud or none | `proxied` | `docker build --platform linux/amd64 --target proxied --build-arg MCD_INTEGRATIONS=snowflake --build-arg MCD_CLOUD=aws <version args> -t my-agent:proxied .` |
| AWS behind a proxy | `aws_proxied` | `docker build --platform linux/amd64 --target aws_proxied --build-arg MCD_INTEGRATIONS=snowflake <version args> -t my-agent:aws-proxied .` |
| GCP Cloud Run | `cloudrun` | `docker build --platform linux/amd64 --target cloudrun --build-arg MCD_INTEGRATIONS=snowflake <version args> -t my-agent:cloudrun .` |
| Azure Functions | `azure` | `docker build --platform linux/amd64 --target azure --build-arg MCD_INTEGRATIONS=snowflake <version args> -t my-agent:azure .` |

A full image (`MCD_INTEGRATIONS=all`, the default) builds without them, but reports version
`local`, build `0`: pass the release's values there too if you deploy it.

The `proxied` target was called `generic` before, and `--target generic` still builds the same
image. It is not Monte Carlo's Generic agent (the egress agent): to build a custom image of
that agent, use hermes-agent's
[`scripts/build_slim_generic.sh`](https://github.com/monte-carlo-data/hermes-agent/blob/main/scripts/build_slim_generic.sh)
(see its [slim-generic-agent.md](https://github.com/monte-carlo-data/hermes-agent/blob/main/docs/slim-generic-agent.md)).

## Cloud

A custom image ships the SDK of one cloud only: the cloud the agent runs on. The agent uses it
for its credential backend (self-hosted credentials kept in a secret manager) and for its
storage bucket. The cloud follows the target:

| Target | Cloud | Credential backend | Storage (`MCD_STORAGE`) |
|---|---|---|---|
| `lambda`, `aws_proxied` | AWS | AWS Secrets Manager | `S3` |
| `cloudrun` | GCP | GCP Secret Manager | `GCS` |
| `azure` | Azure | Azure Key Vault | `AZURE_BLOB` |
| `proxied` | `MCD_CLOUD` build argument | that cloud's | that cloud's |

For `proxied`, a custom image needs the `MCD_CLOUD` build argument: `aws`, `gcp`, `azure`, or
`none` for an agent that uses no cloud service (credentials in environment variables or files,
storage `S3_COMPATIBLE`, for example MinIO). `MCD_CLOUD` is for `proxied` only: the other
targets fail the build when it is set. A full image ships every cloud's SDK and takes no
`MCD_CLOUD`.

Whatever the cloud, credentials in environment variables or files and `S3_COMPATIBLE` storage
always work. An integration keeps the libraries it needs itself, whatever the cloud: a
`cloudrun` image with `bigquery` has Google's BigQuery libraries, and so does a `lambda` one.

**Limitation: a custom image serves only its own cloud.** It cannot use credentials or storage
from a cloud other than the one it runs on:

| Target | Not supported in a custom image |
|---|---|
| `lambda`, `aws_proxied` | credentials in GCP Secret Manager or Azure Key Vault; `GCS` or `AZURE_BLOB` storage |
| `cloudrun` | credentials in AWS Secrets Manager or Azure Key Vault; `S3` or `AZURE_BLOB` storage |
| `azure` | credentials in AWS Secrets Manager or GCP Secret Manager; `S3` or `GCS` storage |
| `proxied` | the credential backends and storage of every cloud but `MCD_CLOUD`'s (all of them with `none`) |

Full images (`MCD_INTEGRATIONS=all`, the images Monte Carlo publishes) are not affected: they
ship every cloud's SDK and serve every combination. If your agent needs credentials or storage
in another cloud, deploy a full image. A custom image refuses such a request with
`IntegrationNotAvailableError`, for example:

```
This agent image was built without Azure support (cloud-azure), so it cannot use self-hosted credentials of type azure_key_vault. A custom agent image serves only the cloud it was built for, here AWS. To use it, use a full agent image, or a proxied custom image built with MCD_CLOUD=azure.
```

Postgres connections that authenticate with an Azure managed identity need an `azure` image (or
a `proxied` one with `MCD_CLOUD=azure`).

## What the image contains

- Core (the agent itself and its web server), the SDK of the cloud it runs on (see
  [Cloud](#cloud)), plus the Python packages of the listed integrations, at the versions pinned in `requirements.txt`: the image
  installs the subset of the lock those integrations need (`scripts/select_requirements.py`,
  see [requirements.md](requirements.md)). Nothing is resolved anew and nothing is downloaded
  when the agent runs.
- Only the system packages core and the listed integrations need (see
  [System packages](#system-packages)): a Snowflake-only image has no ODBC driver, no Oracle
  Instant Client and no Kerberos tools. The subset installs without resolving anything
  (`pip install --no-deps`) and the build runs `pip check`, so a subset missing a dependency
  fails the build instead of pulling an unpinned package from the index.

How much smaller: the Python packages of the integrations you leave out, and the system
packages of `sql-server` and `oracle` unless you list them, which are most of the saving; see
[System packages](#system-packages) for measured sizes per target.
- `MCD_INTEGRATIONS` set in the image's environment: the agent serves only those integrations
  (plus core connection types) and answers any other connection with
  `IntegrationNotAvailableError` ([integrations.md](integrations.md)). The agent enforces this
  variable; when it is not set, it enforces the custom build marker's list instead (below), so
  an image whose environment lost the variable still refuses what it was built without. If the
  two differ, the variable wins and health warns. A builder of its own image (another
  Dockerfile on its own base) should still set `ENV MCD_INTEGRATIONS` to the same list, as this
  Dockerfile does: it keeps the selection visible in the deployment's environment and in health.
- A cloud marker, `apollo/agent/custom_build_cloud`, naming the image's cloud (`aws`, `gcp`,
  `azure` or `none`); the agent refuses credential backends and storage of any other cloud.
- A custom build marker, `apollo/agent/custom_build`, listing the integrations. The agent's
  health response reports `platform_info.custom_build: true` and the integrations
  (`platform_info.custom_build_integrations`) and the image's cloud
  (`platform_info.custom_build_cloud`: `aws`, `gcp`, `azure` or `none`), and the agent refuses every remote update
  request (new image, new parameters, restart) with `RemoteUpgradeNotSupportedError`, whatever
  `MCD_AGENT_IS_REMOTE_UPGRADABLE` says: an upgrade would replace your image with a full one.
  To upgrade, build a new image from the new agent version and redeploy it
  ([integrations.md](integrations.md#custom-images-and-remote-upgrades)).

An image built with `all` has no markers, its environment says `MCD_INTEGRATIONS=all`, and it
behaves like the images Monte Carlo publishes.

## System packages

The manifest also lists what each integration needs outside Python, in its `system_packages`
field, and the `[system_packages.<name>]` table at the end of the manifest says what each name
installs. An image installs core's and those of the listed integrations, and nothing else:

| Name | What it is | Needed by |
|---|---|---|
| `git` | git | core (the build installs a requirement from a git URL; Looker views are cloned with it) |
| `curl` | curl | core (downloads at build time; health checks from inside the container) |
| `msodbcsql17` | Microsoft ODBC Driver 17 for SQL Server and unixODBC | `sql-server` |
| `kerberos` | MIT Kerberos client tools (`kinit`) | `sql-server` (Windows authentication with a password) |
| `oracle-instant-client` | Oracle Instant Client Basic and libaio | `oracle` (thick mode) |
| `oracle-pki` | Oracle's `orapki` wallet tool and a minimal Java runtime for it | `oracle` (thick-mode TLS) |
| `libcrypt` | `libcrypt.so.1` | `db2` |
| `openssh-client` | `ssh` | `looker-git` (SSH clones); the Lambda image has it anyway, as a dependency of `git` there |

What to expect in size: leaving out the system packages of `sql-server` and `oracle` saves
about 0.44 GB per image (0.48 GB for `lambda`), whatever else the selection has. That is most of
what a custom image saves: Python packages are a smaller share, so an image with three
integrations is only a little bigger than one with a single one. Measured on linux/amd64 (GB):

| Target | `all` | `snowflake` | `snowflake,databricks,bigquery` |
|---|---|---|---|
| `system-base` | 0.73 | 0.29 | 0.29 |
| `proxied` | 1.76 | 0.47 | 0.87 |
| `cloudrun` | 1.76 | 0.48 | 0.88 |
| `lambda` | 2.81 | 1.21 | 1.60 |
| `azure` | 3.76 | 2.49 | 2.89 |

The `azure` figures include the Azure Functions base image, about 2.4 GB on its own.

Notes:

- Of the integrations, only the Microsoft ODBC driver links the Kerberos (GSSAPI) libraries; no
  Python driver in the agent does. Hive's `GSSAPI` authentication needs a Python Kerberos module
  the agent doesn't ship, so it needs nothing here. The libraries themselves stay in every image:
  `libcurl`, which `git` and `curl` use, depends on them. What `kerberos` adds is `kinit`.
- Leaving a package out removes only what the build adds. Some base images already ship parts
  of them: the Lambda base image has the Kerberos libraries, and the Azure Functions base image
  has ODBC Driver 18, unixODBC and the Kerberos libraries.
- Microsoft's licence terms: the build accepts them (`ACCEPT_EULA=Y`) only in the step that
  installs ODBC Driver 17, so with `sql-server` (or `all`) it accepts the terms of the Microsoft
  ODBC driver, as the full image always has. Without `sql-server`, the `proxied`, `aws_proxied`,
  `cloudrun`, `lambda` and `system-base` images have no Microsoft driver and no `ACCEPT_EULA` in
  their environment. The `azure` image is the exception: its base image, Microsoft's Azure
  Functions image, sets `ACCEPT_EULA=Y` in its environment and ships ODBC Driver 18
  (`/opt/microsoft/msodbcsql18`) and `mssql-tools18`, whatever the selection. The build leaves
  them as they are; removing them would mean replacing that base image. The `system` image
  check fails any other target with `ACCEPT_EULA` in its environment, or with a Microsoft ODBC
  driver or SQL Server tools (`/opt/mssql-tools*`) that the selection doesn't account for; on
  `azure` it reports which of the base image's pieces are actually there.
- What the build fetches and what ships: the Oracle Instant Client is downloaded from Oracle
  only when `oracle` is selected. The `orapki` jars (from Maven Central) and the Java runtime
  they run on are built in a separate stage (`oracle-pki-builder`, from the
  `amazoncorretto` image) on every build, whatever the selection, because Docker builds every
  stage a target refers to; an image without `oracle` doesn't copy them in. A build without
  `oracle` therefore still needs Maven Central and the `amazoncorretto` image. Nothing is
  downloaded when the agent runs.

### The `system-base` image

The `system-base` target is the system layer alone (no agent code, no Python packages), for
images that install the agent into their own environment on top of it. It takes the same
arguments; a selection is checked for the version and build number here too, although
`system-base` has no version file of its own:

```shell
docker build --platform linux/amd64 --target system-base \
  --build-arg MCD_INTEGRATIONS=snowflake,postgres \
  --build-arg code_version=<version> --build-arg build_number=<build_number> \
  -t my-agent:system-base .
```

Built with `all` (the default) it has every integration's system packages, as the published
`<version>-system-base` image does. An image built on a custom `system-base` must install the
same selection's Python packages, plus the SDK extra of the cloud it runs on (`cloud-gcp` or
`cloud-azure`; none for AWS, whose SDK is core), for example
`pip install "mcd-agent[snowflake,postgres,cloud-gcp]"` (see [requirements.md](requirements.md)),
and set `MCD_INTEGRATIONS` to it.

## Errors

The build fails, in its first stage, when `MCD_INTEGRATIONS` is empty, names an
integration the manifest doesn't list, or combines `all` with names:

```
select_integrations: MCD_INTEGRATIONS='snowflak': unknown integration(s): snowflak. Known: ...
```

With a list of integrations, it also fails when `code_version` or `build_number` is missing or
malformed (see [Before you build](#before-you-build)):

```
select_integrations: MCD_INTEGRATIONS=snowflake is a custom build: pass --build-arg code_version=<release version> and --build-arg build_number=<that release's build number> (found code_version='local', build_number='0'); ...
```

Read the pair from the published image of your version and pass both values.

A `proxied` build with a list of integrations fails without `MCD_CLOUD`, and any build fails
when `MCD_CLOUD` names an unknown cloud or is combined with `MCD_INTEGRATIONS=all`. The
`lambda`, `aws_proxied`, `cloudrun` and `azure` targets fail when it is set at all: their cloud
follows the target (see [Cloud](#cloud)).

## Checking an image

With Docker and Python 3.11+ on the build host, `make image-check` runs the same image
contract checks the agent's CI runs ([image-contract-tests.md](image-contract-tests.md)): the
selected integrations' drivers import, the others are absent (except modules of a package the
selection itself needs), the image's cloud SDK imports and no other cloud's SDK is there, the
selected integrations' system packages are there and work (the
ODBC driver loads, `kinit` runs, `orapki` creates a wallet, Oracle thick mode starts, `ssh`
runs) and the others' are absent, every native library resolves, the markers match the selection
and the target's cloud, the entrypoint answers health, and the image reports a release version and build number (not the
defaults `local` and `0`). Run the checks from the checkout the image was built from: they
compare the image with that checkout's lock.

To build a target and check it (the image gets a tag of its own, printed at the end, so runs
sharing a Docker daemon don't overwrite each other):

```shell
make image-check TARGET=lambda MCD_INTEGRATIONS=snowflake
```

For `proxied`, add the cloud: `make image-check TARGET=proxied MCD_INTEGRATIONS=snowflake MCD_CLOUD=aws`.

This build reports version `0.0.0-local`, build `1`, stand-ins for a check only: build the image
you deploy with the release's values.

To check an image you already built, without building:

```shell
make image-check TARGET=lambda IMAGE=my-agent:lambda
```

or `python3 scripts/image_checks/check_image.py --target lambda --image my-agent:lambda`. Only
values given on make's command line count: an `MCD_INTEGRATIONS`, `MCD_CLOUD` or `IMAGE`
exported in your shell is ignored.

The checks run each image with no network, except for `azure`: its health check pulls the
Azurite storage emulator (`mcr.microsoft.com/azure-storage/azurite`) and starts the Functions
host, so it needs access to that registry.

## Deploy and register

Deploy a custom image the way you deploy the agent today, with your image instead of Monte
Carlo's and remote upgrades turned off. The rest follows the agent's deployment page.

Turn remote upgrades off when you first deploy (`remote_upgradable = false` in the AWS, GCP
and Azure Terraform modules). The modules note that changing it later can replace the agent
and require registering it again, and while it is on they ignore later changes to the image.

### AWS Lambda

These steps create a new agent. To switch an existing agent to a custom image, skip steps 3, 5
and 6: keep its deployment and its current `external_id` (Terraform) or `ExternalId`
(CloudFormation) value, blank if it has none, and change the image and the remote-upgrade
setting. With Terraform, if `remote_upgradable` was `true`, the module notes that changing it
can replace the agent, and you then register it again (step 5).

1. Build the `lambda` target with `--provenance=false` (a BuildKit option, the default builder
   since Docker 23):

   ```shell
   docker build --platform linux/amd64 --target lambda --provenance=false \
     --build-arg MCD_INTEGRATIONS=snowflake,postgres \
     --build-arg code_version=<version> --build-arg build_number=<build_number> \
     -t my-agent:lambda .
   ```

   Without `--provenance=false`, Docker can push the image as an OCI image index with a
   provenance attestation, and Lambda rejects it ("image manifest ... not supported"). Lambda
   needs a plain single-platform image.

2. Push it to an Amazon ECR repository in the agent's AWS account, in the region you deploy the
   agent to, and note its digest (it starts with `sha256:`). Create the repository first. Lambda
   must be able to pull from it: in the same account, either the repository policy already
   allows the Lambda service to pull, or the principal that deploys the function has
   `ecr:GetRepositoryPolicy` and `ecr:SetRepositoryPolicy` so Lambda can add it (see AWS's
   [Amazon ECR permissions](https://docs.aws.amazon.com/lambda/latest/dg/images-create.html#gettingstarted-images-permissions)
   for Lambda):

   ```shell
   aws ecr get-login-password --region <region> | \
     docker login --username AWS --password-stdin <account>.dkr.ecr.<region>.amazonaws.com
   docker tag my-agent:lambda <account>.dkr.ecr.<region>.amazonaws.com/<repo>:<version>-custom
   docker push <account>.dkr.ecr.<region>.amazonaws.com/<repo>:<version>-custom
   aws ecr describe-images --region <region> --repository-name <repo> \
     --image-ids imageTag=<version>-custom --query 'imageDetails[0].imageDigest' --output text
   ```

3. **New agent only.** Provision the agent in Monte Carlo to get its External ID, as in step 1 of the
   [AWS deployment page](https://docs.getmontecarlo.com/docs/create-and-register-an-aws-agent).

4. Deploy with your image, pinned by digest, the External ID, and remote upgrades off. Both
   templates take the image URI with `*` in place of the region and fill in the region they
   deploy to:

   - Terraform, module
     [`monte-carlo-data/mcd-agent/aws`](https://registry.terraform.io/modules/monte-carlo-data/mcd-agent/aws/latest):

     ```hcl
     image             = "<account>.dkr.ecr.*.amazonaws.com/<repo>@<digest>"
     region            = "<region>"
     external_id       = "<external id>"
     remote_upgradable = false
     ```

     The module creates the agent in `region` (its AWS provider uses it) and fills it in for the
     `*`, so `region` must be the region of the ECR repository from step 2; it defaults to
     `us-east-1`.

   - CloudFormation, template
     [`aws_apollo_agent.yaml`](https://github.com/monte-carlo-data/mcd-public-resources/blob/main/templates/cloudformation/aws_apollo_agent.yaml):
     `ImageUri` = `<account>.dkr.ecr.*.amazonaws.com/<repo>@<digest>` (it must contain the
     `*`), `ExternalId` = the External ID, and `EnableRemoteUpdates` = `False`. Create the stack
     in the region of the ECR repository from step 2.

5. **New agent only** (or an existing agent that Terraform replaced, see above). Complete the
   registration as on the AWS deployment page, with the Lambda function ARN and
   the invoker role ARN (Terraform outputs `mcd_agent_function_arn` and
   `mcd_agent_invoker_role_arn`; CloudFormation outputs `FunctionArn` and
   `InvocationRoleArn`). The first registration attempt can time out while the new function
   starts; try again.

6. **New agent only.** Add the integrations (connections) the agent should serve. Once the
   agent is registered, integrations you add on its deployment use it, and you add them as you
   normally would (see the end of
   [Complete Registration](https://docs.getmontecarlo.com/docs/create-and-register-an-aws-agent#3-complete-registration)
   on the AWS deployment page). Add only integrations the image was built with: the agent
   answers any other with `IntegrationNotAvailableError`.

7. Confirm. Monte Carlo shows the agent as a custom build, with its integrations. To check the
   agent's record and its live version against what you built, run the
   [stage 2 harness](image-harness.md#switch-then-validate-validate-connections) with the
   **Agent UUID** from the agent's deployment page in Monte Carlo. It needs a Monte Carlo API
   key in `MCD_API_ID` and `MCD_API_TOKEN` (see [API key](image-harness.md#api-key)):

   ```shell
   python3 scripts/harness/validate_with_monte_carlo.py validate-connections \
     --agent-id <agent id> --expect-version <version> --expect-build <build_number> \
     --expect-integrations snowflake,postgres
   ```

   It prints the agent record stored by Monte Carlo (version, build, custom build,
   integrations; it can lag behind a new image) and the live check (version and build from the
   running agent), with a `warning:` line for each mismatch with what you expect. That is the
   confirmation. On an agent with no connections yet, it then ends with an `error:` line,
   `no connection runs on the agent's deployment <id>`, and exit status 2, so don't use it as a
   CI gate until the agent has connections. Run it again after you add them to validate them.

### Other platforms

Follow the platform's deployment page with your image.

- **GCP Cloud Run** (`cloudrun` target): push the image to a registry Cloud Run can pull from,
  such as Artifact Registry, and follow the
  [GCP deployment page](https://docs.getmontecarlo.com/docs/create-and-register-a-gcp-agent).
  The Terraform module
  [`monte-carlo-data/mcd-agent/google`](https://registry.terraform.io/modules/monte-carlo-data/mcd-agent/google/latest)
  takes the image in `image`, and `remote_upgradable = false` turns remote upgrades off.
- **Azure Functions** (`azure` target): follow the
  [Azure deployment page](https://docs.getmontecarlo.com/docs/create-and-register-an-azure-agent)
  with `remote_upgradable = false`. The Terraform module
  [`monte-carlo-data/mcd-agent/azurerm`](https://registry.terraform.io/modules/monte-carlo-data/mcd-agent/azurerm/latest)
  up to version 1.0.6 pulls `image` from Docker Hub only, without credentials, so the image
  must be in a public Docker Hub repository, and `image` must be `<name>:<tag>` (the module
  splits it on `:`), not a digest reference. An image in another registry, or a private one,
  needs a module version that supports it.
- **AWS behind a proxy** (`aws_proxied` target): follow the
  [proxied deployment page](https://docs.getmontecarlo.com/docs/proxied-agent-deployment) with
  your image in place of the published `latest-aws-proxied` image, including in the
  `MCD_AGENT_IMAGE_TAG` environment variable it lists. That deployment has no remote upgrades.

To build a custom image of Monte Carlo's Generic agent (the egress agent), see
[hermes-agent's slim-generic-agent.md](https://github.com/monte-carlo-data/hermes-agent/blob/main/docs/slim-generic-agent.md).

### Upgrades

Monte Carlo does not upgrade a custom build (see
[What the image contains](#what-the-image-contains)). To upgrade, or to add an integration,
check out the new release tag, build with the new version and build number, check the image,
push it, and redeploy with the new digest (or tag, on Azure). To go back to a full image, deploy the published
image the same way; remote upgrades stay off until you turn them on, and turning them on can
replace the agent (see above).
