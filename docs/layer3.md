# Layer 3: branch images on a real test agent

Layer 3 of the agent change checks (YET-3659) deploys a branch's agent image to a standing
test agent and validates that agent's connections through the Monte Carlo API, before the
change merges. Layers 1 and 2 are the [image contract checks](image-contract-tests.md) and
the [impact map](impact-map.md). Only AWS is wired; GCP and Azure follow the same pattern.

It is **off** until the setup config's `layer3_enabled` pipeline parameter is true
(see [Enabling](#enabling)). Layer 3 jobs are not required by `build-ok`.

## What runs when

The setup job (`.circleci/config.yml`, `scripts/image_checks/pipeline_setup.py`) keeps the
Layer 3 jobs of a platform only when all of these hold:

- `layer3_enabled` is true;
- the pipeline is for a branch of this repository: not a tag, `dev`, `main`, a merge-queue
  branch (`gh-readonly-queue/*`) or a pull request from a fork;
- the branch changes packaging (`requirements*`, `Dockerfile`, `.dockerignore`,
  `resources/`) against `main`;
- the impact map lists the platform in `platforms`. If the impact map is missing or fails,
  every wired platform runs and every connection type is validated (fail-open).

It passes two pipeline parameters to the continuation: `layer3_platforms` and
`layer3_connection_types` (csv of REST v2 connection types; `all` when the impact map gave
none to go by). When the conditions don't hold, the Layer 3 jobs are removed from the
config; nothing about Layer 3 runs.

Per platform (AWS shown), with context `apollo-agent-layer3`:

| job | what it does |
|---|---|
| `layer3-build-push-aws` (after `run-linter`) | Assumes the build role with CircleCI OIDC (`$CIRCLE_OIDC_TOKEN_V2`). Builds the `lambda` image as `<next>rc<pipeline>` (the `generate-version-number-dev` version, `build_number` = pipeline number, `--provenance=false`: a single-platform manifest), runs the image contract checks on it and pushes it to the Layer 3 repository. Then mirrors the latest release (highest `v*` tag reachable from `origin/main`) as tag `<release>` if it is not there yet: a `FROM docker.io/montecarlodata/agent:<release>-lambda` build for `linux/amd64` with `--provenance=false`, so Lambda gets the single-platform manifest it requires. |
| `layer3-run-aws` (after the build) | Assumes the run role (2 h session). Acquires the test agent's lease (`scripts/layer3/agent_lease.py`, waits up to 45 min for another branch) and renews it in a background step; every later step first checks it still holds the lease and fails at once if it was lost. Fetches the agent's Terraform stack from the private stack repository, installs Terraform 1.12.2 (sha256 pinned), `terraform init`, then applies twice: `agent_image=<repo>:<release>` (reset) and `agent_image=<repo>:<next>rc<pipeline>` (upgrade). Reads `terraform output -json` into a file, checks its `agent_id` and `image_repository` match the context, waits for agent health to report the branch version, build and image tag (`mc_check.py health`), runs the [gate](#the-gate), and releases the lease (`when: always`). |

The lease makes branches take turns on the single test agent. Terraform Cloud only stores
the stack's state; Terraform runs in the job.

### What the public log shows

This repository's CircleCI logs and artifacts are public. The jobs never print account ids,
ARNs, agent, deployment or connection ids:

- Terraform output (init, both applies, `output -json`) and `docker push`/registry output go
  to files under `.l3/` in the job (`scripts/layer3/ci_steps.py quiet`). On success the job
  prints only the summary line (`Apply complete! ...`, the push digest). On failure it prints
  only Terraform's `Error:` blocks, with URLs, ARNs, UUIDs, AWS access key ids and 12-digit
  account ids redacted.
- Nothing is stored as an artifact or in the workspace, nothing `cat`s `out.json`, there is no
  `terraform plan` step and no `set -x`.
- Role ARNs and the image repository come from the context, which CircleCI also masks.
- `mc_check.py` prints versions, connection types, validation names and outcomes only.

The full Terraform log can only be seen by re-running locally ([below](#reproducing-a-run-locally)).

## The gate

`ci_steps.py validate` runs `mc_check.py validate` on the connection types that are both in
`layer3_connection_types` and in the stack's `connection_ids` output. Requested types with
no test connection are printed as manual-checklist items and do not fail the job. If none of
the requested types has a test connection, nothing is validated and the job passes.

| outcome per connection | job |
|---|---|
| PASS | passes |
| WARN (optional access missing, e.g. BigQuery or Databricks today) | **passes** (default) |
| FAIL | fails, after retries |
| every connection BACKEND or SKIP (nothing validated) | fails, after retries |

Right after an apply, validation can fail for a couple of minutes while IAM changes
propagate (seen after applies that touched the agent's secret-read policy). So a FAIL is
retried: 3 runs, 90 s apart (`validate_attempts`, `validate_retry_wait` on `layer3-run`).
Only the last run counts.

To make WARN fail the job too, set `fail_on_warn: true` on `layer3-run-aws` in the
`build-and-deploy` workflow of `.circleci/continue_config.yml`.

Health fails the job if the agent doesn't report the branch's version, build and image tag
within the stack's `health_timeout_seconds` (600 s on AWS).

## Context `apollo-agent-layer3`

The jobs read these variables (names only; values are set in CircleCI by an org admin). The
context must be restricted to this project and to org branches; fork pull requests must
never get secrets.

| variable | used by | what |
|---|---|---|
| `AWS_REGION` | build, run | region of the Layer 3 registry, lease table and test agent |
| `L3_AWS_BUILD_ROLE_ARN` | build | role assumed with OIDC: push into the Layer 3 repository |
| `L3_AWS_RUN_ROLE_ARN` | run | role assumed with OIDC: lease items, image-only apply of the test agent stack |
| `L3_AWS_ECR_REPOSITORY` | build, run | Layer 3 image repository, `<registry>/<name>` without a tag |
| `L3_LEASE_TABLE` | run | DynamoDB lease table |
| `L3_AWS_AGENT_ID` | run | Monte Carlo id of the AWS test agent (lease key, health check) |
| `L3_STACK_REPO` | run | git SSH URL of the private repository holding the test agent stacks |
| `L3_STACK_DEPLOY_KEY` | run | base64 of a read-only deploy key of that repository (secret) |
| `L3_AWS_STACK_DIR` | run | folder of the AWS test agent stack in that repository |
| `TF_TOKEN_app_terraform_io` | run | Terraform Cloud token for the stack's state (secret) |
| `MCD_DEFAULT_API_ID`, `MCD_DEFAULT_API_TOKEN` | run | Monte Carlo test account API key: the Terraform provider and `mc_check.py` (secret) |

The roles trust only CircleCI OIDC V2 tokens of this project's branches; their policies are
kept with the stack. The run role can change nothing but the test agent's image: any other
change an apply would make (drift, connections) fails with AccessDenied and needs a human
admin apply of the stack.

## Enabling

1. The roles exist, the context holds every variable above, and the stack's state is in
   Terraform Cloud.
2. Try one pipeline: trigger a pipeline for a packaging branch with the parameter
   `layer3_enabled = true` (CircleCI "Trigger Pipeline" or the API).
3. Enable it for every branch: set `layer3_enabled`'s default to `true` in
   `.circleci/config.yml`.
4. To make it required later, add `layer3-run-aws` to `build-ok`'s `requires`, inside
   `layer3` markers like the `image-check` lines.

### Adding GCP or Azure

Add the platform to the `platform` enum of `layer3-build-push` and `layer3-run`, its
credential steps under a `when: equal [<platform>, << parameters.platform >>]` (like the AWS
ones), and a `# layer3:begin <platform>` / `# layer3:end <platform>` block in the workflow
with its context variable names. The setup picks up wired platforms from the markers.

## Reproducing a run locally

Needs: credentials allowed to assume or act as the run role (or a dev admin profile), the
Monte Carlo test account key, Terraform >= 1.11 logged in to Terraform Cloud, a checkout of
the stack repository, Python >= 3.11 with `boto3`.

```bash
export AWS_REGION=<region> AWS_PROFILE=<profile>
export MCD_DEFAULT_API_ID=... MCD_DEFAULT_API_TOKEN=...   # from your secrets store
export MCD_API_ID=$MCD_DEFAULT_API_ID MCD_API_TOKEN=$MCD_DEFAULT_API_TOKEN
REPO=<registry>/<repository>    # L3_AWS_ECR_REPOSITORY
STACK=<stack checkout>/<stack folder>

python scripts/layer3/agent_lease.py acquire --table <lease table> --agent-id <agent id> \
  --holder "local:$USER" --out /tmp/lease.json
python scripts/layer3/agent_lease.py hold --table <lease table> --lease /tmp/lease.json &

terraform -chdir="$STACK" init
terraform -chdir="$STACK" apply -var agent_image=$REPO:<release>     # reset
terraform -chdir="$STACK" apply -var agent_image=$REPO:<branch tag>  # upgrade
terraform -chdir="$STACK" output -json > /tmp/out.json

python scripts/layer3/mc_check.py health --agent-id <agent id> --expect-version <branch tag> \
  --expect-build <build number> --expect-image-tag <branch tag>
python scripts/layer3/ci_steps.py validate --outputs /tmp/out.json --requested postgres,sql-server \
  --report /tmp/report.json

kill %1; python scripts/layer3/agent_lease.py release --table <lease table> --lease /tmp/lease.json
```

A branch image can be taken from a CI run (tag `<next>rc<pipeline>` in the repository) or
built and pushed by hand the same way `layer3-build-push-aws` does. Locally Terraform output
is your own; keep it out of public places all the same.

## Code

| file | what |
|---|---|
| `.circleci/config.yml` | `layer3_enabled`; passes the setup's selection to the continuation |
| `.circleci/continue_config.yml` | jobs `layer3-build-push`, `layer3-run`, commands `layer3-release-version`, `layer3-lease-check` |
| `scripts/image_checks/pipeline_setup.py` | which platforms and connection types run |
| `scripts/layer3/ci_steps.py` | OIDC role assumption, quiet Terraform/docker runs with redaction, stack output checks, the gate |
| `scripts/layer3/agent_lease.py`, `scripts/layer3/mc_check.py` | lease and Monte Carlo checks ([README](../scripts/layer3/README.md)) |

Tests (`tests/test_layer3_*.py`, `tests/test_agent_lease.py`, `tests/test_mc_check.py`) run
in `run-linter` with a bare Python (pytest + boto3).
