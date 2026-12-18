# Layer 3: branch images on a real test agent

Layer 3 of the agent change checks (YET-3659) deploys a branch's agent image to a standing
test agent and validates that agent's connections through the Monte Carlo API, before the
change merges. Layers 1 and 2 are the [image contract checks](image-contract-tests.md) and
the [impact map](impact-map.md). Only AWS is wired; GCP and Azure follow the same pattern.

It is **on** by default: the setup config's `layer3_enabled` pipeline parameter defaults to
true (see [Switching it off](#switching-it-off) to skip it or turn it off). Layer 3 jobs are
not required by `build-ok`, so a failed run does not block a merge.

## What runs when

The setup job (`.circleci/config.yml`, `scripts/image_checks/pipeline_setup.py`) keeps the
Layer 3 jobs of a platform only when all of these hold:

- `layer3_enabled` is true (the default);
- the pipeline is for a branch of this repository: not a tag, `dev`, `main`, a merge-queue
  branch (`gh-readonly-queue/*`) or a pull request from a fork;
- the branch is not one the roles' trust excludes (see [Roles](#roles)): a Dependabot
  branch (`dependabot/*`) or a branch pushed by an AI agent (`mcd-claude-orchestrator/*`,
  `tank/*`, `rybot/*`), none of which may reach AWS without a person. The jobs could not
  assume the roles there, so a requirements bump would fail in `layer3-build-push-aws`.
  A packaging change on those branches gets Layers 1 and 2 only (the image checks still
  run); for Layer 3, a person pushes the change to a branch of their own;
- the branch changes packaging (`requirements*`, `Dockerfile`, `.dockerignore`,
  `resources/`, `scripts/select_integrations.py`, `scripts/select_requirements.py`) against
  `main`;
- the impact map lists the platform in `platforms`. If the impact map is missing or fails,
  every wired platform runs and every connection type is validated (fail-open).

It passes two pipeline parameters to the continuation: `layer3_platforms` and
`layer3_connection_types` (csv of REST v2 connection types; `all` when the impact map gave
none to go by). When the conditions don't hold, the Layer 3 jobs are removed from the
config; nothing about Layer 3 runs.

Per platform (AWS shown), with context `apollo-agent-layer3`:

| job | what it does |
|---|---|
| `layer3-build-push-aws` (after `run-linter`) | Assumes the build role with CircleCI OIDC (`$CIRCLE_OIDC_TOKEN_V2`). Builds the `lambda` image as `<next>rc<pipeline>` (the `generate-version-number-dev` version, `build_number` = pipeline number, `--provenance=false`: a single-platform manifest), runs the image contract checks on it and pushes it to the Layer 3 repository. Records the pushed image's manifest digest in `.l3/branch-image.json` (`ci_steps.py record-image`) and persists that one file to the workspace ([by digest](#updates-are-by-digest-never-by-tag)). Then mirrors the latest release (highest `v*` tag reachable from `origin/main`) as tag `<release>` if it is not there yet ([release mirror](#the-release-mirror)). |
| `layer3-run-aws` (after the build) | Attaches the workspace (the branch image's digest). Writes the test connection ids from the context to a file. Assumes the run role (2 h session). Acquires the test agent's lease (`scripts/layer3/agent_lease.py`, waits up to 45 min for another branch) and renews it in a background step; every later step first checks it still holds the lease and fails at once if it was lost. Checks the release tag is the published image ([release mirror](#the-release-mirror)) and writes the checked digest to `.l3/release-image.json`, then updates the test agent's Lambda function twice (`ci_steps.py update-image --digest`: `UpdateFunctionCode` with `<repo>@sha256:<digest>`, then waits for `LastUpdateStatus` `Successful`, failing on `Failed` or after 10 min, and fails unless the function's `CodeSha256` is that digest): to the release's digest (reset), then to the branch image's digest (upgrade). Waits for agent health to report the branch version, build and image digest (`mc_check.py health --expect-image-digest`), runs the [gate](#the-gate), and releases the lease (`when: always`). |

The lease makes branches take turns on the single test agent.

### Updates are by digest, never by tag

Security's requirement for the run role: `UpdateFunctionCode` is called with an image
digest (`<repository>@sha256:...`), not a tag. `rc` tags stay mutable, and any branch can
assume the build role, so another branch could repoint `<next>rc<pipeline>` between this
pipeline's push and its update; the test agent would then run an image nobody built here. A
digest names one manifest.

- **Branch image.** After the push, `ci_steps.py record-image` takes the digest from docker's
  own record of the push (`docker image inspect`, the `RepoDigests` entry of the Layer 3
  repository; exactly one is required) and checks it equals the `digest:` line of the push
  log. It does not ask the registry what the tag points at: that lookup has the race the
  digest is meant to close. It writes `{"tag", "digest"}` to `.l3/branch-image.json`, which
  the build job persists to the workspace (that file only; no registry name or account id
  in it) and the run job attaches.
- **Release image.** `ci_steps.py verify-release --digest-out` writes the digest it has just
  checked, Docker Hub's published one, to `.l3/release-image.json`. The mirror keeps the
  digest, so the same manifest is in the Layer 3 repository. The reset uses that file, in
  the same job: one lookup, and what was checked is what is deployed.
- **Reading a record.** `ci_steps.py image-digest --file F --expect-tag T` prints the digest
  and exits 2 if the file is missing, malformed or written for another tag.
- **`update-image`** has no `--tag` option and rejects anything that is not
  `sha256:<64 hex digits>` (exit 2) before any AWS call. After `LastUpdateStatus` is
  `Successful` it compares the function's `CodeSha256` (for image functions, the image
  digest without `sha256:`) with the requested digest and exits 1 if they differ.
- **Health** then requires the agent's reported image (`platform_info.image`, the function's
  live `ImageUri`) to end with `@<digest>`. A reported tag is not accepted as evidence.

The run job makes no AWS call beyond `lambda:UpdateFunctionCode`,
`lambda:GetFunctionConfiguration` and `ecr:DescribeImages` (plus the lease table).

### No Terraform in CI

The test agent and its connections are a Terraform stack (module `mcd-agent/aws` 1.0.10,
`remote_upgradable = false`) that only humans apply, with admin credentials. The CI job never
runs Terraform: it changes only the function's image, with direct Lambda calls.

- `remote_upgradable` stays `false`: `true` would replace the function and give the agent's
  own role Lambda-update and ECR rights.
- With `false` the module does not ignore image changes, so the next human `terraform apply`
  points the function back at the stack's pinned release image. That is fine: every run
  resets the image first anyway.
- The module sets the function's `MCD_AGENT_IMAGE_TAG` environment variable at apply time; a
  direct update leaves it naming the old image. Nothing on AWS reads it (only the Cloud Run
  updater does), and the health check's `platform_info.image` is the function's live
  `ImageUri`, which the agent reads with its own `lambda:GetFunction` (granted by the module
  whatever `remote_upgradable` is). So the job does not touch the function configuration.
- The connection ids are a context variable, set from the stack's `connection_ids` output when
  a human changes the connections.

### What the public log shows

This repository's CircleCI logs and artifacts are public. The jobs never print account ids,
ARNs, agent, deployment or connection ids:

- `docker push` and registry output go to files under `.l3/` in the job
  (`scripts/layer3/ci_steps.py quiet`). On success the job prints only the push digest; on
  failure only the `ERROR:` lines, with URLs, ARNs, UUIDs, AWS access key ids and 12-digit
  account ids redacted.
- AWS responses are never printed: the Lambda update prints the tag and digest,
  `LastUpdateStatus`, `State` and, on failure, the reason code; AWS errors print their
  error code only. Image digests are printed (they identify content, not an account); the
  repository they are in never is.
- The connection ids go from the context to an owner-only file; only their types are printed.
- Nothing is stored as an artifact, nothing `cat`s a file, no `set -x`. The workspace gets
  one file, `branch-image.json` (the branch image's tag and digest); the docker logs next
  to it in `.l3/` stay in the job.
- Role ARNs, the function name and the image repository come from the context, which
  CircleCI also masks.
- `mc_check.py` prints versions, the image's tag and digest, connection types, validation
  names and outcomes only.

## The release mirror

The reset needs the latest release in the Layer 3 repository, tag `<release>`. Only the build
role can push, so `layer3-build-push-aws` mirrors it (`ci_steps.py mirror-release`):

- It reads the digest of the `linux/amd64` manifest of Docker Hub's
  `montecarlodata/agent:<release>-lambda` (anonymous pull token), and copies that manifest
  as is with `docker buildx imagetools create --prefer-index=false`: same bytes, same digest,
  a single-platform manifest as Lambda requires. A rebuild (for example a `FROM`-only
  `docker build`) would get a new config digest and re-compressed layer blobs, so nothing
  could prove it is the published image.
- Release tags are immutable in the repository (`rc` tags are not). Two pipelines can both
  find the tag missing and both push; the second push fails. The job then looks the tag up
  again and passes if it exists now, failing otherwise.
- In every case it ends by comparing the tag's digest with Docker Hub's.

**Release not published yet.** `<release>` is the highest `v*` tag reachable from
`origin/main`, taken as soon as the tag is pushed, while the release pipeline publishes
`<release>-lambda` on Docker Hub some minutes later. A job that runs in between (the mirror
in `layer3-build-push-aws`, or the check in `layer3-run-aws`) fails with "release
`<release>` is tagged but its image is not published on Docker Hub yet; rerun this job once
the release pipeline has finished" and exit code 3. Nothing is wrong with the branch:
rerun the job from failed. Any other Docker Hub or registry error (auth, rate limit, 5xx)
exits 2 with the HTTP code, and a digest mismatch exits 1. There is no fallback to the
previous release, because the two jobs each work out the release version and could
disagree.

Any branch can assume the build role, so any branch could push another image under a
release tag nobody has mirrored yet, and immutability would keep it. Before the reset,
`layer3-run-aws` checks again (`ci_steps.py verify-release`) that the tag's manifest digest
equals Docker Hub's `linux/amd64` digest and fails with both digests otherwise. The reset
then uses that digest, not the tag. Fixing a
wrong tag takes an admin: delete the tag (the roles cannot), then the next build mirrors it.
This protects every honest branch's run; it does not stop a branch that edits these jobs
from deploying what it wants to the test agent, which the run role's limits bound.

## The gate

`ci_steps.py validate` runs `mc_check.py validate` on the connection types that are both in
`layer3_connection_types` and in the context's connection id map. Requested types with
no test connection are printed as manual-checklist items and do not fail the job.

If none of the requested types has a test connection (or no type was requested), every
test connection in the map is validated instead, so a run never passes without validating
anything:

```
no test connection on this agent (manual checklist): athena, glue
none of the requested connection types has a test connection here; validating every test connection instead: postgres, snowflake, sql-server
```

The requested types stay on the manual checklist: the fallback does not cover them. The
rest of the gate is the same as for any run (outcomes, retries, expected warnings and
stale notices). `mc_check.py` only gets types that have a test connection, so its summary
counts the connections it validated and `NOT_COVERED` is 0 in CI; the types with no test
connection are the ones on the manual-checklist line. Only when the map itself is empty
is nothing validated, and the job passes.

| outcome per connection | job |
|---|---|
| PASS | passes |
| EXPECTED (every warning is on the [expected-warnings list](#expected-warnings)) | passes |
| WARN (at least one warning that is not on the list) | **passes** (default) |
| FAIL | fails, after retries |
| every connection BACKEND or SKIP (nothing validated) | fails, after retries |
| no requested type has a test connection | every test connection is validated; the rows above apply |
| the agent has no test connection at all | passes, nothing validated |

Validation can fail for a couple of minutes right after a change to the agent (seen after
applies that touched its secret-read policy). So a FAIL is retried: 3 runs, 90 s apart (`validate_attempts`, `validate_retry_wait` on `layer3-run`).
Only the last run counts.

To make WARN fail the job too, set `fail_on_warn: true` on `layer3-run-aws` in the
`build-and-deploy` workflow of `.circleci/continue_config.yml`. EXPECTED still passes then.

### Expected warnings

Some validations warn on every run by design: the test identity deliberately has no access
to some objects, or the test data has nothing for the validation to read. They are listed in
`scripts/layer3/expected_warnings.toml`, so that a new warning stands out in the log:

```
databricks-metastore-sql-warehouse: WARN
  - validate_some_new_check: WARN
  - validate_query_log_table_access: EXPECTED
bigquery: EXPECTED
  - validate_external_table_access: EXPECTED
summary: FAIL=0 PASS=3 EXPECTED=1 WARN=1 SKIP=0 BACKEND=0 NOT_COVERED=0
```

- A listed validation that warns prints as `EXPECTED`. A connection whose only warnings are
  listed ones ends `EXPECTED`; one with any other warning ends `WARN`, with the new
  warnings first. The summary counts the two apart.
- The list never hides a failure: a listed validation that fails is a `FAIL`, and the
  connection fails the gate as before.
- A listed validation that passes prints `stale expected warning: <type> <validation>
  passed; remove it from expected_warnings.toml`. The gate does not fail on it. There is no
  notice for a connection that was not validated in the run or whose run ended BACKEND or
  SKIP.
- The report has, per connection, `expected_warnings` (the listed validations that warned;
  they are also in `failed_validations`) and `stale_expected_warnings`.

To add an entry, add the validation's name to the `[[expected]]` block of its connection
type (the REST v2 type, as in `layer3_connection_types`), or add a block with
`connection_type`, `reason` and `validations`. Keep the reason generic: no names of our
environments, this repository is public. Add one only for a warning that is there by
design; a warning that should go away is fixed on the test connection instead. To remove
an entry, delete the name (and the block when it was the last one). A file that does not
parse, or a block without one of the three keys, fails the step with exit code 2;
`tests/test_mc_check.py` checks the checked-in file.

Health fails the job if the agent doesn't report the branch's version, build and image
digest within `health_timeout` (600 s; `layer3-run` parameter).

## Context `apollo-agent-layer3`

The jobs read these variables (names only; values are set in CircleCI by an org admin).
Restrict the context to this project and to org branches so fork pull requests never get
its secrets. That restriction only decides who can read these variables. It does not decide
who can assume the roles: the role ARNs are not secret, and any job of an org branch can get
an OIDC token the roles trust (see [Roles](#roles)).

| variable | used by | what |
|---|---|---|
| `AWS_REGION` | build, run | region of the Layer 3 registry, lease table and test agent |
| `L3_AWS_BUILD_ROLE_ARN` | build | role assumed with OIDC: push into the Layer 3 repository |
| `L3_AWS_RUN_ROLE_ARN` | run | role assumed with OIDC: lease items, image updates of the test function |
| `L3_AWS_ECR_REPOSITORY` | build, run | Layer 3 image repository, `<registry>/<name>` without a tag |
| `L3_LEASE_TABLE` | run | DynamoDB lease table |
| `L3_AWS_AGENT_ID` | run | Monte Carlo id of the AWS test agent (lease key, health check) |
| `L3_AWS_FUNCTION_NAME` | run | name of the AWS test agent's Lambda function |
| `L3_AWS_CONNECTION_IDS` | run | JSON map of REST v2 connection type to the test agent's connection id (the stack's `connection_ids` output) |
| `MCD_API_ID`, `MCD_API_TOKEN` | run | Monte Carlo test account API key, read by `mc_check.py` (secret) |

### Roles

Security owns and creates both roles; their policies are specified next to the stack
(`ROLES.md`).

| role | job | can |
|---|---|---|
| `mc-apollo-agent-ci-layer3-build` | `layer3-build-push-*` | push and read images in the Layer 3 repository |
| `mc-apollo-agent-ci-layer3-run` | `layer3-run-*` | lease items, read the Layer 3 repository, update the image of the tagged test function |

Both trust CircleCI OIDC V2 tokens of this project for pushes to branches of this
repository, excluding `pull/*` (fork pull requests), `dependabot/*` and the branches AI
agents push: `mcd-claude-orchestrator/*`, `tank/*` and `rybot/*`. The setup script
(`UNTRUSTED_BRANCH_PREFIXES`) and both jobs' branch filters skip the same branches; change
all three together (a test fails when the script and the filters differ). So **anyone who
can push any other branch to this repository can assume them**, from a job they write
themselves, whether or not Layer 3 is switched on and whatever the context's
restrictions. What bounds that: the build role reaches one dev-only repository, release tags
there are immutable and checked against Docker Hub before use, and the run role can change
nothing but the test function's code (its image). Anything else about the agent (its
configuration, connections, IAM) is a human admin `terraform apply` of the stack.

## Switching it off

Layer 3 needs the roles, the applied test agent stack and every context variable above; all
of them exist, and `layer3_enabled` defaults to `true` in `.circleci/config.yml`.

- Skip it for one pipeline: trigger the pipeline with the parameter
  `layer3_enabled = false` (CircleCI "Trigger Pipeline" or the API). A push always uses the
  default, so this is for a pipeline someone triggers by hand.
- Make it opt-in again: set `layer3_enabled`'s default back to `false` in
  `.circleci/config.yml` and in `.circleci/continue_config.yml` (the continuation declares
  the same parameter; a test fails when the two defaults differ, and another when the
  setup's default is not `true`, so update that one in the same change). The setup then
  removes the Layer 3 jobs from every pushed pipeline. This does not stop every run: a
  pipeline triggered with `layer3_enabled = true` on an eligible branch still runs them,
  and a branch keeps the old default until it has that change (until it merges `main`).
- Stop every run: nothing in this repository does that. An org admin can remove the
  variables from the context `apollo-agent-layer3`: the jobs then fail on their check of
  the context, before they reach AWS (they are not required by `build-ok`). The roles
  themselves are Security's (see [Roles](#roles)).

To make it required later, add `layer3-run-aws` to `build-ok`'s `requires`, inside `layer3`
markers like the `image-check` lines.

## Adding GCP or Azure

Add the platform to the `platform` enum of `layer3-build-push` and `layer3-run`, its
credential steps under a `when: equal [<platform>, << parameters.platform >>]` (like the AWS
ones), and a `# layer3:begin <platform>` / `# layer3:end <platform>` block in the workflow
with its context variable names. The setup picks up wired platforms from the markers.

## Reproducing a run locally

Needs: credentials allowed to update the test function (the run role, or a dev admin
profile), the Monte Carlo test account key, Python >= 3.11 with `boto3`.

```bash
export AWS_REGION=<region> AWS_PROFILE=<profile>
export MCD_API_ID=... MCD_API_TOKEN=...       # from your secrets store
export L3_IMAGE_REPOSITORY=<registry>/<repository> L3_AWS_FUNCTION_NAME=<function>
export L3_AWS_CONNECTION_IDS='{"postgres": "<id>", ...}'

python scripts/layer3/agent_lease.py acquire --table <lease table> --agent-id <agent id> \
  --holder "local:$USER" --out /tmp/lease.json
python scripts/layer3/agent_lease.py hold --table <lease table> --lease /tmp/lease.json &

python scripts/layer3/ci_steps.py verify-release --repository-env L3_IMAGE_REPOSITORY \
  --tag <release> --variant lambda --digest-out /tmp/release-image.json
python scripts/layer3/ci_steps.py update-image --function-env L3_AWS_FUNCTION_NAME \
  --repository-env L3_IMAGE_REPOSITORY --label <release> \
  --digest "$(python scripts/layer3/ci_steps.py image-digest --file /tmp/release-image.json)"  # reset
python scripts/layer3/ci_steps.py update-image --function-env L3_AWS_FUNCTION_NAME \
  --repository-env L3_IMAGE_REPOSITORY --label <branch tag> --digest <branch digest>           # upgrade

python scripts/layer3/mc_check.py health --agent-id <agent id> --expect-version <branch tag> \
  --expect-build <build number> --expect-image-digest <branch digest>
python scripts/layer3/ci_steps.py write-connection-ids --env L3_AWS_CONNECTION_IDS \
  --platform aws --out /tmp/connections.json
python scripts/layer3/ci_steps.py validate --connections /tmp/connections.json \
  --requested postgres,sql-server --report /tmp/report.json

kill %1; python scripts/layer3/agent_lease.py release --table <lease table> --lease /tmp/lease.json
```

A branch image can be taken from a CI run (its digest is the "was pushed as" line of
`layer3-build-push-aws`) or built and pushed by hand the same way that job does; `docker
push` prints the digest.

## Code

| file | what |
|---|---|
| `.circleci/config.yml` | `layer3_enabled`; passes the setup's selection to the continuation |
| `.circleci/continue_config.yml` | jobs `layer3-build-push`, `layer3-run`, commands `layer3-release-version`, `layer3-lease-check` |
| `scripts/image_checks/pipeline_setup.py` | which platforms and connection types run |
| `scripts/layer3/ci_steps.py` | OIDC role assumption, quiet docker runs with redaction, release mirror and digest check, image digest records, connection ids file, Lambda image update by digest, the gate |
| `scripts/layer3/agent_lease.py`, `scripts/layer3/mc_check.py` | lease and Monte Carlo checks ([README](../scripts/layer3/README.md)) |
| `scripts/layer3/expected_warnings.toml` | [warnings expected on every run](#expected-warnings), per connection type |

Tests (`tests/test_layer3_*.py`, `tests/test_agent_lease.py`, `tests/test_mc_check.py`) run
in `run-linter` with a bare Python (pytest + boto3).
