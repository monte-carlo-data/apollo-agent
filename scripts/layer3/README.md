# Layer 3 CLIs

Layer 3 deploys a branch-built image to a real test agent on each cloud and checks it
through the Monte Carlo API. The CI job (`layer3-run-aws`, see `docs/layer3.md`) runs, with
no Terraform:

```
agent_lease.py acquire --table T --agent-id ID --holder "$CIRCLE_BUILD_URL" --out /tmp/lease.json
agent_lease.py hold --table T --lease /tmp/lease.json &     # background: renew until the job ends
ci_steps.py verify-release ... --tag <release> --digest-out .l3/release-image.json   # the mirrored release is the published one
ci_steps.py update-image ... --digest <release digest>      # reset (UpdateFunctionCode + wait + CodeSha256 check)
ci_steps.py update-image ... --digest <branch digest>       # upgrade
mc_check.py health --agent-id ID --expect-version V --expect-build N --expect-image-digest sha256:...
ci_steps.py write-connection-ids --env L3_AWS_CONNECTION_IDS --platform aws --out c.json
ci_steps.py validate --connections c.json --requested postgres,athena --report report.json
agent_lease.py release --table T --lease /tmp/lease.json    # always
```

The function is updated by image digest, never by tag (`rc` tags are mutable; another
branch could repoint one between the push and the update). `update-image` has no `--tag`
and rejects anything but `sha256:<64 hex digits>`. The digests travel in two small JSON
files, `{"tag", "digest"}`:

- `.l3/branch-image.json`: written in the build job by `ci_steps.py record-image` (docker's
  `RepoDigests` of the pushed image, cross-checked with the push log) and passed through
  the CircleCI workspace;
- `.l3/release-image.json`: written in the run job by `verify-release --digest-out`.

`ci_steps.py image-digest --file F --expect-tag T` prints a file's digest for
`--digest "$(...)"`.

`ci_steps.py validate` calls `mc_check.py validate --connection-ids c.json:connection_ids`
with the requested types that have a test connection, or with every type in the map when
none of them has one (it prints which).
`--connection-ids FILE[:PATH]` takes a dotted path into any JSON file; the report's `platform`
comes from the nearest `platform` key on that path.

| script | needs | exit codes |
|---|---|---|
| `ci_steps.py` | Python >= 3.9; stdlib, plus boto3 for `update-image` (and `verify-release` when installed, else the AWS CLI) | see `--help`: 0 ok, 1 gate failed or mismatch (including: the function is not at the requested digest after an update, or docker and the push log disagree on the pushed digest), 2 usage (a tag or malformed digest, an image record that is missing or for another tag), AWS, docker or registry error, 3 release image not published on Docker Hub yet (rerun later) |
| `agent_lease.py` | Python >= 3.11, boto3, AWS credentials and region from the environment | 0 ok, 2 usage/AWS error, 3 agent busy past `--wait`, 4 lease lost |
| `mc_check.py` | Python >= 3.11, stdlib only; `MCD_API_ID`, `MCD_API_TOKEN`, `MCD_API_BASE` (default dev API) | health: 0 match, 6 timeout (version, build or image digest not reported in time); validate: 0 something validated (PASS, EXPECTED or WARN) and no FAIL, 1 any FAIL, 7 nothing validated (all BACKEND / NOT_COVERED / SKIP, or no types); 2 usage, or `expected_warnings.toml` unreadable |

Run `<script> <command> --help` for the options.

`mc_check.py` uses only the standard library on purpose: this repo is public and the CI
jobs run it with the bare CI Python, with no install step and no dependency to pin or
audit. pycarlo would cover the GraphQL health call, but not the REST v2
`connections/{id}/validate` and `validations/{id}` endpoints (those are in the separate
`pycarlo2` package), and it brings requests, sgqlc and others with it.

The CI logs of this repo are public. What the scripts print:
- `agent_lease.py`: the agent id (not secret; the busy message names it), lease
  holder (job URL), branch and expiry.
- `mc_check.py`: health prints version, build and the image's tag and digest only; validate prints
  connection types, validation names and outcomes only. No ids, raw responses, stack
  traces, `additional_data` or validation messages.
- `report.json` holds connection types, ids, outcomes and failed validation names, plus
  which warnings were expected and which expected ones are stale.
  `--include-messages` adds the validations' friendly messages, which can contain hosts,
  users or account names: a report written with it must not be published.

`mc_check.py validate` reads `expected_warnings.toml` (next to it; `--expected-warnings FILE`
for another one): the warnings that are there on every run by design. A listed validation
that warns prints as `EXPECTED` instead of `WARN`, and a connection with no other warning
ends `EXPECTED`. A listed validation that fails is still a `FAIL`; one that passes gets a
`stale expected warning` line. How to add or remove an entry: `docs/layer3.md`, "Expected
warnings".

Tests: `tests/test_agent_lease.py`, `tests/test_mc_check.py`, `tests/test_layer3_*.py` (no network), run by
`run-linter`. Locally, without the repo's conftest:

```
python -m pytest -p no:cacheprovider --noconftest tests/test_agent_lease.py tests/test_mc_check.py
```
