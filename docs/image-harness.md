# Checking an agent image before you deploy it

If you build your own agent image ([custom-images.md](custom-images.md)), the image harness
answers "will this image work for my integrations?" on your own machine or CI, before you
deploy it. It needs Docker and Python 3.11 or later (on an older Python it says so and stops),
nothing else: no Monte Carlo account, no API key, no packages to install, no network access
except to the data sources you ask it to test. It works the same on a full image.

It runs two kinds of checks:

- **Static checks**, always, with no credentials: the image starts and answers health; it serves
  exactly the integrations it was built with; their drivers import and their native libraries
  load; the drivers of the integrations you left out are absent; it refuses a connection type it
  was built without, with a clear error.
- **Connection checks**, optional, with your credentials: for each connection you describe, the
  agent in the image connects to your data source, the first step of Monte Carlo's own
  connection validation, and the harness reports pass or fail with the agent's error.

It prints a summary, can write the result as JSON, and exits non-zero when a check fails, so you
can gate your own pipeline on it.

This is stage 1. [Stage 2](#stage-2-monte-carlos-own-validations) runs Monte Carlo's full
connection validations against the image, through your Monte Carlo account.

## Worked example

Build a slim image for Postgres and MySQL from a checkout of the agent version you want, then
check it. A selection needs the cloud the agent runs on (`MCD_CLOUD`, for the `proxied` target)
and the release's version and build number ([custom-images.md](custom-images.md) says where to
find them):

```shell
docker build --platform linux/amd64 --target proxied \
  --build-arg MCD_INTEGRATIONS=postgres,mysql --build-arg MCD_CLOUD=aws \
  --build-arg code_version=<version> --build-arg build_number=<build_number> \
  -t my-agent:proxied .

python3 scripts/harness/check_agent_image.py --image my-agent:proxied --target proxied \
  --integrations postgres,mysql
```

or, with `make`:

```shell
make harness IMAGE=my-agent:proxied TARGET=proxied INTEGRATIONS=postgres,mysql
```

```
==> checking my-agent:proxied (proxied target)
PASS  image.selection: MCD_INTEGRATIONS=postgres,mysql: custom build marker lists mysql,postgres
PASS  image.imports: MCD_INTEGRATIONS=postgres,mysql: 7/7 imports and probes (10 not shipped), 24/24 driver modules of the other integrations absent
PASS  image.ldd: ldd: 97 shared objects resolve (/usr/bin/ldd)
PASS  image.health: proxied entrypoint health: HTTP 200, version 1.15.6,4242; aws_proxied entrypoint health: HTTP 200, version 1.15.6,4242
PASS  agent.health: agent 1.15.6 (build 4242) answered health in 1s
PASS  agent.selection: the image serves mysql, postgres
PASS  agent.refusal: every left-out integration is refused with IntegrationNotAvailableError: aws-services, bigquery, ... , trino
==> PASS: 7 passed, 0 warnings, 0 failed, 0 skipped
```

To also test your connections, describe them in a file (an example is in
[`scripts/harness/connections.example.json`](../scripts/harness/connections.example.json)) and
keep the secrets in environment variables:

```json
{
  "connections": [
    {
      "name": "warehouse",
      "connection_type": "postgres",
      "credentials": {
        "connect_args": {
          "host": "db.example.com",
          "port": 5432,
          "dbname": "analytics",
          "user": "monte_carlo_readonly",
          "password": {"$env": "WAREHOUSE_PASSWORD"}
        }
      }
    }
  ]
}
```

```shell
export WAREHOUSE_PASSWORD=...   # however you load secrets in your shell or CI
python3 scripts/harness/check_agent_image.py --image my-agent:proxied --target proxied \
  --integrations postgres,mysql --connections connections.json --json result.json
```

```
PASS  connection.warehouse: postgres: connected and authenticated in 0.4s
```

A wrong password, an unreachable host or an integration the image was built without fail. The
harness says what kind of failure it was, in its own words, plus the error type when the agent
reports one of the types it is known to use:

```
FAIL  connection.warehouse: postgres: authentication rejected
FAIL  connection.sales: snowflake: the image was built without snowflake (IntegrationNotAvailableError)
```

The categories are: authentication rejected, host unreachable or no answer in time, TLS or
certificate problem, driver or native library missing, integration not built into this image,
permission denied, and other error. The harness picks one from the error type the agent
reports when that decides it, and otherwise from the agent's error text, read in memory and
never printed. Words that text happens to echo can steer the category (a database named
`timeout_db` may read as "no answer in time"); use `--show-agent-errors` to see the text. The
harness doesn't print that text by default: it can contain your credentials in forms no redaction can
recognise (see "How your credentials are handled"). To see it, run again with
`--show-agent-errors`: it goes to stderr only, never to the JSON result.

## Options

| Option | Meaning |
|---|---|
| `--image` | The image to check, as a local tag or id (build or pull it first). Required. |
| `--target` | The Dockerfile target it was built from: `proxied` (`generic`, its old name, is still accepted and reported as `proxied` in the output and the JSON result), `aws_proxied`, `cloudrun`, `lambda` or `azure`; `egress` for an egress (Generic) agent image built from the hermes-agent repository (see [The egress agent image](#the-egress-generic-agent-image)). Required. |
| `--integrations` | The integrations you built it with, as you passed them to `MCD_INTEGRATIONS` (`all` for a full image). The check fails when the image serves anything else. Without it, the harness reports what the image serves. |
| `--connections` | A connections file (below). Without it, only static checks run and the container has no network at all. |
| `--network` | The Docker network for the agent container during connection checks. Default: Docker's default bridge. Use it to reach a database running in another container (`--network my-net`) or on a network only some Docker networks reach. `host` is refused: it would expose the agent's unauthenticated endpoint on your machine. |
| `--json` | Write the result as JSON to this file. |
| `--timeout` | Seconds to wait for each connection check (default 120). |
| `--skip-image-checks` | Skip the image contract checks (driver imports, native libraries, entry point) and run only the agent checks. |
| `--azure-functions-host` | `azure` images only: also start the Azure Functions host (see "What each target covers"). |
| `--show-agent-errors` | Also print the agent's and drivers' own error text and the agent's log, to stderr only (never to `--json`), after a warning. Known secrets are redacted, best-effort: read it before sharing it. |
| `--verbose` | Also show the Docker commands and the image checks' output. |

`make harness` takes the same as variables: `IMAGE`, `TARGET`, `INTEGRATIONS`, `CONNECTIONS`, and
any other option in `HARNESS_ARGS` (for example `HARNESS_ARGS="--network my-net --json result.json"`).

Exit status: `0` when nothing failed (warnings allowed), `1` when a check failed, `2` for a usage
or configuration error (for example an environment variable the connections file names is not
set, or an image not built for `linux/amd64`), reported before anything runs.

## The connections file

JSON, with one entry per connection:

| Key | Meaning |
|---|---|
| `name` | A label for the output and the JSON result. Optional; defaults to `<connection_type>-<n>`. |
| `connection_type` | The agent's connection type, for example `postgres`, `redshift`, `mysql`, `snowflake`, `sql-server`, `bigquery`, `databricks`. The types each integration serves are in `apollo/integrations/integrations.toml`. |
| `credentials` | The connection's credentials, in the shape the agent receives them for that connection type; for databases they usually sit under `connect_args`. [`connections.example.json`](../scripts/harness/connections.example.json) has entries for `postgres`, `mysql`, `sql-server` and `bigquery`. For other types, the fields are in the field map of `apollo/integrations/ctp/defaults/<type>.py` (the keys the agent reads from `connect_args`, not the driver's own connection-string keys: for `sql-server` that is `host`, `port`, `user`, `password`, not `SERVER` or `UID`). |

Any value in `credentials` can be read from elsewhere instead of written in the file:

- `{"$env": "NAME"}`: the value of environment variable `NAME`.
- `{"$file": "path"}`: the content of a file, for example a private key (a relative path is
  relative to the connections file).

SQL Server and BigQuery entries (fake values; the secrets come from the environment or a file):

```json
{
  "name": "mssql",
  "connection_type": "sql-server",
  "credentials": {
    "connect_args": {
      "host": "mssql.example.com",
      "port": 1433,
      "user": "monte_carlo_readonly",
      "password": {"$env": "MSSQL_PASSWORD"},
      "trust_server_certificate": "no",
      "encrypt": "yes",
      "login_timeout": 15
    }
  }
},
{
  "name": "bq",
  "connection_type": "bigquery",
  "credentials": {
    "connect_args": {
      "type": "service_account",
      "project_id": "example-project",
      "private_key_id": {"$env": "BQ_PRIVATE_KEY_ID"},
      "private_key": {"$file": "bq-private-key.pem"},
      "client_email": "monte-carlo@example-project.iam.gserviceaccount.com",
      "client_id": {"$env": "BQ_CLIENT_ID"},
      "token_uri": "https://oauth2.googleapis.com/token"
    }
  }
}
```

For BigQuery, `connect_args` holds the fields of the service account's JSON key file.

## How your credentials are handled

- **On your machine.** The harness reads them from the connections file, the environment
  variables and the files it names, and holds them in memory. It writes no file except the JSON
  result you ask for, which holds no agent text.
- **To the container only.** They are sent only to the agent container the harness starts on
  your machine, on the standard input of `docker exec`, never on a command line or in the
  container's environment. The agent calls your data source from that container. Nothing is
  sent to Monte Carlo or anyone else.
- **Inside the container.** The agent's HTTP endpoint used for the checks has no
  authentication, so it listens only on the container's own loopback interface: no port is
  published. `--network host` is refused for that reason. Docker keeps no log of the container
  (`--log-driver none`). Its `/tmp` is in memory (tmpfs): that is where the agent writes the
  temporary files some clients need (a CA certificate, a private key) and where its log goes.
  Anything the agent wrote elsewhere stays in the container's own file system until the
  container is removed, which the harness does when it ends (also on Ctrl-C or when a CI job is
  cancelled). If the harness is killed outright, the agent stops by itself after the longest the
  run could take, and Docker removes the container.
- **What is printed by default.** The harness prints, and writes to `--json`, only its own
  words and facts it parsed: check statuses, connection names (your labels, as written) and
  types, integration names, elapsed times and, for a failed connection, a failure category and
  an error type from the fixed set the agent uses (any other value is shown as `other`). From the
  agent's health answer, which it reads before any credential is sent, it also shows the version,
  build, selection and warnings as the agent reports them, each on one line, with characters
  that aren't printable replaced by `?` and long values shortened. It never prints the agent's or a
  driver's text after credentials are sent (error messages, stack traces, logs, results): a
  driver can echo a credential decoded, re-encoded or in pieces, and no pattern-matching can
  recognise every form. This is the guarantee: by default no credential reaches the output,
  because no text that could contain one is printed. Nothing printed by default goes through
  redaction, so a password equal to a word the harness prints (`postgres`, `PASS`) changes
  nothing in the output.
- **Which values are secrets.** Decided by key. Values under these keys are connection
  settings, not secrets, and may appear in output (for example in a failure the agent reports,
  with `--show-agent-errors`): `host`, `hostname`, `server`, `port`, `account`, `region`,
  `location`, `project_id`, `project`, `http_path`, `catalog`, `db`, `dbname`, `database`,
  `schema`, `warehouse`, `user`, `username`, `uid`, `role`, `driver`, `protocol`,
  `authenticator`, `sslmode`, `ssl`, `use_ssl`, `tls`, `encrypt`, `trust_server_certificate`,
  `verify`, `verify_ssl`, `autocommit`, `keepalives`, `keepalives_count`, `application_name`,
  `type`, and keys ending in `timeout`, `seconds`, `retries`, `interval` or `idle`. Keys are
  compared without case, `_`, `-` or `.`, so `TrustServerCertificate` is
  `trust_server_certificate`. A value under one of these keys that embeds a credential (a URL
  with a password, or a `PWD=...` / `password=...` part) is refused: put the secret under its own
  key, or read the whole value with `$env`. Every other value is a secret (strings and numbers; `true`, `false`
  and `null` are not), and so is every value read with `$env` or `$file`, whatever its key. A
  secret shorter than 4 characters can't be redacted reliably, so the harness refuses to run
  with one: a short value under a key not listed above (`"pin": 12`) is refused, while
  `"encrypt": "no"` is fine; for a flag under an unlisted key, use a JSON `true` or `false`.
- **With `--show-agent-errors` (best-effort).** The agent's text is printed to stderr only,
  after a warning, never to stdout or the JSON result. Known secrets are replaced with
  `[REDACTED]`, matched without case, raw and in common encodings, as is what a value you
  configured encoded (base64, URL-encoded, with `\n` escapes) decodes to. That is best-effort:
  a driver that echoes a credential transformed some other way (hashed, wrapped, partly, mixed
  with other text and encoded) would not be recognised. Read that output before sharing it, and
  don't paste it in public places.
- **Configuration errors** name the file, the connection and the key, never a value. A `$env`
  value that is not a variable name (a secret pasted where its name belongs) is reported
  without showing it.
- Prefer `$env` or `$file` over writing secrets in the connections file.

## What a connection check proves, and the permissions it needs

The connection check sends the agent the same no-op operation that starts Monte Carlo's
connection validation: the agent builds its client for the connection type with your
credentials. What that proves depends on the type:

- **Connected and authenticated (`pass`).** These clients log in when they are built, so wrong
  credentials fail the check: `snowflake`, `databricks`, `postgres`, `redshift`, `sql-server`,
  `azure-sql-database`, `azure-dedicated-sql-pool`, `microsoft-fabric`, `oracle`, `db2`,
  `teradata`, `sap-hana`, `motherduck`, `mysql`, `clickhouse`, `salesforce-crm`, `informatica`,
  `informatica-v2`, `mulesoft`; except when the credentials carry a ready-made session or token
  that these clients use without logging in (`session_id` for `salesforce-crm`, `informatica`
  and `informatica-v2`, `token` for `mulesoft`), which gives `warn`. The check proves the image's driver works and that your network,
  host, port, TLS settings and credentials are right. No query runs; the only permission it
  needs is the right to connect and log in (for example `CONNECT` on a Postgres database, which
  every role has by default; for MySQL, if you set a default database with `db`, at least one
  privilege on it).
- **Verified with an authenticated call (`pass`).** `bigquery` builds its client without
  authenticating, so the harness also lists at most one project the credentials can see
  (`projects.list`, which needs no permission beyond being authenticated; an empty list is
  fine). It passes only on a project list (`"kind": "bigquery#projectList"`); an empty or
  error-shaped answer fails. Wrong credentials fail with Google's error (`invalid_grant`). It can also fail with
  `accessNotConfigured` when the BigQuery API is disabled on the service account's project.
- **Client built, credentials not verified (`warn`).** Every other type, including
  `gcp-dataform`, `databricks-rest`, `hive`, `starburst-galaxy`, `starburst-enterprise`,
  `presto`, `dremio`, `salesforce-data-cloud`, the AWS services (`s3`, `glue`, `athena`,
  `msk-connect`, `msk-kafka`), `looker`, `git`, `tableau`, `power-bi`, `azure-data-factory`,
  `fivetran`, `mcp` and `http`: their clients authenticate on their first real call (or, for
  some, only with some options), which the harness doesn't make. The check proves the image can
  build the client with your credentials; wrong credentials would only show once Monte Carlo
  uses the connection.

It does not check the read permissions Monte Carlo's collection needs (metadata, query history),
nor anything that runs through Monte Carlo. Monte Carlo's own connection validation does, once
the agent is deployed and registered.

## What each target covers

The image contract checks (`image.*`) run the image's own interpreter in containers with no
network. For the agent checks (`agent.*`, `connection.*`) the harness starts the agent's HTTP
entry point, the Flask app the `proxied` image serves, inside your image with its own Python
and packages: the same drivers, credential handling and connection code every target uses.

| Target | Covered | Not covered |
|---|---|---|
| `proxied`, `aws_proxied` | Everything above, including both entry points (`gunicorn` with the `apollo.interfaces.generic` app and the AWS app) answering health. | |
| `cloudrun` | Everything above; the Cloud Run entry point answers health with placeholder Google credentials and no network. | Google Cloud logging and IAM, which need Google Cloud. |
| `lambda` | Everything above; the Lambda handler answers a health event in-process. Connection checks run through the agent's HTTP entry point inside the Lambda image. | The Lambda runtime itself (event delivery, IAM role, VPC), which needs AWS. |
| `azure` | Everything above except the entry point: connection checks run through the agent's HTTP entry point inside the Azure image. With `--azure-functions-host`, the Functions host starts with a local storage emulator and answers health. | By default the Functions host, because it needs the Azurite storage emulator image (`mcr.microsoft.com`) and outbound network access to start. Azure identity, Key Vault and storage, which need Azure. |
| `egress` | Everything above, with the egress image's own service in place of the HTTP entry point (see [The egress agent image](#the-egress-generic-agent-image)); the image's own command answers health. | The service's link to Monte Carlo (fetching operations, sending results and logs), which needs a registered agent: stage 2's `test-agent` runs it. |

Credentials kept in a secret manager (AWS Secrets Manager, GCP Secret Manager, Azure Key Vault)
are resolved by the deployed agent with its cloud identity, which the local container doesn't
have: put the credentials themselves in the connections file to test the connection.

## The egress (Generic) agent image

The egress agent, also called the Generic agent, is built from the
[hermes-agent](https://github.com/monte-carlo-data/hermes-agent) repository, with its
`scripts/build_slim_generic.sh` for a slim image (its `docs/slim-generic-agent.md`). It installs
this agent as a Python package and runs its own service, which fetches its operations from
Monte Carlo instead of answering HTTP calls. Check it with `--target egress`. It needs an egress
agent release of 0.6.9 or later, the first with the entry point the harness uses
(`hermes.agent.harness`). With an older one the image checks still run (the import check leaves
that entry point out) and the agent checks fail and say so. Run the harness from a checkout of
this repository at the version the image installs, since the import check compares what the image ships with this checkout's locked
requirements:

```shell
# the apollo-agent version an egress image installs
docker run --rm --platform linux/amd64 --entrypoint /app/.venv/bin/pip my-agent:egress show mcd-agent
```

```shell
# in a hermes-agent checkout at the release you run
scripts/build_slim_generic.sh --integrations postgres,mysql --cloud none \
  --build-number <build_number> --tag my-agent:egress

# in an apollo-agent checkout at that version
python3 scripts/harness/check_agent_image.py --image my-agent:egress --target egress \
  --integrations postgres,mysql --connections connections.json
```

```
==> checking my-agent:egress (egress target)
PASS  image.selection: MCD_INTEGRATIONS=mysql,postgres: custom build marker lists mysql,postgres; MCD_INTEGRATIONS=mysql,postgres: cloud marker names none
PASS  image.imports: MCD_INTEGRATIONS=mysql,postgres: 4/4 imports and probes (12 not shipped), 30/30 driver and SDK modules of the other integrations and clouds absent (cloud none)
PASS  image.ldd: ldd: 86 shared objects resolve (/usr/bin/ldd)
PASS  image.health: egress entrypoint health: HTTP 200, version 0.6.9,901
PASS  agent.health: agent 0.6.9 (build 901) answered health in 1s
PASS  agent.selection: the image serves mysql, postgres
PASS  agent.refusal: every left-out integration is refused with IntegrationNotAvailableError: aws-services, ... , trino
PASS  connection.warehouse: postgres: connected and authenticated in 0.3s
==> PASS: 8 passed, 0 warnings, 0 failed, 0 skipped
```

Every check runs, with that image's layout:

- **Image checks.** The custom build marker, the cloud marker and the integration manifest are
  read from the installed package. The image sets no `MCD_INTEGRATIONS`: its service takes the
  selection from the marker when it starts, and so do the image checks, so `image.selection`
  checks that the markers are present and valid, and `image.imports` that the image ships
  exactly what the service will serve. For `image.health` the image runs its own command, so
  its service does start there, with no network and no Monte Carlo credentials: it cannot
  reach Monte Carlo.
- **Agent and connection checks.** The image has none of this repository's HTTP entry points.
  For these checks the harness serves the egress agent's own entry point for it,
  `hermes.agent.harness`, inside the container. It builds the image's service without starting
  it (so it never contacts Monte Carlo, even with the network the connection checks need) and
  with its log shipping off, and hands each check to the service the way it handles an
  operation from Monte Carlo: the credentials are resolved, then the agent runs it. Health
  reports the selection under `parameters`; `agent.selection` reads it there.

Checked with another target, an egress image fails `agent.health`, and the harness says to use
`--target egress`. Another image checked with `--target egress` fails the image checks with
"not an egress agent image". An egress image older than 0.6.9 passes the image checks and fails
`agent.health` with "this egress agent version is not supported by the harness".

## The JSON result

```json
{
  "schema_version": 1,
  "image": "my-agent:proxied",
  "target": "proxied",
  "result": "fail",
  "counts": {"pass": 8, "warn": 0, "fail": 1, "skip": 0},
  "agent": {
    "version": "1.15.6",
    "build": "4242",
    "mcd_integrations": "postgres,mysql",
    "custom_build": true,
    "custom_build_integrations": ["mysql", "postgres"],
    "warnings": []
  },
  "checks": [
    {"id": "image.imports", "kind": "static", "status": "pass", "summary": "..."},
    {"id": "agent.selection", "kind": "static", "status": "pass", "summary": "the image serves mysql, postgres", "integrations": ["mysql", "postgres"]},
    {"id": "connection.warehouse", "kind": "connection", "status": "fail", "summary": "postgres: authentication rejected", "connection": "warehouse", "connection_type": "postgres", "integration": "postgres", "category": "authentication", "error_type": null}
  ]
}
```

- `result`: `pass` or `fail`; `fail` exactly when the exit status is `1`.
- `checks[].status`: `pass`, `warn` (worth reading, doesn't fail the run: for example an agent
  version that does not report `custom_build` yet), `fail` or `skip` (not applicable, for
  example the refusal check on a full image).
- `checks[].category` and `checks[].error_type` (failed connection checks): the failure
  category (`authentication`, `network`, `tls`, `driver`, `not_built`, `permission`, `other`)
  and the error type the agent reported: one of the agent's known types, `other`, or `null`
  when it reported none. There is no agent text in the result after credentials are sent; the
  `agent` block holds the version, build, selection and warnings from the health answer, read
  before any credential is sent.
- `checks[].id`: `image.<check>` (contract checks), `agent.health`, `agent.selection`,
  `agent.refusal` (one request per integration the image left out), `connection.<name>`
  (`connection.<name>.<n>` when two names would be alike once redacted), and `harness` when the
  harness itself failed. A health answer or manifest of an unexpected shape (warnings that aren't
  a list of strings, a selection that isn't a string) fails `agent.selection` with category
  `other`, and the run goes on. Numbers that JSON can't hold (NaN, Infinity) are written as
  strings, and long summaries, detail lines and lists are shortened.

## Agent versions

The harness checks images built from agent versions that support `MCD_INTEGRATIONS` (they have
`apollo/integrations/integrations.toml`). Versions from before custom-build reporting answer
health without `platform_info.custom_build`: the selection check then gives a `warn` and reads
the selection from `MCD_INTEGRATIONS` only. Newer versions report `custom_build` and
`custom_build_integrations`, and the harness checks they match.
- `agent`: what the agent reported in its health response; fields it doesn't report are `null`.
- `schema_version` changes only when a field changes meaning or is removed.

## In your CI

```shell
docker build --platform linux/amd64 --target lambda --build-arg MCD_INTEGRATIONS=snowflake \
  --build-arg code_version=<version> --build-arg build_number=<build_number> -t my-agent:lambda .
python3 scripts/harness/check_agent_image.py --image my-agent:lambda --target lambda \
  --integrations snowflake --connections ci-connections.json --json harness-result.json
# exit status 1 fails the job; harness-result.json can be kept as an artifact
```

## Limits

The harness raises confidence that the image works; it can't guarantee it. Stage 1 doesn't run
Monte Carlo's collection or its full connection validations, which need the agent deployed and
registered with Monte Carlo: stage 2 (below) does the validations. Images must be built for `linux/amd64` (`docker build --platform
linux/amd64`); the harness refuses any other platform, since Docker would otherwise fetch the
`linux/amd64` image of the same name from a registry. On other machines Docker runs them
emulated, which is slower but works.

## Stage 2: Monte Carlo's own validations

Stage 1 checks the image on its own. Stage 2 runs the connection validations Monte Carlo runs
when you add a connection, against the image, for every integration you use, in one go:
`scripts/harness/validate_with_monte_carlo.py`. Monte Carlo sends those validations to a
registered agent, so stage 2 needs an agent registered in your account, a Monte Carlo API key,
and an agent that can reach both Monte Carlo and your data sources. It exercises the same path
as production: Monte Carlo, then the agent, then your data source.

Two ways to run it:

| | Test before the switch | Switch, then validate |
| --- | --- | --- |
| How | A temporary test agent runs the image; your credentials are validated on it; the test agent is removed | Your existing agent is moved to the new image; its existing connections are validated |
| Command | `test-agent` (Generic agent), or `validate-credentials` (a test agent you deployed) | `validate-connections` |
| Credentials | Supplied again, in a validations file (or as references to your secret store) | None: the connections keep theirs |
| Risk to production | None: production keeps its image until the test passes | A failure is found after the switch, and means rolling the image back |
| Needs | A free deployment slot (see limits) | Existing connections |

Test before the switch is the stronger check, and the default for the Generic agent, where the
test agent is one container on the machine running the harness. For a Lambda, Cloud Run or
Azure agent, Monte Carlo calls into the agent, so a test agent is a second real deployment in
your cloud: deploy and register it with your own tooling and use `validate-credentials`, or
switch your agent to the new image and use `validate-connections`.

### API key

Create an API key in Monte Carlo (Settings, API) for a user who can manage deployments and
collection agents. The harness reads it from the environment, `MCD_API_ID` and `MCD_API_TOKEN`
(or the Monte Carlo CLI's `MCD_DEFAULT_API_ID` and `MCD_DEFAULT_API_TOKEN`), or from standard
input with `--api-key-stdin` (the key id on the first line, its secret on the second). It is
never taken from an argument, and never printed or written. Calls go to
`https://api.getmontecarlo.com` (`--api-url` or `MCD_API_BASE` to change it; `https://` only).
A redirect is refused, not followed, so the key never goes anywhere else. The key is not passed
to the `docker` command, and `--docker-env` refuses the key's variable names.

### Test before the switch (Generic agent): `test-agent`

```shell
export MCD_API_ID=... MCD_API_TOKEN=...      # or --api-key-stdin
export WAREHOUSE_PASSWORD=...
python3 scripts/harness/validate_with_monte_carlo.py test-agent --image my-agent:generic \
  --validations validations.json --expect-integrations postgres,mysql --dry-run
# read the plan, then run it:
python3 scripts/harness/validate_with_monte_carlo.py test-agent --image my-agent:generic \
  --validations validations.json --expect-integrations postgres,mysql --yes --json result.json
```

`--image` is a Generic agent image you built, for `linux/amd64` (the harness refuses another
platform: Docker would fetch the `linux/amd64` image of the same name instead). The run:

1. creates a deployment for the test agent (it counts against your deployment limit while it
   exists);
2. creates an agent token for it, kept in memory only;
3. starts the image as a local container (`docker create`, then the token file is copied in
   from the harness's memory with `docker cp` reading standard input, then `docker start`);
4. registers the agent. Monte Carlo answers "not connected yet" until the agent has connected,
   so the harness asks again every 20 seconds, up to `--register-timeout` (600 seconds);
5. reads the agent's record and compares it with `--expect-*` (see below);
6. validates each set of credentials in the validations file on the test deployment.

Then, **always**, also after a failure, Ctrl-C, `SIGTERM` or a closed terminal (`SIGHUP`), it
deletes any connection on the test deployment, deletes the deployment's agent, removes the
container, deletes the token, and deletes the deployment, which frees its slot. Each step is
set up before the call it undoes, so whatever Monte Carlo created when its answer was lost,
broken or interrupted is still found: the deployment by its unique `mc-harness-test-...` name,
the token and the agent by the deployment. The harness looks a few times over about 15 seconds,
since such a create can show up late; if it still finds nothing, it reports `LEFT BEHIND`
("could not confirm"), never "done". The deployment and the token are sent again only when
Monte Carlo answered 429 or 503. A 503 can come from a proxy after the create ran, and names
are not unique, so after a 503 the teardown deletes every deployment with the run's name and
every token of its deployment. Any signal that arrives while a teardown step runs (a second Ctrl-C, or the first
one, such as a CI job's timeout during the teardown of a run that went well) abandons that step
only: it is reported as `LEFT BEHIND:` and the steps after it still run. A signal between steps,
or after the teardown until the report is written, is ignored. A step that fails or is
abandoned is reported as `LEFT BEHIND:` with how to remove it by hand, and the run fails (exit
1, or 130 if the run had been interrupted before its teardown).

`test-agent` changes your Monte Carlo account, so it needs `--yes`. `--dry-run` prints the
plan and runs only read-only checks: that the image exists, and how many deployments you have.
A dry run of `validate-connections` reads the agent's record and the connections, and skips the
live check, which would reach the running agent.

Options for the container: `--backend-service-url` (the Monte Carlo endpoint the agent connects
to, if not the default), `--network`, and `--docker-env NAME` (repeatable) to pass an
environment variable of yours, such as a proxy setting, to the agent by name. The container
runs with `--log-driver none`; to see an agent that won't connect, run the image by hand.
The harness sets `PORT=8080` in the container, as the agent's Helm chart does (the image
binds to `$PORT` and exits without it); `--docker-env PORT` passes yours instead when it
is set and not empty.

### Test before the switch, on an agent you deployed: `validate-credentials`

```shell
python3 scripts/harness/validate_with_monte_carlo.py validate-credentials \
  --deployment-id <test deployment id> --agent-id <test agent id> --validations validations.json
```

Validates the credentials on that deployment's agent. Nothing is created or deleted; removing
the test agent and its deployment afterwards is up to you (delete the agent, then the
deployment, or the deployment's slot stays taken).

### The validations file

One entry per set of credentials, sent to `POST /api/v2/credentials/<credentials_type>/validate`
with the test deployment's id added (`scripts/harness/validations.example.json`):

```json
{
  "validations": [
    {
      "name": "warehouse-from-secrets-manager",
      "credentials_type": "self-hosted/aws",
      "body": {"connection_type": "postgres", "aws_secret": "monte-carlo/warehouse",
               "aws_region": "us-east-1"}
    },
    {
      "name": "left-out-on-purpose",
      "credentials_type": "self-hosted/aws",
      "expect_refused": true,
      "body": {"connection_type": "snowflake", "aws_secret": "monte-carlo/snowflake",
               "aws_region": "us-east-1"}
    }
  ]
}
```

- `credentials_type`: the credentials path of Monte Carlo's API, such as `snowflake`,
  `bigquery`, `postgres`, or `self-hosted/aws` for a secret your agent reads from AWS Secrets
  Manager. `body`: the fields that API takes for those credentials, without `deployment_id`.
- `test-agent` runs a Generic agent, and Monte Carlo accepts only self-hosted credentials
  (`self-hosted/aws`, `self-hosted/gcp`, `self-hosted/azure`, `self-hosted/env-var`,
  `self-hosted/file`) for a Generic agent's deployment, so the example holds only those. A
  direct type such as `postgres` fails there with "Only self-hosted credentials are supported",
  and the result says so; direct types work with `validate-credentials` on an agent that
  takes them.
- Values follow the rules of the connections file above: `{"$env": NAME}` and
  `{"$file": PATH}` read a secret, and any value under a key that is not a listed connection
  setting is treated as a secret. Body values are sent only to Monte Carlo's API, never printed
  or written.
- With self-hosted credentials (AWS Secrets Manager, GCP Secret Manager, Azure Key Vault, an
  environment variable or a file on the agent), the body holds only a reference and the test
  agent reads the secret itself, so it needs the same access to your secret store as your
  production agent.
  For `self-hosted/env-var`, Monte Carlo requires the variable's name to start with `MCD_`
  (the example's `MCD_MYSQL_CREDENTIALS`); under `test-agent`, pass it to the container with
  `--docker-env MCD_MYSQL_CREDENTIALS`.
- `"expect_refused": true` marks an integration you left out on purpose: the image refusing it
  is then reported as `EXPECTED`, and the image accepting it as `FAIL`.
  With self-hosted credentials the agent reads the secret before it creates the client that the
  image refuses, so the secret must be readable for the refusal to show. This path is covered by
  unit tests only; it has not been run against a live agent.

### Switch, then validate: `validate-connections`

```shell
python3 scripts/harness/validate_with_monte_carlo.py validate-connections --agent-id <agent id> \
  --expect-version 1.2.3 --expect-build 456 --expect-integrations postgres,mysql
```

After you deploy the new image on your agent, this validates every connection on the agent's
deployment (or only `--connection-id`, repeatable) with the credentials they already have.
Nothing is created or deleted. A connection Monte Carlo has no checks for (such as S3) is
reported as `SKIP`. If a connection fails, the harness says so and prints how to
roll back: redeploy the image the agent ran before with your own tooling, then rebuild with the
integrations the failed connections use.

### The agent's record, and why it can be stale

Each run reads the agent's record from Monte Carlo (its version, build, and whether it is a
custom build and with which integrations) and asks the running agent for its version and build
(`--no-live-check` skips this). Pass `--expect-version`, `--expect-build` and
`--expect-integrations` (what you built with, or `all`) and the harness warns when either
differs. Monte Carlo refreshes the stored record some time after an image changes, so a
mismatch right after a switch can mean the record is stale, and a match is not proof of which
image is running: these are warnings, never a pass or a fail. Build custom images with a real
version and build number (see [custom-images.md](custom-images.md)); otherwise Monte Carlo
refuses the agent's validations as "needs to be upgraded", and the harness says so.

### Output

One line per validated connection or set of credentials, `PASS`, `WARN` (validated, with a
warning), `FAIL`, `EXPECTED` (an `expect_refused` integration was refused), `SKIP` or `BACKEND`
(Monte Carlo did not finish the run). Under it, every validation Monte Carlo ran, in its order:
its outcome (`PASS`, `WARN`, `FAIL`, or `SKIP`: not run, such as after a failed prerequisite),
name and description, and how many errors or warnings it reported. Then the notes and the
names of the validations that failed, and a summary:

```text
warehouse (postgres): PASS
    PASS  validate_self_hosted_credentials  Customer managed credentials
    PASS  validate_connection               Connect to database
    PASS  validate_storage_access           Storage bucket
    PASS  validate_list_projects            Projects
    PASS  validate_table_metadata           Tables
orders (snowflake): FAIL
    FAIL  validate_connection      Connect to database  errors=1
    SKIP  validate_table_metadata  Tables
  - refused: this image was built without snowflake. Expected if you left snowflake out of MCD_INTEGRATIONS on purpose; otherwise rebuild with it
  - validate_connection: FAIL
summary: FAIL=1 PASS=1 EXPECTED=0 WARN=0 SKIP=0 BACKEND=0
```

The validation names and descriptions come from Monte Carlo, not from your data source, and
are redacted like the rest of the output. A name is then shown as one word (any character
other than a letter, digit, `_`, `.` or `-` becomes `?`) and a description as one line; the
errors and warnings are only counted here.

An integration left out of the image is refused by the agent with "This agent image was built
without ..."; the harness reports that as a FAIL that names the integration, or as `EXPECTED`
with `expect_refused`. The validations' own messages can name hosts, users or databases, so
they are printed only with `--show-messages`, to stderr, with known secrets redacted
(best-effort). `--json PATH` writes the outcomes (each with its `validations`: name,
description, outcome and the number of errors and warnings), the agent's record and warnings,
and the teardown steps; never a key, a token, a credential or a message. The report is written
also when the run is interrupted (`"result": "interrupted"`) or fails unexpectedly, with the
teardown steps and anything left behind. Exit status: 0 something was validated, nothing
failed and every check ran (warnings allowed); 1 a validation failed, a check did not run
(`BACKEND`: its integration is unvalidated, so run it again), an entry of the
validations file was skipped by Monte Carlo (`SKIP`), nothing was validated (every run
`SKIP` or `BACKEND`), Monte Carlo or Docker refused a step of the test agent's setup (such as
the deployment limit or the plan), Python could not verify Monte Carlo's TLS certificate (see
the CA certificates note below), or something was left behind; 2 a usage error or a
read-only pre-check stopped the run before anything was created; 130 interrupted.

### Limits and prerequisites

- **Deployment limit.** An account holds 4 deployments by default. `test-agent` needs one free
  slot for the length of the run; it counts your deployments first and warns at the limit. If
  creating the test deployment is refused as over the limit, delete a deployment you don't use
  or ask Monte Carlo Support to raise the limit.
- **Plan.** A deployment of your own needs Advanced Networking or Advanced Security, and a
  Generic agent needs Enterprise. Without them the API refuses with a "not included in plan"
  error, and the harness says so.
- **Network.** The test agent must reach Monte Carlo and your data sources, from where it runs.
  A validation that fails for network reasons says nothing about the image.
- **One agent per deployment**, which is why `test-agent` always creates its own deployment
  and never touches yours.
- **CA certificates for Python.** The harness calls Monte Carlo over HTTPS with the Python
  that runs it, which must be able to verify the API's certificate. Python from python.org on
  macOS ships without CA certificates until you run `Install Certificates.command` in its
  folder under `/Applications` (for example `/Applications/Python 3.12/`). Without them, the
  first call fails certificate verification ("unable to get local issuer certificate"): the
  harness does not retry the call, stops with exit status 1 and says what to do. Run that
  command, or set `SSL_CERT_FILE` to a CA bundle file (behind a TLS-inspecting proxy, one that
  includes the proxy's CA), or use another Python such as Homebrew's. The harness prints the
  reason the verification failed: a hostname mismatch points at the `--api-url` host instead,
  and an expired or not yet valid certificate at the machine's clock.

What a PASS proves: Monte Carlo's connection validations for those credentials succeeded
through an agent running the image, the same path production uses. What it does not prove:
that collection jobs, monitors or features beyond connection validation work, that the
running agent is the image you think (see the agent's record above), or anything about
integrations you did not validate.

From a checkout, `make harness-stage2 HARNESS2_ARGS="test-agent --image ... --dry-run"` runs the
same command.
