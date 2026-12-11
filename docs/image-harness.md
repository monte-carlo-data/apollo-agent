# Checking an agent image before you deploy it

If you build your own agent image ([custom-images.md](custom-images.md)), the image harness
answers "will this image work for my integrations?" on your own machine or CI, before you
deploy it. It needs Docker and Python 3.9 or later, nothing else: no Monte Carlo account, no
API key, no packages to install, no network access except to the data sources you ask it to
test. It works the same on a full image.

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

## Worked example

Build a slim image for Postgres and MySQL from a checkout of the agent version you want, then
check it:

```shell
docker build --platform linux/amd64 --target generic \
  --build-arg MCD_INTEGRATIONS=postgres,mysql -t my-agent:generic .

python3 scripts/harness/check_agent_image.py --image my-agent:generic --target generic \
  --integrations postgres,mysql
```

or, with `make`:

```shell
make harness IMAGE=my-agent:generic TARGET=generic INTEGRATIONS=postgres,mysql
```

```
==> checking my-agent:generic (generic target)
PASS  image.selection: MCD_INTEGRATIONS=postgres,mysql: custom build marker lists mysql,postgres
PASS  image.imports: MCD_INTEGRATIONS=postgres,mysql: 7/7 imports and probes (10 not shipped), 24/24 driver modules of the other integrations absent
PASS  image.ldd: ldd: 97 shared objects resolve (/usr/bin/ldd)
PASS  image.health: generic entrypoint health: HTTP 200, version 1.15.6,4242; aws_proxied entrypoint health: HTTP 200, version 1.15.6,4242
PASS  agent.health: agent 1.15.6 (build 4242) answered health in 1s
PASS  agent.selection: the image serves mysql, postgres
PASS  agent.refusal: s3 (aws-services, left out) is refused with IntegrationNotAvailableError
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
python3 scripts/harness/check_agent_image.py --image my-agent:generic --target generic \
  --integrations postgres,mysql --connections connections.json --json result.json
```

```
PASS  connection.warehouse: postgres: the agent's connection test passed in 0.4s
```

A wrong password, an unreachable host or an integration the image was built without fail with
the agent's own error:

```
FAIL  connection.warehouse: postgres: Error: connection to server at "db.example.com" (10.0.0.12), port 5432 failed: FATAL:  password authentication failed for user "monte_carlo_readonly"
FAIL  connection.sales: snowflake: IntegrationNotAvailableError (the image was built without snowflake): This agent image was built without snowflake, so it cannot serve connection type snowflake. Build the agent image with snowflake included to use it.
```

## Options

| Option | Meaning |
|---|---|
| `--image` | The image to check, as a local tag or id (build or pull it first). Required. |
| `--target` | The Dockerfile target it was built from: `generic`, `aws_proxied`, `cloudrun`, `lambda` or `azure`. Required. |
| `--integrations` | The integrations you built it with, as you passed them to `MCD_INTEGRATIONS` (`all` for a full image). The check fails when the image serves anything else. Without it, the harness reports what the image serves. |
| `--connections` | A connections file (below). Without it, only static checks run and the container has no network at all. |
| `--network` | The Docker network for the agent container during connection checks. Default: Docker's default bridge. Use it to reach a database running in another container (`--network my-net`) or on a network only some Docker networks reach. `host` is refused: it would expose the agent's unauthenticated endpoint on your machine. |
| `--json` | Write the result as JSON to this file. |
| `--timeout` | Seconds to wait for each connection check (default 120). |
| `--skip-image-checks` | Skip the image contract checks (driver imports, native libraries, entry point) and run only the agent checks. |
| `--azure-functions-host` | `azure` images only: also start the Azure Functions host (see "What each target covers"). |
| `--verbose` | Also show the Docker commands, the image checks' output and the agent's log, redacted. |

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
| `credentials` | The connection's credentials, in the shape the agent receives them for that connection type. The fields each type accepts are in the credential schema of `apollo/integrations/ctp/defaults/<type>.py`; for databases they usually sit under `connect_args`. |

Any value in `credentials` can be read from elsewhere instead of written in the file:

- `{"$env": "NAME"}`: the value of environment variable `NAME`.
- `{"$file": "path"}`: the content of a file, for example a private key (a relative path is
  relative to the connections file).

## How your credentials are handled

- **On your machine.** The harness reads them from the connections file, the environment
  variables and the files it names, and holds them in memory. It writes no file except the JSON
  result you ask for, which is redacted.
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
- **Redaction.** These values are secrets: every value read with `$env` or `$file`, and every
  string in `credentials` except those under `host`, `port`, `user`, `username`, `db`, `dbname`,
  `database`, `schema`, `warehouse`, `account`, `role`, `region`, `server`, `driver` and a few
  similar non-secret keys, plus numbers under keys that name a secret (`password`, `pin`,
  `token`, ...). Each one is replaced with `[REDACTED]` in everything the harness prints or
  writes, including the agent's errors, the JSON result and `--verbose` output. It is matched as
  is and JSON-escaped, as a Python string, URL-encoded and base64-encoded; so are each line of a
  multi-line value (a private key), the values inside a connection string (`PWD=...`), the
  password of a URL and the fields of a JSON value. Redaction happens before any text is cut
  to fit a line. A secret shorter than 4 characters under a key that names a secret can't be
  redacted reliably, so the harness refuses to run with one.
- **What redaction can't guarantee.** It can only find what it knows: a driver that echoes your
  credential transformed in some other way (hashed, re-encoded, combined with other text and
  encoded, or partly) would not be recognised. Read the output before sharing it, and don't
  paste it in public places.
- Prefer `$env` or `$file` over writing secrets in the connections file.

## What a connection check proves, and the permissions it needs

The connection check sends the agent the same no-op operation that starts Monte Carlo's
connection validation. The agent builds its client for the connection type with your
credentials. For database drivers that opens a connection and authenticates; no query runs.
So the check proves the image's driver works and that your network, host, port, TLS settings and
credentials are right. The only permission it needs is the right to connect and log in (for
example `CONNECT` on a Postgres database, which every role has by default; for MySQL, if you set
a default database with `db`, at least one privilege on it). For integrations whose client
connects lazily (some REST APIs), creating the client may not reach the service, and the check
only proves the image can build it.

It does not check the read permissions Monte Carlo's collection needs (metadata, query history),
nor anything that runs through Monte Carlo. Monte Carlo's own connection validation does, once
the agent is deployed and registered.

## What each target covers

The image contract checks (`image.*`) run the image's own interpreter in containers with no
network. For the agent checks (`agent.*`, `connection.*`) the harness starts the agent's HTTP
entry point, the Flask app the `generic` image serves, inside your image with its own Python
and packages: the same drivers, credential handling and connection code every target uses.

| Target | Covered | Not covered |
|---|---|---|
| `generic`, `aws_proxied` | Everything above, including both entry points (`gunicorn` with the generic and the AWS app) answering health. | |
| `cloudrun` | Everything above; the Cloud Run entry point answers health with placeholder Google credentials and no network. | Google Cloud logging and IAM, which need Google Cloud. |
| `lambda` | Everything above; the Lambda handler answers a health event in-process. Connection checks run through the agent's HTTP entry point inside the Lambda image. | The Lambda runtime itself (event delivery, IAM role, VPC), which needs AWS. |
| `azure` | Everything above except the entry point: connection checks run through the agent's HTTP entry point inside the Azure image. With `--azure-functions-host`, the Functions host starts with a local storage emulator and answers health. | By default the Functions host, because it needs the Azurite storage emulator image (`mcr.microsoft.com`) and outbound network access to start. Azure identity, Key Vault and storage, which need Azure. |

Credentials kept in a secret manager (AWS Secrets Manager, GCP Secret Manager, Azure Key Vault)
are resolved by the deployed agent with its cloud identity, which the local container doesn't
have: put the credentials themselves in the connections file to test the connection.

## The JSON result

```json
{
  "schema_version": 1,
  "image": "my-agent:generic",
  "target": "generic",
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
    {"id": "connection.warehouse", "kind": "connection", "status": "fail", "summary": "postgres: Error: ...", "details": "...", "connection": "warehouse", "connection_type": "postgres", "integration": "postgres", "error_type": "Error"}
  ]
}
```

- `result`: `pass` or `fail`; `fail` exactly when the exit status is `1`.
- `checks[].status`: `pass`, `warn` (worth reading, doesn't fail the run: for example an agent
  version that does not report `custom_build` yet), `fail` or `skip` (not applicable, for
  example the refusal check on a full image).
- `checks[].id`: `image.<check>` (contract checks), `agent.health`, `agent.selection`,
  `agent.refusal`, `connection.<name>`.
- `agent`: what the agent reported in its health response; fields it doesn't report are `null`.
- `schema_version` changes only when a field changes meaning or is removed.

## In your CI

```shell
docker build --platform linux/amd64 --target lambda --build-arg MCD_INTEGRATIONS=snowflake -t my-agent:lambda .
python3 scripts/harness/check_agent_image.py --image my-agent:lambda --target lambda \
  --integrations snowflake --connections ci-connections.json --json harness-result.json
# exit status 1 fails the job; harness-result.json can be kept as an artifact
```

## Limits

The harness raises confidence that the image works; it can't guarantee it. It doesn't run Monte
Carlo's collection or its full connection validations, which need the agent deployed and
registered with Monte Carlo. Images must be built for `linux/amd64` (`docker build --platform
linux/amd64`); the harness refuses any other platform, since Docker would otherwise fetch the
`linux/amd64` image of the same name from a registry. On other machines Docker runs them
emulated, which is slower but works.
