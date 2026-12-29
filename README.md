# Monte Carlo Data Collector - Apollo Agent

Monte Carlo's [containerized agent](https://hub.docker.com/r/montecarlodata/agent).
See [here](https://docs.getmontecarlo.com/docs/platform-architecture) for architecture details and alternative
deployment options.

## Local development environment
### Pre-requisites
- Python 3.13 or later
- If you are on a Mac, you'll need to [install a driver manager for ODBC](https://github.com/mkleehammer/pyodbc/wiki/Install#installing-on-macosx): `brew install unixodbc`.

### Prepare your local environment
- Create a virtual env, for example: `python -m venv .venv` and activate it: `. .venv/bin/activate`
  - If you don't use the virtual env in `.venv` you must create a symbolic link: `ln -s VENV_DIR .venv` because pyright requires the virtual env to be in `.venv` directory.
- Install the required libraries: `pip install -r requirements.txt -r requirements-dev.txt -r requirements-cloudrun.txt -r requirements-azure.txt -r requirements-lambda.txt`
- If you're on a Mac and the `pyodbc` version is < 5.1.0, [try installing by compiling from source](https://github.com/mkleehammer/pyodbc/wiki/Install#installing-on-macosx): `pip install --no-binary=pyodbc pyodbc`.
- Install the pre-commit hooks: `pre-commit install`

### Tests execution
- To run tests, use `pytest` (the configuration for pytest in `pyproject.toml` configures `.` as the `pythonpath` and `tests` as the test folder).

### Local application execution
- Apollo Agent uses a Flask application
- To run it: `python -m apollo.interfaces.generic.main`
- The server will listen in port `8081` and you can call the `health` endpoint by accessing: http://localhost:8081/api/v1/test/health:
  ```shell
  curl http://localhost:8081/api/v1/test/health | jq
  ```
- You can execute commands with a POST to http://localhost:8081/api/v1/agent/execute/<connection_type>/<operation_name>
- The body is expected to contain:
```json
{
    "credentials": {
    },
    "operation": {
        "trace_id": "TRACE_ID_HERE",
        "commands": [
          //commands here
       ]
    }
}
```
- For example to list all projects in a BigQuery connection, send a POST to http://localhost:8081/api/v1/agent/execute/bigquery/list-projects with the following body (this is equivalent to run: `self._client.projects().list(maxResults=100).execute()`):
```json
{
    "operation": {
        "trace_id": "1234",
        "commands": [
            {
                "method": "projects",
                "next": {
                    "method": "list",
                    "kwargs": {
                        "maxResults": 100
                    },
                    "next": {
                        "method": "execute"
                    }
                }
            }
        ]
    }
}
```

#### Local execution using Docker
You can also execute the agent building and running a Docker image:
```shell
docker build -t local_agent --target proxied --platform=linux/amd64 .
docker run --rm --name local_agent -p8081:8081 -ePORT=8081 -it local_agent
```
To build an image with only the integrations you use (for example `--build-arg MCD_INTEGRATIONS=snowflake`),
see [docs/custom-images.md](docs/custom-images.md).

And you can run the unit tests in Docker:
```shell
docker build -t test_agent --target tests --platform=linux/amd64 --build-arg CACHEBUST="`date`" --progress=plain .
```
**Note**: `CACHEBUST` is used as a way to skip the cached layer for the tests execution and force them to run again.

#### Running storage operations locally
If you need to run storage (S3, GCS or Azure Blob) operations locally you can run the agent setting these 
environment variables: `MCD_STORAGE` and `MCD_STORAGE_BUCKET_NAME`, for example:
```shell
MCD_DEBUG=true MCD_STORAGE_BUCKET_NAME=agent-bucket MCD_STORAGE=GCS python -m apollo.interfaces.generic.main
```
**Note**: If you use `direnv` you can copy `.envrc.example` to `.envrc` and update the environment variables there.

Please note this needs your environment to be configured with credentials for the environment hosting the bucket, 
for GCS you need to login using `gcloud` and for AWS you need to specify the required environment variables for 
`boto3` to connect to the bucket.

Storage operations are executed using the special connection type: `storage`, for example to list all objects
in the bucket you can send a POST to http://localhost:8081/api/v1/agent/execute/storage/list-objects
with the following body:
```json
{
    "operation": {
        "trace_id": "1234",
        "commands": [
            {
                "method": "list_objects"
            }
        ]
    }
}
```

#### S3-compatible storage and checksums
By default boto3 1.36 and later adds a CRC32 to every upload, over HTTPS as an `aws-chunked` trailer, and asks for a
checksum on every read. Some S3-compatible storage rejects those requests, so with `MCD_STORAGE=S3_COMPATIBLE` (MinIO,
Ceph and others) the agent sends checksums only where the API requires one (`when_required`).

Uploads then carry neither a checksum nor a `Content-MD5`; the request signature still covers their content. If your
storage requires one of those headers, for example for Object Lock, turn boto3's checksums back on:
```shell
AWS_REQUEST_CHECKSUM_CALCULATION=when_supported
AWS_RESPONSE_CHECKSUM_VALIDATION=when_supported
```
Uploads then carry a CRC32, over HTTPS as a trailer, not the `Content-MD5` header the agent sent with boto3 1.35.

`MCD_STORAGE=S3` keeps boto3's defaults, as Amazon S3 supports them. If you use it with other storage, through
`AWS_ENDPOINT_URL` or `AWS_ENDPOINT_URL_S3`, and that storage rejects the checksums, set both variables to
`when_required`.

#### STS endpoint
To assume a role, or to get its own credentials from a web identity token (EKS), the agent calls the global endpoint
`sts.amazonaws.com` by default in most AWS regions. Set `AWS_STS_REGIONAL_ENDPOINTS=regional` to call the endpoint of
the agent's region instead (`sts.<region>.amazonaws.com`, from `AWS_DEFAULT_REGION`), for example when the agent
reaches STS through a VPC endpoint (PrivateLink).

## Adding new integrations
You can use `BqProxyClient` as a reference, basically you just need to:
- Create a new class extending `BaseProxyClient` that:
  - Creates the wrapped client in the constructor using the credentials parameter.
  - Returns the wrapped client in `wrapped_client` property. 
  - Methods received in `operation.commands` with `target=_client` (or no target as that's the default value) will be 
    searched first as methods in the proxy client class and if not present there will be searched in the 
    wrapped client object. So, the wrapped client is automatically exposed and if that's all you need to expose, then 
    you're done.
  - If you need to create "extension" methods, like a single `execute_and_fetch_all` method that executes and fetches
    the result in a single call, you can create them in the proxy client class. Remember that "chained" calls are supported,
    and that's usually enough, for example `_client.projects().list().execute()` will be sent as a single chained call
    and there's no need to create an "extension" method for it.
  - You can return `None` in `wrapped_client` if there's no wrapped object and all operations are implemented as 
    methods in the proxy client class.
  - If the Data Collector needs non-secret values resolved during client construction (e.g. a project id read from
    the credentials), override `get_connection_metadata()` to return them — see `BqProxyClient` and
    `GcpDataformProxyClient`. Return only the specific fields the caller needs.
- Register the new client in `ProxyClientFactory`.

## Dev environment
In order to test in our dev environment you need to merge your branch into `dev`, that will automatically trigger a 
dev build and upload the image to our `pre-release-agent` repository in DockerHub.

### Where CI pushes images
| Pipeline | Docker Hub | ECR | Tags | Golden agents upgraded |
|---|---|---|---|---|
| `dev` | `montecarlodata/pre-release-agent` | `mcd-pre-release-agent` | `<version>-<platform>` and `latest-<platform>` (ECR: `<version>`, `latest`) | dev |
| Merge queue (`gh-readonly-queue/*`) | `montecarlodata/queue-agent` | `mcd-queue-agent` | `<version>-<platform>` only (ECR: `<version>` only) | prod |
| `v*` tags | `montecarlodata/agent` | `mcd-agent` | `<version>-<platform>` and `latest-<platform>` (ECR: `<version>`, `latest`) | none |

Merge-queue builds upgrade the prod golden agents before a change reaches `main`, but they
haven't been through `dev`, so they get their own repositories and never a `latest` tag:
`pre-release-agent:latest-*` is always the newest `dev` build. Use `pre-release-agent` (or
`mcd-pre-release-agent`) to test; `queue-agent` images are for the golden agents only.

Then, you can follow the instructions in our public docs to update the agents:
- AWS: https://docs.getmontecarlo.com/docs/create-and-register-an-aws-agent#how-do-i-upgrade-the-agent
- GCP: https://docs.getmontecarlo.com/docs/create-and-register-a-gcp-agent#how-do-i-upgrade-the-agent

### Dev golden agents
Every `dev` pipeline upgrades the shared dev golden agents (one per platform: GCP, Azure, AWS) to the new
image and validates them, in the `{gcp,az,aws}-dev-update-and-validate-golden-agent` jobs of
`.circleci/continue_config.yml`. Each of these jobs is in a CircleCI
[serial group](https://circleci.com/docs/guides/orchestrate/controlling-serial-execution-across-your-organization/)
per platform (`<project slug>/dev-golden-agent-{gcp,az,aws}`), so when two `dev` pipelines overlap, only one
of them upgrades a given agent at a time; platforms still run in parallel. Jobs waiting for a group start in the
order they reached it. A golden job that reaches its group after a newer pipeline's job for the same platform is
already waiting or running is skipped (**not run**): a not-run golden job with a green build before it means a
newer `dev` build superseded it, not a failure. The serial group never skips the newest pipeline's job.

The skip only happens while the newer job is waiting or running. In the rare case that an older pipeline's job
reaches its group after the newer one has already upgraded the agent (for example its build was much slower), it
would ask the agent for an older version: dev versions are `X.Y.(Z+1)rc<pipeline number>`, and the agent's version
floor (`validate_upgrade_image` in `apollo/agent/upgrade_validation.py`) rejects any image older than the one it
runs. So before upgrading, each dev golden job reads the agent's running version (one `montecarlo agents health`
call) and compares it with its own target (`scripts/golden_agent/precheck.py`, numerically: `rc1701` < `rc1702`,
`1.14.11rc9999` < `1.14.12rc5`). If the agent already runs a strictly newer version, the job logs a line with
`golden-agent-superseded` and both versions, then ends **success** with `circleci-agent step halt` in its
`Skip if a newer version is already installed` step, without upgrading or validating. An equal version (a rerun)
upgrades and validates as usual, and so does a version that can't be read or parsed (the agent is unreachable,
say), so a real problem still fails in the upgrade or the version check. The `*-prod-*-merge-queue` jobs don't
run this check (`skip_if_superseded` defaults to off).

On GCP the upgrade can fail with `Update failed: 400 Container import failed`. Cloud Run pulls Docker Hub images
through Google's `mirror.gcr.io`, which throttles its reads from Docker Hub while it fetches a freshly pushed tag
(YET-3751); the image itself is normally fine. The `Update agent` step then fails at once with a line marked
`golden-agent-import-failed` (`scripts/golden_agent/upgrade_failure.py`). Rerunning the job doesn't help: it sends
the same image, Cloud Run creates no new revision and returns the same error. A new pipeline does, because a new tag
gets a new revision: a new `dev` pipeline (a new commit is one way to get it), or the PR put back in the merge
queue (the `gcp-prod-*-merge-queue` job reports it the same way). The agent keeps running its previous version meanwhile.
A `404` or `429` from the same step is the mirror not resolving the tag yet, and is retried for up to 30 minutes.

CircleCI implements each group with two extra jobs in the workflow, `serial-start-N` (lock) before the golden
job and `serial-end-N` (unlock) after it, so in the API the golden job depends on `serial-start-N`, not on the
build job. While a job waits for its group, `serial-start-N` is `running` and the golden job is `blocked` (the
workflow shows `queued` once that is all it is waiting on); when it is superseded, all three are `not_run` and
the workflow still ends `success`.

### Deploying new agents
You can also deploy new agents instead of using the existing dev agents, you can follow the instructions for each 
platform in our public docs: [AWS](https://docs.getmontecarlo.com/docs/create-and-register-an-aws-agent) and [GCP](https://docs.getmontecarlo.com/docs/create-and-register-a-gcp-agent),
by using a Terraform or CloudFormation template:
- For Azure and GCP: you need to use an image from our pre-release repo in DockerHub, for example: `montecarlodata/pre-release-agent:latest-cloudrun`
- For Lambda: you need to use our dev ECR repo, for example: `arn:aws:ecr:us-east-1:404798114945:repository/mcd-pre-release-agent:latest`

Additionally, you can check the example scripts provided with each template, as they help with tasks like deploying, testing and removing:
- Terraform AWS Template - [Makefile](https://github.com/monte-carlo-data/terraform-aws-mcd-agent/blob/main/examples/agent/Makefile) that can be used to deploy/test/destroy the agent.
- Terraform GCP Template - [Makefile](https://github.com/monte-carlo-data/terraform-google-mcd-agent/blob/main/examples/agent/Makefile) that can be used to deploy/test/destroy the agent.
- CloudFormation `test_execution` script: [test_execution.sh](https://github.com/monte-carlo-data/mcd-iac-resources/blob/main/examples/agent/test_execution.sh) that can be used to test the agent by invoking the health endpoint.

A DC will send all traffic (for the supported integrations) through the agent once configured, so it
is recommended to deploy a new DC to use with your agent.

For testing, you can also deploy the agent without registering it with a DC and invoke the endpoints manually,
for Azure and GCP you can use Postman and for Lambda you'll need to use `aws` CLI, check the
[Advanced Deployment](#advanced-deployment) section below for more information on invoking the 
health endpoint manually for each platform. 

### API Docs
API is documented using [flask-swagger](https://github.com/getsling/flask-swagger) and published automatically to
https://apollodocs.dev.getmontecarlo.com/ when a dev build completes and to https://apollodocs.getmontecarlo.com/ 
for production builds.

In order to get better documentation, endpoints supporting multiple methods (like `GET` and `POST`) are 
implemented using two methods to document the required parameters in the right way for each method. 
The response element is defined in one of them and re-used in the other one, see `test_health` 
in `generic/main.py` for an example.

When running the agent locally, docs can be accessed using http://localhost:8081/swagger/ allowing endpoints to
be tried out. You can also add the endpoints to Postman by importing http://localhost:8081/swagger/openapi.json.

## Release process
To release a new version:
- create the PR from your branch
- once approved merge to `main`
- create a new release in GitHub: 
  - Releases -> create a new release
  - Create a new tag using semantic versioning prefixed with "v", like: `v1.0.1`
  - Set the title for the release as the version number, like `v1.0.1`
  - Enter the release description 
  - Publish the release
- This will trigger another build process that will publish the images to our `agent` repository in DockerHub and
  the ECR repo (for Lambda images only).
- The tag must be on `main`: the `sign-prod-*` jobs refuse to sign a tag whose commit isn't on `main`.
  Only signing is gated: the publish jobs still push that tag's images, unsigned.
- Each published image is then signed by its own `sign-prod-*` job. If one fails, re-run that job only;
  never re-run the publish job (version tags are immutable).
- A release is done when every `sign-prod-*` job is green. To check it from outside:
  `python3 scripts/image_signing/verify_image_signatures.py --version <version> --ecr-regions <region>,... --check-latest`
  (see [Image signature verification](#image-signature-verification)).

## License

See [LICENSE](https://github.com/monte-carlo-data/apollo-agent/blob/main/LICENSE.md) for more information.

## Security

See [SECURITY](https://github.com/monte-carlo-data/apollo-agent/blob/main/SECURITY.md) for more information.

### Image signature verification

Release images are signed with [Cosign](https://github.com/sigstore/cosign) using the key in
[`cosign.pub`](cosign.pub). [`cosign.README.md`](cosign.README.md) lists what is signed, the key
fingerprint (check it after downloading the key) and the rotation policy. Signatures are stored as
`sha256-<digest>.sig` tags next to each image and recorded in the public Rekor log.

Docker Hub, no credentials needed:

```shell
cosign verify --key cosign.pub montecarlodata/agent:<version>-<target>
```

ECR (the Lambda image): the repository allows pulls from any AWS account but not anonymous ones,
so log in first with any AWS identity:

```shell
aws ecr get-login-password --region <region> | \
  cosign login 590183797493.dkr.ecr.<region>.amazonaws.com -u AWS --password-stdin
cosign verify --key cosign.pub 590183797493.dkr.ecr.<region>.amazonaws.com/mcd-agent:<version>
```

- **Pin the digest** that verified (`<image>@sha256:...`) when you deploy, so the image you run is
  the one you checked.
- **Private registries:** verify first, then copy by digest; `cosign copy <image>@<digest> <yours>`
  copies the signature too, so the copy verifies with the same key.
- **No internet access to Rekor:** add `--insecure-ignore-tlog` to check the signature alone.
- **A whole release:** `python3 scripts/image_signing/verify_image_signatures.py --version <version>
  [--ecr-regions <region>,...]` verifies every image of a version and waits for ECR signatures to
  replicate to each region.

### SSRF protection

The agent's HTTP integrations include a built-in SSRF guard that blocks requests to link-local,
loopback and unspecified addresses (including cloud metadata endpoints such as `169.254.169.254`,
and `0.0.0.0`, which reaches the local host on Linux). These environment variables allow
operators to tune this behaviour:

- **`MCD_HTTP_BLOCKED_CIDRS`** — comma-separated list of additional CIDRs (IPv4 or IPv6) the agent
  should refuse to connect to, extending the default block list. Invalid entries are logged and
  skipped. The value is read once at module import time. Example:
  `MCD_HTTP_BLOCKED_CIDRS=100.64.0.0/10,10.50.0.0/16`

- **`MCD_HTTP_REQUIRE_HTTPS`** — boolean (`true`/`false`). When `true`, the default SSRF-guard tier
  rejects plain HTTP URLs, allowing only HTTPS. Defaults to `false` (both HTTP and HTTPS are
  permitted in the default tier). The strict download tier always requires HTTPS regardless of this
  setting.

- **`MCD_HTTP_RESTRICTED_RESPONSE_HEADER_PARTS`** — comma-separated name parts; a response header
  whose lowercased name contains one is never returned to a remote operation by
  `do_request(response_headers=...)`, `head_bytes` or `probe_response_headers`. This extends the
  built-in parts (cookie, auth, token, secret, session, signature, credential, api-key, apikey).
  Entries are trimmed, lowercased and read once at module import time. Example:
  `MCD_HTTP_RESTRICTED_RESPONSE_HEADER_PARTS=internal,x-tenant`

- **`MCD_MCP_ALLOWED_HOSTS`** — comma-separated host patterns of remote MCP servers the agent may
  connect to, in addition to the built-in `aws-mcp.*.api.aws` (AWS MCP Server regional endpoints).
  `*` matches exactly one DNS label. It also applies to OAuth token endpoints. Set it through
  `MCD_ADDITIONAL_ENV_VARS`. Example:
  `MCD_MCP_ALLOWED_HOSTS=mcp.example.com,*.mcp.corp.internal`

### Additional CloudWatch log groups (AWS)

The AWS log endpoints (`/api/v1/aws/logs/filter`, `/api/v1/aws/logs/start_query`) read the agent's
own log group (`MCD_LOG_GROUP_ID`) by default. A caller can ask for another Monte Carlo component's
logs with an optional `source` parameter, but never by log group name: each source maps to one fixed
log group in the agent's own account and region.

- **`MCD_ALLOWED_LOG_GROUPS`** — comma-separated log group names the agent may read in addition to
  its own. Unset or empty (the default): only the agent's own logs. Entries are trimmed and matched
  exactly (no wildcards or prefixes). Set it through `MCD_ADDITIONAL_ENV_VARS`. The agent role also
  needs read access to the group, which the component's own stack grants. Example:
  `MCD_ALLOWED_LOG_GROUPS=/montecarlo/sfdc-run-events`

| `source` | Log group |
|---|---|
| `agent` (default) | the agent's own (`MCD_LOG_GROUP_ID`) |
| `sfdc-run-events` | `/montecarlo/sfdc-run-events` (Salesforce Data Cloud run events collector) |

A source whose group is not in `MCD_ALLOWED_LOG_GROUPS` returns HTTP 403, without calling
CloudWatch: `<source> logs are not enabled on this agent: add <log group> to MCD_ALLOWED_LOG_GROUPS`.
An unknown `source` returns HTTP 400.

### MCP servers

The `mcp` connection type is a generic client for remote MCP servers (streamable HTTP only; no
stdio, and no legacy HTTP+SSE transport). It runs `tools/list` and `tools/call` and contains no
server-specific logic. Every agent image includes it and lists it in
`/api/v1/agent/connectors/types`. Agents built before it reject `mcp` calls with "Connection type
not supported by this agent". The data collector gates MCP calls on the agent's build number
(`image_version` compared as an integer, the CircleCI build of the release), not on semver: its
`MCP_AGENT_MIN_VERSION` is the build number of the first production release (not an rc) that
includes the MCP client. That number is set once the release ships; until then the data collector
treats every agent as unsupported.

- **Operations:** `list_tools(limits, session_id, protocol_version, keep_session)` and
  `call_tool(tool, arguments, limits, session_id, protocol_version, keep_session)`, called through
  `/api/v1/agent/execute/mcp/<operation>` like any other connection type.
- **Server:** `connect_args.server` = `{"url", "transport": "streamable_http", "auth": {...}}`. The
  URL must be https and match the allowlist (`MCD_MCP_ALLOWED_HOSTS`); the host also goes through the
  SSRF check on every call, and every connection is checked again at connect time (when an HTTP(S)
  proxy is configured, the proxy address is what's checked).
- **Auth types:** `none`; `secret_header` (`header_name`, value from `header_value` in the
  customer's secret store); `aws_sigv4` (`assumable_role` required, AWS MCP Server hosts only; the
  agent never signs with its own role, but assumes it with its own AWS credentials, so in practice
  an AWS agent); `oauth_client_credentials` (`token_url`, `client_id`,
  `client_secret` from the secret store, optional `scope`/`audience`; `token_url` must be https and
  its host must also match `MCD_MCP_ALLOWED_HOSTS`, since the token endpoint receives the client
  secret; token redirects are not followed).
- **Sessions:** with `keep_session: true` the result includes the server's `session_id` and
  `protocol_version`; passing them back on a later call resumes the session (on the AWS MCP Server,
  ~2 s instead of ~9 s, and required for `aws___get_tasks`). If the session expired, a new one is
  started and `session_resumed` is `false`. Without `keep_session` the session is closed.
- **Limits:** `timeout_seconds` (default 20, 1–300) for the whole call, including auth (assuming the role or fetching the OAuth
  token), and `max_result_bytes`
  (default 200 000, 1 000–1 000 000). Results over the cap are cut and marked `truncated`; they are
  never written to the agent's storage for a pre-signed URL.
- **Network:** the agent needs outbound HTTPS to the server, e.g. `aws-mcp.<region>.api.aws:443`
  (AWS offers no PrivateLink endpoint for it).

Internals and invariants: `apollo/integrations/mcp/CLAUDE.md`.

### Response decompression limits

Google API clients (currently BigQuery) reject a gzip'd response that decompresses to more than a
set multiple of its compressed size, once the output passes httplib2's 10 MiB `safe_limit`.

- **`HTTPLIB2_DECODE_LIMIT_RATIO`** — maximum amplification ratio. **Defaults to `500`**, which
  raises httplib2's own default of `100`; that default rejected legitimate BigQuery responses, which
  reach roughly 255x on highly repetitive result sets. Setting this **below 500 re-introduces those
  failures**, so only lower it deliberately. Values that would switch the guard off entirely (`0`,
  `inf`, `nan`) or break client construction (negative) are ignored with a logged warning, and the
  default applies. httplib2 also reads the lowercase spelling `httplib2_decode_limit_ratio`, which
  takes precedence if both are set. Resolved each time a client is built, so no restart is needed
  beyond the one that picks up the new environment.

## Advanced deployment
This section is intended only for troubleshooting and advanced scenarios, using templates (Terraform or CloudFormation)
is the preferred way to deploy agents (even test agents as you can customize the image to use).

### Cloud Run deployment
- You need to have `gcloud` CLI configured, instructions [here](https://cloud.google.com/sdk/docs/install-sdk).
- Once your gcloud cli is configured you can deploy the application using:
```shell
gcloud run deploy CLOUD_RUN_SERVICE_NAME_HERE --image montecarlodata/pre-release-agent:latest-cloudrun
```
- The previous step assumes the code to deploy is the latest in the `dev` branch, you can also deploy 
  your local code (passing `--source .` instead of `--image`), but you also need to update the `Dockerfile` 
  to leave only the `cloudrun` image as there's no way to specify the target and it seems the last one
  is automatically selected.
- If you enable authentication, you'll need to create a service account to use as the "invoker", the minimum 
  required permission for that service account is "Cloud Run Invoker" for the deployed service
- Once you configured the service account to use as the client, you can create identity tokens using:
```shell
gcloud auth print-identity-token [service account email address]
```
- The identity token is sent as the Bearer authorization header: `Authorization: Bearer IDENTITY_TOKEN`

To update an agent in CloudRun you need to run the same command used to deploy it for the first time:
```shell
gcloud run deploy CLOUD_RUN_SERVICE_NAME_HERE --image montecarlodata/pre-release-agent:latest-cloudrun
```

### Azure deployment
You can check the README file for Azure [here](apollo/interfaces/azure/README.md).
For authentication, you can either use a function key (pass it in the `x-functions-key` header) or configure Service Principal authentication via Azure Easy Auth (set `MCD_AUTH_TYPE=AZURE_FUNCTION_SERVICE_PRINCIPAL`). See the [Azure README](apollo/interfaces/azure/README.md#authentication-modes) for details.

### Lambda deployment
You can build the Docker image for the Lambda agent using:
```shell
docker build -t lambda_agent -f Dockerfile --target lambda --build-arg code_version=<version> --build-arg build_number=<build_number> --platform=linux/amd64 .
```
With version being a semantic version like `0.0.2` and build_number the build number of that release, which Monte Carlo uses to decide which features the agent supports: a value too low makes connections fail with an "agent needs to be upgraded" error, and one too high makes Monte Carlo use features the agent does not have. The build checks only the values' shape, not that they are the release's. Both are required for a custom image; see [docs/custom-images.md](docs/custom-images.md#before-you-build) for how to get them.

If you have your own ECR repo used for testing you'll need to login first:
```shell
aws ecr get-login-password --region us-east-1 --profile <aws_profile> | docker login --username AWS --password-stdin <account_id>.dkr.ecr.us-east-1.amazonaws.com
```

And then tag/push your image:
```shell
docker tag lambda_agent:latest <account_id>.dkr.ecr.us-east-1.amazonaws.com/dev-agent:<build_number>
docker push <account_id>.dkr.ecr.us-east-1.amazonaws.com/dev-agent:<build_number> 
```

Deploy a new Lambda function using the image you pushed to your ECR repo and now you can
invoke the health endpoint using:
```shell
aws lambda invoke --profile <aws_profile> --function-name <lambda_arn> --cli-binary-format raw-in-base64-out --payload '{"path": "/api/v1/test/health", "httpMethod": "GET", "queryStringParameters": {"trace_id": "1234", "full": true}}' /dev/stdout | jq '.body | fromjson'
```

## Fixing Vulnerabilities and Verifying Library Upgrades

### 1. Updating Vulnerable Dependencies
If a vulnerability is reported in a dependency (e.g., via Aikido, Snyk, or another scanner), update the affected package to the latest secure version in the file under `requirements/` that lists it: `requirements/core.in`, the file of the cloud (`requirements/cloud-gcp.in`, `requirements/cloud-azure.in`) or the file of the integration that needs it (`requirements.in` only includes them; see [docs/requirements.md](docs/requirements.md)). For example, to update `teradatasql`:

```shell
# Edit requirements/teradata.in and set the desired version, e.g.:
teradatasql==20.0.0.30

# Recompile the locks, requirements.txt first (the others are constrained by it).
# Run on linux/amd64 with Python 3.13 so platform markers resolve like the images:
docker run --rm --platform linux/amd64 -v "$PWD":/src -w /src python:3.13 sh -c '
  pip install pip-tools==7.6.1 &&
  pip-compile --output-file=requirements.txt --strip-extras requirements.in &&
  pip-compile --output-file=requirements-lambda.txt --strip-extras requirements-lambda.in &&
  pip-compile --max-rounds=30 --output-file=requirements-cloudrun.txt --strip-extras requirements-cloudrun.in &&
  pip-compile --output-file=requirements-azure.txt --strip-extras requirements-azure.in &&
  pip-compile --output-file=requirements-dev.txt --strip-extras requirements-dev.in'
```

`requirements.txt` constrains the image-specific files (`requirements-lambda`, `-cloudrun`, `-azure`, `-dev`), so compile it first. pip-tools 7.6 also writes `--no-index` into each file's header comment; that line is cosmetic and can be left out of the diff. pip-compile keeps existing pins, so to bump a single package add `--upgrade-package <name>` to the relevant command. Don't compile on an arm64 host directly: platform markers such as `ibm-db`'s `platform_machine != "aarch64"` evaluate false there and silently drop the package from the lock.

### 2. Rebuilding the Docker Image
After updating dependencies, rebuild the Docker image to ensure the new versions are installed:

```shell
docker build -t local_agent --target proxied --platform=linux/amd64 .
```

### 3. Verifying Library Versions in the Image
To verify that the correct library version is installed in the built image, run:

```shell
docker run --rm local_agent pip show teradatasql
```
Or, for system packages (e.g., libcap2):
```shell
docker run --rm local_agent dpkg -l | grep libcap2
```

This will print the installed version, which you can check against the required secure version.

### 4. Running Tests in Docker
You can also run the unit tests in Docker to ensure everything works as expected:
```shell
docker build -t test_agent --target tests --platform=linux/amd64 --build-arg CACHEBUST="`date`" --progress=plain .
```

**Note:** Always review the security advisories and package documentation for any additional upgrade steps or breaking changes.
