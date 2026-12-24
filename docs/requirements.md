# Python requirements: core, integrations and the lock

The agent's Python packages are split by integration, so an agent can install only the
integrations it uses. There is still one lock, `requirements.txt`, and every install takes its
versions from it.

## Layout

| file | what it holds |
|---|---|
| `requirements/core.in` | what every agent installs: the agent runtime (Flask, gunicorn, agent-base with boto3, so AWS needs no file of its own), credentials, storage, HTTP and templating |
| `requirements/cloud-<name>.in` | one per cloud with an SDK of its own in the manifest's `[clouds]` (`cloud-gcp`, `cloud-azure`): the SDKs of that cloud's credential backend and storage, which an agent installs only when it runs on that cloud |
| `requirements/<name>.in` | one per integration in [`apollo/integrations/integrations.toml`](../apollo/integrations/integrations.toml), named after it: its driver and the version floors of what the driver pulls in. Empty (a comment only) when the integration runs on core packages, for example `aws-services` (boto3) |
| `requirements.in` | `-r` includes of all the files above, nothing else |
| `requirements.txt` | the lock, compiled from `requirements.in`: every integration. The full images install it |
| `requirements-{lambda,cloudrun,azure,dev}.in/.txt` | per-image additions, constrained by `requirements.txt` (unchanged by the split) |

Rules, checked by `tests/test_requirements.py`:

- `requirements/` holds `core.in`, one `cloud-<name>.in` per cloud with SDK modules in the
  manifest, one `<name>.in` per integration, and no other file; `requirements.in` includes
  exactly those.
- No package of a cloud SDK is in `core.in` or installed by core alone. An integration that
  needs one of those packages lists it itself (BigQuery lists the Google libraries it uses,
  Power BI lists msal), whatever cloud the agent runs on.
- A package has one owner: `core.in`, or one or more integration files that all give it the
  same specifier (for example `lz4`, needed by ClickHouse, Databricks and Trino). An integration
  file never repeats a core package.
- `requirements.txt` was compiled from these files: each file's packages are in the lock as
  coming from that file, and every locked package is needed by core or some integration.
- Each integration's driver modules (the manifest's `imports`) are installed by core plus that
  integration's file, and none by core alone.
- A driver's optional dependencies that the full lock installs are in its integration's file too,
  since drivers import them when present (databricks-sql-connector fetches Arrow results with
  pyarrow; clickhouse-connect uses orjson and tzlocal). The exceptions, optional packages the agent
  never uses (DataFrame APIs, test extras), are listed with a reason in the test, and so are the
  optional packages a driver uses without declaring them (pyarrow converts nanosecond values with
  pandas, so `dremio.in` lists pandas).
- Each selection is dependency-closed: every dependency of a selected package (and of the extras
  it asks for) is selected. Checked for the platform the tests run on (CI: Python 3.13, x86_64);
  elsewhere `pip check` after the install below catches a gap.
- What `apollo/agent` imports is listed in `core.in` itself, not left to another core package's
  dependencies.

To change a version, edit the file that lists the package and recompile `requirements.txt` as
the [README](../README.md#1-updating-vulnerable-dependencies) describes.

boto3 comes from agent-base, which asks only for `boto3>=1.35.87`. Only the lock pins boto3,
botocore and s3transfer, and an install without the lock gets the newest boto3.
`tests/test_requirements.py` fails if the lock moves botocore below 1.43.117, the first version
without a distrusted root in its vendored CA bundle. The three move together: pass
`--upgrade-package` for each of boto3, botocore and s3transfer. The agent sets two boto3 defaults
itself, so check them when boto3 moves: the S3 checksums of S3-compatible storage
([README](../README.md#s3-compatible-storage-and-checksums)) and the
[STS endpoint](../README.md#sts-endpoint). Both go through `create_botocore_session` in
`apollo/integrations/aws/aws_utils.py`.

## Package extras

`setup.py` reads the same files:

- `pip install mcd-agent` installs core only (`install_requires` is `requirements/core.in`): it
  starts and serves `http` and `storage` connections, and no integration.
- `pip install "mcd-agent[snowflake,postgres]"`: core plus those integrations. Each integration
  in the manifest is an extra of the same name.
- `pip install "mcd-agent[cloud-gcp]"`, `"mcd-agent[cloud-azure]"`: core plus that cloud's
  SDKs (GCP Secret Manager and Storage; Azure identity, Key Vault and Blob Storage). AWS needs no
  extra: boto3 is core.
- `pip install "mcd-agent[all]"`: every integration and every cloud, the same packages as
  `requirements.txt` plus setuptools (for `looker-git`, see below).

Extras carry the `.in` specifiers, not the lock's pins. Add `-c requirements.txt` to get the
locked versions, for example `pip install ".[snowflake]" -c requirements.txt`.

A project that installs `mcd-agent` as a dependency and wants every integration must ask for
`mcd-agent[all]` and recompile its own lock when it moves to a version with this layout; the
bare `mcd-agent` gives it core only. The Azure and GCP SDKs left core later than the
integrations: a project that uses them with only some integrations asks for the cloud's extra
too, for example `mcd-agent[snowflake,cloud-gcp]`.

## Installing a selection

There is one lock, compiled by us. A selection never resolves versions of its own: it installs a
subset of `requirements.txt`, so what a slim agent installs is always part of what the full
agent installs, at the same versions. Nothing is downloaded when the agent runs.

To see exactly what a selection installs, and to install it:

```shell
python scripts/select_requirements.py snowflake,postgres > selected.txt
pip install --no-deps -r selected.txt
pip check
```

`--no-deps` because the subset is already dependency-closed (the tests check every selection
against the installed packages' metadata), so pip has nothing to resolve; if a subset ever had a
gap, plain `pip install -r` would quietly fetch the missing package from the index, unpinned,
while `--no-deps` leaves it out and `pip check` fails on it.

`scripts/select_requirements.py` (standard library only, no network) prints the lines of
`requirements.txt` that core plus the selected integrations need, following the lock's
`# via` annotations: a package is in when a selected file asks for it or a package already in
depends on it. The pins, direct URLs and environment markers are the lock's own lines.
`all` (or an empty selection) prints the whole lock. An unknown name exits with status 2, also
next to `all`. There is no core-only selection: every agent runs at least one integration.
The selection holds no Azure or GCP SDK: the images add the lines of their own cloud's file
(`scripts/select_integrations.py`, see [custom-images.md](custom-images.md#cloud)); by hand,
add `-r requirements/cloud-<name>.in` to the resolving install below.

The same set, letting pip walk the dependencies instead:

```shell
pip install -r requirements/core.in -r requirements/snowflake.in -r requirements/postgres.in -c requirements.txt
```

This one resolves, so it can reach the index for a package the files and the lock don't cover.

`looker-git` also needs setuptools, which no lock line holds: its `lambda-git` driver imports
`distutils`, which on Python 3.12+ comes from setuptools, and pip-compile leaves setuptools out of
`requirements.txt`. The images install setuptools themselves and `mcd-agent[looker-git]` declares
it; with the requirement files above, add `pip install setuptools` when the selection includes
`looker-git`.

The integration names are those of the manifest, the same names `MCD_INTEGRATIONS` takes
([integrations.md](integrations.md)). Selecting an integration installs its Python packages;
in an image, its system packages too (ODBC driver, Oracle Instant Client, Kerberos tools; see
[custom-images.md](custom-images.md#system-packages)).
To build an agent image with a selection, see [custom-images.md](custom-images.md).
