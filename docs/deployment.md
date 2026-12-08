# Deploying on Lambda

Build one image per package (and per architecture, for api) and use it for every data source
of that package. A data source is a connection plus one shared function; each pipeline (one
table) sends its own config in the event, so a function carries no table and no config.

## Function settings

| Setting | bronze_api | bronze_db | Why |
|---|---|---|---|
| Package | `deploy/docker/Dockerfile.api` (arm64 or x86_64) | `deploy/docker/Dockerfile.db` (x86_64 only) | dlt with pyarrow is far over the 250 MB zip limit |
| Handler (image default) | `bronze.api.handler.handler` | `bronze.db.handler.handler` | |
| Timeout | 900 s | 900 s; at least the margin plus the slowest page | Split loading uses the remaining time; runs that cannot stop early must finish in it |
| Memory | Start at 1–2 GB; measure. A page is held several times over (bytes, text, parsed, Arrow): size to the largest page | ~1 GB covers the fixed cost; measure the largest table ([Memory sizing](#memory-sizing)) | |
| Ephemeral storage | 2–10 GB | 2–10 GB | dlt buffers files in `/tmp` before upload |
| Reserved concurrency | The data source's `max_concurrency` (default **1**) | The data source's `max_concurrency` (default **1**) | The backstop to the Airflow pool: a source is never hit by more ingestions than that. Two concurrent runs of one pipeline would both read state, and the last writer wins; the main DAG's `max_active_runs = 1` prevents it |
| Network | Outbound to the API | VPC with a route to the database, and to S3 and Secrets Manager (endpoints or NAT) | |
| IAM | List/read/write the data source's bronze prefix and its pipelines' quarantine folders (and read `CONFIG_URI` if the config lives there); `secretsmanager:GetSecretValue` on the referenced secrets | Same, bronze prefix only (incl. `_manifests`) | Confirm the minimal S3 action set on the first real-S3 run |

## Environment

A deployed function gets its config **only** in the event's `config`: each pipeline's DAG sends the
bronze config Terraform rendered from its module block, and the state machines forward it into every
payload they build. The handlers also accept `CONFIG_JSON` and `CONFIG_URI` (below); those exist for
tests and ad hoc runs, and no Terraform module sets them ([open-items.md](open-items.md) item 10).

| Variable | Meaning |
|---|---|
| `CONFIG_JSON` | The source config as inline JSON, for a function run outside the Terraform modules. Read first: it wins over the event's `config` and over `CONFIG_URI`, and `source_id` is then optional. Invalid JSON fails with `ConfigError` naming the variable. Not set by Terraform. |
| `CONFIG_URI` | Where `source_id` configs live (fsspec URL, e.g. `s3://config-bucket/sources`); config is read from `${CONFIG_URI}/${source_id}.json`. Required with `source_id` when neither `CONFIG_JSON` nor the event's `config` is given. Not set by Terraform. |
| `SAFETY_MARGIN_S` | Seconds kept free before the Lambda timeout. Default 120; the budget is never under 60 s. |
| `LOG_LEVEL` | Default `INFO`. |
| `ORACLE_CLIENT_LIB_DIR` | db image only, set by the image: Instant Client directory. When set, oracledb enters thick mode at import and a broken client fails the cold start. |
| `DATA_WRITER__COMPRESSION` | Set from `parquet_compression` on every run; don't set it by hand. |

Lambda allows **4 KB of environment variables in total** (not adjustable). Terraform's environment is
only `SAFETY_MARGIN_S` and `LOG_LEVEL`, so the config's size no longer counts against it; the modules
still fail `plan` if the whole variable map outgrows the limit.

Both images set `DLT_DATA_DIR=/tmp/dlt`, `DLT_PROJECT_DIR=/tmp` (only `/tmp` is
writable) and turn dlt telemetry off.

## Images

`deploy/docker/Dockerfile.api` builds the api image (arm64 or x86_64):

```sh
mise run docker:lock --api       # deploy/docker/requirements-api.lock from uv.lock
mise run docker:build --api      # lock + image (-t tag, -p linux/arm64|linux/amd64)
mise run docker:smoke --api      # invoked through the Lambda emulator
```

One **x86_64** image holds every driver (`deploy/docker/Dockerfile.db`, about 1.2-1.5 GB):
`msodbcsql18` and unixODBC, Oracle Instant Client Basic (thick mode, always), ibm_db's
clidriver (x86_64 wheels only, hence no arm64 build), PyMySQL, psycopg. Build arguments
(`MSSQL_REPO_URL`, `ORACLE_IC_URL`, `ORACLE_IC_SHA256`) point at internal mirrors.
`CMD` is `bronze.db.handler.handler`. Least privilege is enforced per function through
IAM and a read-only database user, not by the image.

```sh
mise run docker:lock --db        # deploy/docker/requirements-db.lock from uv.lock
mise run docker:build --db       # lock + image (linux/amd64 only)
mise run docker:smoke --db       # drivers, Instant Client, SQLite on both backends
```

What goes into the db image, and why, is in [db/design.md](db/design.md#packaging).

Without `--api` or `--db`, each `docker:*` task does both images (`--all`): `docker:lock` exports
both lock files, and `docker:build` and `docker:smoke` run the api image, then the db one, at
their default tags (`--tag` needs `--api` or `--db`; `--platform` with `--all` can only be
`linux/amd64`).

CI builds the api image on an arm64 runner and builds and smoke-tests the db image; the api
smoke test runs locally only ([testing.md](testing.md#ci)). CI pushes nothing.

`docker:build` turns off provenance and SBOM attestations (`--provenance=false --sbom=false`):
with them, Docker's containerd image store pushes an image index carrying attestation
manifests rather than a single image manifest, which is what Lambda takes.

### Pushing to ECR

```sh
mise run docker:push --api-repo <api_repository_url>   # -p linux/amd64 for x86_64 functions
mise run docker:push --db-repo <db_repository_url>
mise run docker:push --api-repo <url> --db-repo <url>  # both, under one tag
```

`docker:push` pushes the image of each repository given. It builds each with `docker:build`, logs in to the repository's registry with
the AWS CLI (pinned in `mise.toml`, installed on first use), pushes it and prints the tag and
digest. The tag defaults to `<commit date>-<short sha>` of `HEAD`, and the task refuses to pick
one for a work tree with uncommitted changes (`--tag` names such a build). A tag already in the
repository is not rebuilt: the repositories are immutable-tagged, so it can only be the image
pushed before. The examples look the tag up with `data "aws_ecr_image"` and run the function on
`<repository>@<digest>`; the first-run order and later deploys are in
[terraform/README.md](../terraform/README.md#deploying), and the decision in
[orchestration/design.md](orchestration/design.md) O18.

### Delivery tasks

The client's CI/CD pipeline calls these, so it holds no Terraform or ECR knowledge itself. Each environment is
`terraform/env/<env>.tfvars` plus `terraform/env/<env>.s3.tfbackend`, and every task takes
`--env <env>`, `--tag` (default the commit, as `docker:push`) and `--dry-run`, which prints the
commands it would run (`+ ...`) without running them.

| Task | What it does |
|---|---|
| `release:build --env` | `lock:check`, `silver:package`, `terraform init` against the environment's backend, then `docker:push` of both images to the repositories in **that environment's own state** (`terraform output -raw api_repository_url` / `db_repository_url`); prints the digests |
| `deploy:plan --env` | `silver:package`, `terraform init -backend-config=env/<env>.s3.tfbackend`, `terraform plan -var-file=env/<env>.tfvars -var=image_tag=<tag>` |
| `deploy:apply --env` | the same, `terraform apply` (`--auto-approve` for a pipeline) |
| `deploy:bootstrap --env` | the one-off first apply: `terraform apply -target=module.platform` (ECR and the platform; no image exists yet), `release:build`, then `deploy:apply` |

Each environment builds and pushes its own images, from the commit it deploys, into its own
registry; there is no cross-account pull or copy ([orchestration/design.md](orchestration/design.md)
O18, O20). The images are equivalent, not byte-identical: the same `uv.lock`, installs with
`--require-hashes`, and base images pinned by digest in both Dockerfiles (the multi-arch index
digest of `public.ecr.aws/lambda/python:3.13`; to bump it, run
`docker buildx imagetools inspect public.ecr.aws/lambda/python:3.13`, replace the digest, and
run `mise run docker:smoke`). The Glue zip is deterministic, so it is identical everywhere.
`tests/repo/test_delivery_tasks.py` checks the dry-run output of each task.

The credentials need `ecr:GetAuthorizationToken` and, on the repository,
`ecr:DescribeImages`, `ecr:BatchCheckLayerAvailability`, `ecr:InitiateLayerUpload`,
`ecr:UploadLayerPart`, `ecr:CompleteLayerUpload`, `ecr:PutImage` and
`ecr:BatchGetImage`.

## Memory sizing

api: a page is held several times over (bytes, decoded text, parsed objects, Arrow
table), so size to the largest page. Not yet measured on Lambda with large pages.

db: ConnectorX's stream channel is **unbounded**: if Parquet writing is slower than the
database read, batches pile up in memory, and `batch_size` and the Lambda memory are the
only controls (no backpressure is built). Oracle's ConnectorX source reads the whole
result before the first batch, so peak memory is the whole result: an Oracle table
larger than memory must use keyset (or `pyarrow`). Size each function from a measured
`validate`-plus-run on its largest table (peak RSS). Reference points: the fixed cost of
a run is about 590 MiB for the image container under emulation (an overestimate) and
about 254 MiB RSS in-process, so 1 GB leaves room; the per-table figure on the largest
real table has **not** been measured yet.

## Orchestration

- **Who triggers runs:** Airflow only ([orchestration O7](orchestration/design.md#o7-who-triggers-runs-airflow-only)).
  The generated DAGs run ingestion and silver; no EventBridge schedule is created, so a
  pipeline runs on a schedule only through Airflow. The state machines exist for the DAGs
  (or an operator) to start.
- **Airflow:** the `pipeline` module renders one dag-factory DAG per table, `<source_id>__<name>`
  (`ingest_needed` → ingest → the table's silver task), a trigger DAG per extra schedule, and the Airflow
  role's policy ([terraform/README.md](../terraform/README.md#data-sources-and-pipelines-data_source-pipeline)). The data source's
  Airflow pool `ingest__<source_id>` bounds how many ingestions run against it at once.
  Ingestion runs unless `run_date` is earlier than the run's own date (`run_after`); an earlier `run_date` re-runs silver only.
  Deploy the `deploy/airflow/` scaffolding once ([orchestration/airflow.md](orchestration/airflow.md)).
- **Steady state:** each pipeline's DAG ingests its table. Every data source has a drain-loop
  state machine; a pipeline whose schedule has `loop = true` (split loading) starts it, and it
  loops while a run's `cut_short` is true (until a run is drained). It fixes the run date once (the event's
  `partition_date`, else the UTC date the execution started) and passes it to every
  invocation, so a drain that crosses midnight lands in one folder.
- **Separate pipeline name for paged and parallel runs.** Backfill windows run through
  the same function execute one at a time. Parallel windows and db paged snapshots run on a second
  function, the data source's parallel function, with no reserved concurrency and the pipeline's
  `<source_id>__<name>_parallel` config (a copy of its bronze config under another dlt pipeline name,
  sent in the execution input). Backfills never write the cursor, but they still write dlt
  state rows, so they must never share a pipeline name with a concurrently running
  incremental.
- **db paged snapshots** run `plan`, a `Map` over the pages, then `finalize`:
  [db_snapshot.asl.json.tftpl](../terraform/modules/_internal/bronze_db/templates/db_snapshot.asl.json.tftpl). Every page gets the
  plan's `partition_date`.
- **db windowed backfills** run `plan` (`plan: backfill`), then a `Map` over the windows,
  each a `mode: backfill` invocation: [db_backfill.asl.json.tftpl](../terraform/modules/_internal/bronze_db/templates/db_backfill.asl.json.tftpl).
  Input `{"source_id", "table", "windows", "config", "partition_date"?}`; every window lands under
  the plan's `partition_date`. Backfill is stateless and appends, so clear the run date's
  `mode=backfill` partition before re-running a failed execution. Enable it with
  `backfill_state_machine = { ... }` on the db `data_source`. A manual run of a pipeline's main DAG
  (`mode` `backfill` with `windows`) starts it and then runs silver; started by hand,
  trigger the main DAG afterwards with `mode` `backfill` and that `run_date` to run silver.
- **Every invocation is a cold start** by design: the local working directory is dropped
  and state is restored from S3 each time. A warm container behaves exactly like a cold
  one.

## Alarms

The modules create these; each notifies `alarm_actions` (also on return to OK), and
each name starts with the function name.

- Lambda `Errors` per function (`<function_name>-errors`).
- Step Functions: every state machine alarms on a failed execution (the drain loop also
  on a timed-out one), since state machines run without Airflow too
  (`<function_name>-loop-executionsfailed`, `-loop-executionstimedout`, `-snapshot-failed`,
  `-backfill-failed`).
- api: a log metric filter on `BrokenPageError` (metric `BrokenPage.<source_id>`, one per data source, in the
  namespace `bronze_api`, alarm `<function_name>-broken-page`) separates "vendor sent garbage"
  from other failures. The handler also emits the EMF metric `FutureCursorRows` per incremental
  resource (namespace `bronze_api`, dimensions `pipeline` and `table`; no alarm): records whose
  cursor was too far in the future ([api/broken-responses.md](api/broken-responses.md)).
  Watch for new objects under `_quarantine/`. In silver, alert on rows
  routed to quarantine.
- db: the handler emits the EMF metrics `PreflightFailed`, `ConnectorXFailed`, `BackendChanged` per table
  (namespace `bronze_db`, dimensions `pipeline` and `table`; [db/errors.md](db/errors.md)). Each
  `pipeline` with standard ingestion alarms on them for its table, notifying the data source's
  `alarm_actions`: `<function_name>-<name>-<metric>` (name and metric lower case, `_` as `-`) under
  its dlt pipeline name, and `<function_name>-parallel-<name>-<metric>` under
  `<source_id>__<name>_parallel` when a state machine of the data source runs it. Custom ingestion
  emits none of them. Watch `NullCursorRows` (no alarm).
- Glue jobs get no alarm: they run from Airflow, which reports their failures.

## Terraform

`terraform/modules/data_source` authors one access path to a source system (`kind = "api"` or `"db"`): its
connection, the shared function, IAM, the drain loop, alarms and the ingest pool; for db also the VPC
security group and the paged-snapshot and windowed-backfill state machines. It is built from
`terraform/modules/_internal/bronze_api` and `terraform/modules/_internal/bronze_db`, which encode
this section. `terraform/modules/pipeline` authors one table of it: its bronze ingestion, silver config
and Airflow DAGs. `terraform/examples/` deploys the sample data sources and pipelines.
`terraform/modules/lake_platform` holds what they share ([Lake platform](#lake-platform)). See
[terraform/README.md](../terraform/README.md).

`terraform/` is the one root module for every environment: the platform, one file per data source, and
`env/<env>.tfvars` plus `env/<env>.s3.tfbackend` per environment. `region` has no default (it is where
the lake data lives, so choose it for the client's data residency, e.g. POPIA), and the backend files
carry placeholders that make `terraform init` fail until they are filled in. See
[terraform.md](terraform.md#environments-and-state).

## Lake platform

`terraform/modules/lake_platform` is instantiated once, in the root, so once per environment state. It holds what every
pipeline shares: one **lake bucket** with three prefixes, the ECR repositories, the Glue
database `silver`, the Glue role(s), the shared silver and `iceberg_maintenance` Glue
jobs, and the weekly maintenance DAG ([orchestration/airflow.md](orchestration/airflow.md#the-maintenance-dag)).
Nothing for gold is created.

| Prefix (variable, default) | Holds |
|---|---|
| `bronze_prefix`, `bronze` | Bronze data, `_dlt_loads`, `_dlt_pipeline_state`, `_manifests`, `_quarantine` (`bucket_url` = output `bronze_root`) |
| `silver_prefix`, `silver` | The Iceberg warehouse (`--warehouse` = output `warehouse`) |
| `artifacts_prefix`, `artifacts` | `glue/silver_glue.zip`, `glue/silver_job.py`, `glue/maintenance_job.py` from `mise run silver:package`; a pipeline's custom job script under `glue/pipelines/<source_id>/` |

### Create or bring each component

Each component is either created (named from `name_prefix`) or brought in. Set exactly one
of the pair; setting both, or neither, fails `plan`. The maintenance role is the exception:
set at most one, and with neither the maintenance job uses the Glue role. The outputs are
the same either way.

**IAM roles are the exception to "created by default":** every `create_*_role` defaults to
`false`, so a caller that sets no role input gets a validation error asking for an
`existing_*_role_arn`. Roles are owned by the IAM repo; set `create_*_role = true` only to
try the modules out (the examples do, with a comment saying so).

| Component | Create | Bring |
|---|---|---|
| Lake bucket | `create_bucket`: `<name_prefix>-lake` | `existing_bucket_name` |
| api ECR repository | `create_api_repository`: `<name_prefix>-bronze-api` | `existing_api_repository_name` |
| db ECR repository | `create_db_repository`: `<name_prefix>-bronze-db` | `existing_db_repository_name` |
| Glue database | `create_database`: `silver` (the name is fixed: the job writes to `glue_catalog.silver`) | `existing_database_name`, which must be `silver` |
| Glue role (silver job, and maintenance unless separated) | `create_glue_role`: `<name_prefix>-silver-glue` | `existing_glue_role_arn` |
| Maintenance role (optional; default: the Glue role) | `create_maintenance_role`: `<name_prefix>-iceberg-maintenance` | `existing_maintenance_role_arn` |

The two Glue jobs are **create only** (they run this repo's code); turn either off with
`create_silver_job` / `create_maintenance_job`. While one is on, `glue_artifacts_dir` must
point at the `silver:package` output, which is uploaded to `<artifacts_prefix>/glue/`.

| Job | Name | Settings |
|---|---|---|
| Shared silver | `<name_prefix>-silver` | Glue 6.0, `glueetl`, G.1X × 2, 60 min, no retries (Airflow retries), `silver_job_max_concurrent_runs` (20) concurrent runs; default arguments `--bronze_root`, `--warehouse` |
| `iceberg_maintenance` | `<name_prefix>-iceberg-maintenance` | Glue 6.0, `glueetl`, G.1X × 2, 240 min, no retries, 2 concurrent runs; default arguments `--database silver`, `--warehouse` |

Both get `--extra-py-files` (the zip), `--datalake-formats iceberg`,
`--enable-continuous-cloudwatch-log true`, `--job-language python` and a `--conf` with the
Iceberg extensions and the `glue_catalog` catalog (Glue Data Catalog, `S3FileIO`, the
warehouse). Runs override sizing through `run_job_kwargs` and pass the per-run arguments
([silver/configuration.md](silver/configuration.md#job-arguments),
[silver/maintenance.md](silver/maintenance.md#arguments)).

`kms_key_arn` (optional): encrypts a created bucket and created repositories with the key,
grants created Glue roles `kms:Decrypt` and `kms:GenerateDataKey` on it, and runs both jobs
under a Glue security configuration `<name_prefix>-lake` (S3 SSE-KMS with the key). The
module outputs the key as `kms_key_arn`, and every `data_source` given `lake = module.platform`
grants its function role `kms:Decrypt` and `kms:GenerateDataKey` on it, with nothing to list.
A data source's `kms_key_arns` is for other keys its functions need (a customer managed
secrets key, for one); the lake key listed there too is granted once.

Created ECR repositories are immutable-tagged, scan on push and keep the last
`ecr_keep_images` (20) images. `force_destroy` (default false) lets Terraform destroy a
non-empty bucket and repositories; keep it off outside a sandbox, since the bucket holds the
dlt state and the silver tables. `tags` go on every resource.

### Lake bucket lifecycle

Versioning, encryption, public access block, ownership controls and lifecycle rules are
applied **only to a bucket the module creates**. A bucket has one lifecycle configuration and
Terraform replaces it whole, so on an existing bucket the module touches none of these
settings. Merge the rules below wherever that bucket's lifecycle is managed (the module
outputs them as data, `lifecycle_rules`), and turn versioning on.

| Prefix | Rule | Why |
|---|---|---|
| `bronze/` | Transition to Intelligent-Tiering after 30 days. **Never expire.** | Bronze is the replayable source of truth; silver needs `_dlt_loads` and dlt needs `_dlt_pipeline_state` |
| `silver/` | **No expiration and no transition rules.** | Iceberg owns these files: deleting or archiving a data or metadata file corrupts the table. Retention is `expire_snapshots` / `remove_orphan_files` in the [maintenance job](silver/maintenance.md). The same holds for any other Iceberg prefix, gold's included |
| `artifacts/` | Versioned; noncurrent versions expire after `noncurrent_version_days` (30) | The rollback window for a bad deploy |
| every prefix | Abort incomplete multipart uploads after 7 days; expire noncurrent versions after `noncurrent_version_days`; remove expired delete markers | Versioning is bucket-wide: a noncurrent version is an object dlt or Iceberg already deleted or replaced, never a current one. Without this, Iceberg's deletes would never free storage |

A created bucket uses SSE-S3 (or SSE-KMS with `kms_key_arn`), blocks public access and
enforces bucket-owner object ownership.

### Who owns which policy

- **Roles this repo consumes** (the Lambda function role, the Step Functions role, the Glue
  role and the maintenance role): the IAM repo owns the role **and** its policies. This
  repo takes the ARN and attaches nothing to it; the tables below list the grants each role
  needs, and the module output `grants` lists the S3 prefixes, secrets and KMS keys derived
  from a source's config.
- **The Airflow role**: it lives outside this repo, and this repo outputs the policy JSON
  (`airflow_policy_json`, `platform_airflow_policy_json`, see below) for the IAM repo to
  attach.

Recommended: **one Lambda function role per source**, with the grants derived from that
source's config. A role shared by several sources is allowed (any ARN works), but it must
allow the union of their grants, so it can read every source's secrets and write every
source's bronze prefix.

### Permissions an existing role must have

The module attaches nothing to a role it did not create. An existing Glue role
(`existing_glue_role_arn`) must trust `glue.amazonaws.com` and allow:

| Action | Resource |
|---|---|
| `s3:ListBucket` | The lake bucket, prefixes `bronze/*`, `silver/*`, `artifacts/*` |
| `s3:GetObject` | `<bucket>/bronze/*`, `<bucket>/artifacts/*` |
| `s3:GetObject`, `s3:PutObject`, `s3:DeleteObject` | `<bucket>/silver/*` |
| `glue:GetDatabase`, `glue:GetTable`, `glue:GetTables`, `glue:CreateTable`, `glue:UpdateTable`, `glue:DeleteTable` | The catalog, `database/silver`, `table/silver/*` |
| `logs:CreateLogGroup`, `logs:CreateLogStream`, `logs:PutLogEvents` | `log-group:/aws-glue/*` |
| `cloudwatch:PutMetricData` | `*`, namespace `Glue` |
| `kms:Decrypt`, `kms:GenerateDataKey` | The key, when the bucket uses a KMS key |

An existing maintenance role (`existing_maintenance_role_arn`) needs the same without the
`bronze/*` access. These are the policies the module gives the roles it creates; like the
Lambda S3 action set, they are a first guess until the first real run
([open-items.md](open-items.md) item 1).

The source modules take an existing **function role** (`existing_function_role_arn`, with
`create_function_role` left `false`) and an existing **state machine role**
(`existing_state_machine_role_arn`, with `create_state_machine_role` left `false`) the same way.
The module output `grants` lists the S3 prefixes, secrets and KMS keys derived from the config.

An existing function role must trust `lambda.amazonaws.com` and allow:

| Action | Resource |
|---|---|
| `logs:CreateLogStream`, `logs:PutLogEvents` | `log-group:/aws/lambda/<function_name>:*` |
| `s3:ListBucket` (condition `s3:prefix` = the prefix and `<prefix>/*`) | Each bucket in `grants.s3_data_urls` |
| `s3:GetObject`, `s3:PutObject`, `s3:DeleteObject`, `s3:AbortMultipartUpload` | `<bucket>/<prefix>/*` for each of `grants.s3_data_urls` (api: dataset and quarantine; db: dataset, incl. `_manifests`) |
| `secretsmanager:GetSecretValue` | Each of `grants.secret_ids` |
| `kms:Decrypt`, `kms:GenerateDataKey` | Each of `grants.kms_key_arns` (the lake's `kms_key_arn` and the data source's `kms_key_arns`) |
| `AWSLambdaVPCAccessExecutionRole` (managed policy) | db only: the function runs in a VPC |

An existing state machine role (one per source, for the drain loop and the db snapshot and
backfill state machines) must trust `states.amazonaws.com` and allow `lambda:InvokeFunction`
on the function's ARN and `<arn>:*`.

A db source's main and parallel functions share one function role, and all its state
machines one state machine role (created or brought in): the function role's log
permissions and the state machine role's `lambda:InvokeFunction` must then also cover the
parallel function, `<function_name>-parallel`.

The **Airflow role** lives outside this repo
([terraform/README.md](../terraform/README.md#the-airflow-role)). Each `data_source` module
outputs `airflow_policy_json` for its shared function and state machines:
`lambda:InvokeFunction` on the function, `states:StartExecution` on the state machines its
pipelines' DAGs start (the windowed-backfill one included) and `states:DescribeExecution` on
their executions. A `pipeline` module's `airflow_policy_json` covers only what is its own: a
custom function, and a custom silver Glue job (`glue:StartJobRun`, `GetJobRun`,
`GetJobRuns`, `GetJob`, `BatchStopJobRun`). It does not cover the shared silver job:
`lake_platform` outputs `platform_airflow_policy_json`, the same Glue actions on the shared
silver job (every standard silver task) and on the maintenance job, one statement for each
that exists.

## Operations

- **Re-run a period:** run a `backfill` window. It is append-only, and silver dedups.
- **Reset a table's cursor:** use a new pipeline `name` (a standalone function: a new `pipeline_name`). Its first incremental run
  starts from `initial_value`. Do not delete `_dlt_loads/` objects: silver uses them to
  decide which data files are complete. Never delete bronze data prefixes to do this
  either: dlt also wipes local state when its dataset disappears.
- **Adding a data source:** one `data_source` module block (with its `kind`) in its own `.tf` file, with the
  connection and the image (`function.image_uri`); then create its Airflow pool (the `pool` output's slots) and attach
  its `airflow_policy_json`. For a database, run `{"mode": "validate"}` first.
- **Adding a table:** one `pipeline` module block: its bronze entry, its silver config and its schedule, all in HCL
  ([terraform/README.md](../terraform/README.md#one-file-per-data-source)).
- **Upgrading dlt** (pinned at 1.32.0 on purpose): the api envelope relies on
  RESTClient internals (the response hook replacing the default `raise_for_status`,
  and every paginator parsing through `response.json()`), and both packages rely on
  dlt's incremental and Arrow behaviour. Re-run the whole test suite, the integration
  suite and both image smoke tests before upgrading.
