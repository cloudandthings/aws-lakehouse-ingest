# Terraform

Reusable modules and runnable examples that deploy bronze_api and bronze_db as the
operator docs describe them ([docs/deployment.md](../docs/deployment.md)). They have
been planned against a mocked AWS provider only; like the rest of the project, they have
**not been applied to a real account yet** ([docs/open-items.md](../docs/open-items.md) item 1).

```
modules/
  lake_platform/       once per environment: lake bucket (bronze/, silver/, artifacts/), ECR repositories,
                       Glue database silver, Glue role(s), shared silver and iceberg_maintenance jobs,
                       weekly maintenance DAG
  legacy_pipeline/     once per source (kind api or db): the bronze function(s), silver configs and Airflow DAGs;
                       wiring only, over the _internal/ components below
  _internal/           what pipeline is built from: components (one concern of a source) and
                       building blocks (one AWS resource family with this repo's defaults)
    bronze_api/        component: API function (config in CONFIG_JSON) + drain loop + states role + alarms
    bronze_db/         component: same, in a VPC, + optional parallel function with paged-snapshot/backfill state machines
    silver/            component: a source's silver configs and its optional custom Glue job (table -> job name map)
    dags/              component: a source's DAG YAML and Airflow policy, from the ARNs and job names it is given
    glue_job/          building block: one Glue job from the lake's glue_job_defaults and common_arguments
    lambda_function/   building block: one image Lambda function, log group, Errors alarm, invoke config, optional role
    drain_loop/        building block: the drain-loop state machine (its function, or one the input names) and its alarms (no role)
    states_role/       building block: the source's Step Functions role, created (invokes its functions only) or brought in
examples/              one environment each, commented step by step (docs/terraform.md explains the concepts)
  api/                 kind api, shopfront: a data_source and one pipeline per table: orders (incremental, drain
                       loop), products and customers (daily full), orders_export (custom ingestion: your own Lambda),
                       silver with cleaning, scd2 and scd1, a custom silver job
  db/                  kind db, inventory (Postgres): a data_source and one pipeline per table: stock_movements
                       (incremental loop + a weekly paged snapshot through extra_schedules), warehouses (nightly
                       full), silver with cleaning, append and scd2, windowed backfill
```

Author a pipeline with `pipeline` (`kind = "api"` or `"db"`); the `_internal/bronze_api` and
`_internal/bronze_db` components are what it is built from and still work alone (bronze only:
nothing runs them on a schedule, since Airflow is the only scheduler,
docs/orchestration/design.md O7).

## The lake platform

`lake_platform` is instantiated once per environment and its outputs feed the sources
(`bronze_root` is every source's `bucket_url`; `warehouse`, `database_name`, the job names
and role ARNs are for silver; `glue_job_defaults` and `common_arguments` are what every Glue
job built from the lake shares, through the `_internal/glue_job` building block). Each component is **created or brought in**: a
`create_<x>` flag or an `existing_<x>_name`/`_arn`, exactly one of the two (both or neither
fails `plan`), with the same outputs either way:

| Component | Create | Bring |
|---|---|---|
| Lake bucket | `create_bucket` | `existing_bucket_name` |
| ECR repositories | `create_api_repository`, `create_db_repository` | `existing_api_repository_name`, `existing_db_repository_name` |
| Glue database `silver` | `create_database` | `existing_database_name` (must be `silver`) |
| Glue role (off by default: pass the ARN) | `create_glue_role` | `existing_glue_role_arn` |
| Maintenance role (optional: with neither set, the Glue role) | `create_maintenance_role` | `existing_maintenance_role_arn` |

Created resources are named from `name_prefix` (the database is always `silver`). The
silver and maintenance Glue jobs are create only (`create_silver_job`,
`create_maintenance_job`); while either is on, set `glue_artifacts_dir` to the
`mise run silver:package` output, which is uploaded to `artifacts/glue/`. Prefixes are
variables (`bronze_prefix`, `silver_prefix`, `artifacts_prefix`); `kms_key_arn` is optional.

While the maintenance job is on, the module also renders the **weekly maintenance DAG**
`iceberg_maintenance` (create only; `create_maintenance_dag = false` turns it off): one
deferrable `GlueJobOperator` running the maintenance job with `--database silver` plus
`maintenance_arguments`, on `maintenance_schedule` (default `0 3 * * 0`, UTC). With
`dag_bucket` it is written to `<dag_prefix>/iceberg_maintenance.yaml` next to the pipelines'
DAGs; it is output as `maintenance_dag_yaml` either way. `airflow` takes `start_date`, `tags`
and `aws_conn_id`, as on the pipelines. Attach
`maintenance_airflow_policy_json` (the Glue actions on the maintenance job) to the Airflow role.

Lifecycle, versioning and encryption are set **only on a bucket the module creates**: an
existing bucket's lifecycle configuration would be replaced whole. The rules are in
[docs/deployment.md](../docs/deployment.md#lake-bucket-lifecycle) and in the output
`lifecycle_rules`, to merge where that bucket is managed. A role the module did not create
gets nothing attached; what it must allow is in
[docs/deployment.md](../docs/deployment.md#permissions-an-existing-role-must-have).

The examples turn the jobs on: `glue_artifacts_dir` points at `mise run silver:package` output.

## Pipelines: `pipeline`

A pipeline is one module block ([docs/orchestration/design.md](../docs/orchestration/design.md)
O1, O8), and the block is the whole source: its bronze config, each table's silver config and
its schedules are written inline in HCL (O14). Terraform renders every runtime document from
it: the bronze config (`CONFIG_JSON`), each table's silver config and the DAG YAML. Nothing
else is read; there is no config folder.

```hcl
module "shopfront" {
  source = "../../modules/legacy_pipeline"
  kind   = "api"                                     # or "db" (then db = { vpc_id, subnet_ids, ... })

  source_id = "shopfront"                            # ^[a-z][a-z0-9_]*$, no "__"
  lake      = module.platform                        # lake_platform outputs
  function  = { image_uri = "${module.platform.api_repository_url}:${var.image_tag}" }

  config = {                                         # the bronze config (docs/api/configuration.md)
    pipeline_name = "shopfront"
    client = {
      base_url = var.shopfront_base_url              # what differs per environment is a variable
      auth     = { type = "bearer", token = { secret_id = "ingest/shopfront", key = "api_token" } }
    }
    resources = [
      { name = "orders", path = "orders", records_path = "data", id_path = "id", incremental = { ... } },
      { name = "products", path = "catalog/products", records_path = "items", id_path = "sku" },
    ]
  }

  silver = {                                         # per bronze table; a table without one has no silver
    orders   = { config = { columns = [...], key = ["order_id"], cursor = "updated_at" } }
    products = { config = { columns = [...], key = ["sku"], write_mode = "scd1" } }
  }
  schedules = {                                      # one DAG per group: <source_id>__<group>
    incremental = { mode = "incremental", tables = ["orders"], schedule = "*/15 * * * *", loop = true }
    daily_full  = { mode = "full", tables = ["products"], schedule = "0 2 * * *" }
  }
  dag_bucket = "acme-airflow-dags"                   # written to dags/shopfront.yaml
}
```

The examples ([api](examples/api/shopfront.tf), [db](examples/db/inventory.tf)) are this,
filled in and commented key by key.

| Input | Meaning |
|---|---|
| `kind` | `api` (bronze_api: the config has `resources`) or `db` (bronze_db: `tables`). Explicit, never inferred; it picks the bronze component and which of `api` / `db` applies |
| `source_id` | The bronze `dataset_name` (left out or equal), DAG ids `<source_id>__<group>`, silver tables `silver.<source_id>__<table>`. `^[a-z][a-z0-9_]*$` with no `__`, like every table and group name (O2) |
| `config` | Required. The bronze config, in HCL: bronze_api's ([docs/api/configuration.md](../docs/api/configuration.md)) or bronze_db's ([docs/db/configuration.md](../docs/db/configuration.md)). `bucket_url` is always `lake.bronze_root` (a value in the document is replaced); `dataset_name` is the `source_id` (left out or equal) |
| `lake` | `module.platform` (the `lake_platform` outputs) |
| `silver` | `{ <table> = { config, custom } }`. `source_id`, `table` and `kind` are filled in (if given they must match). Each rendered config must stay under 100000 bytes of base64 (Glue's argument limit is 260 KB). Tables on the shared job need the platform's `create_silver_job = true` |
| `custom_job` | `{ script, name, role_arn, arguments, max_retries }`: the pipeline's own Glue job (default name `silver-<source-id>`, the lake's `glue_job_defaults` and Glue role) for tables with `custom = true`. The script is uploaded to `<artifacts_prefix>/glue/pipelines/<source_id>/`; the job gets the lake's `common_arguments` (`silver_glue.zip` as `--extra-py-files`), `--bronze_root`, then `arguments` (which override shared ones). Relative `script` paths resolve against the directory Terraform runs in |
| `schedules` | `{ <group> = { mode, tables, schedule, timezone, loop } }`, db also `page_size`; any other attribute (and `page_size` on api) is an error. `mode` is `incremental` (only tables with a cursor / `incremental`) or `full`. `schedule` is the Airflow cron or preset; `timezone` defaults to `UTC`. `loop = true` (incremental only; api: every resource of the group `sorted_ascending`): the DAG ingests through the drain loop, else with one Lambda invocation. db `page_size` (mode `full`, one table, no loop): a paged snapshot. A group may not be named `manual` |
| `function` | The function, both kinds: `image_uri` (required), `function_name`, `memory_mb`, `timeout_s`, `ephemeral_storage_mb`, `safety_margin_s`, `log_level`, `log_retention_days`, `max_loop_iterations` ([defaults below](#what-a-source-module-encodes); `memory_mb` 1536 for api, 1024 for db) |
| `api` | kind `api` only, optional: `{ architecture }` (`arm64`). Set for `db`, `plan` fails |
| `db` | kind `db` only, required for it: `{ vpc_id, subnet_ids, port, cidr_blocks, security_group_id, https_egress_cidr_blocks, extra_security_group_ids }` ([network below](#what-a-source-module-encodes)) and `snapshot_max_concurrency`, `backfill_state_machine`, `backfill_max_concurrency`: the windowed-backfill state machine (below), and the pages / windows in flight at once (4 each), which bound the load on the database. Set for `api`, `plan` fails |
| `dag_bucket`, `dag_prefix` | Where the YAML is written: `s3://<dag_bucket>/<dag_prefix>/<source_id>.yaml` (`dag_prefix` default `dags`). Without `dag_bucket` it is only output (`dag_yaml`) |
| `airflow` | `start_date` (`2026-01-01`), `tags`, `ingest_needed_callable` (`lake_airflow.ingest_needed`), db `ingest_route_callable` (`lake_airflow.ingest_route`), `pool` (`silver__<source_id>`), `ingest_timeout_min` (720: how long a state machine ingest is waited for), `aws_conn_id` |

The function settings (`function`, `api`, `db`, roles, alarms) pass through to the bronze
component. kind `db` (through `bronze_db`) adds a **parallel function**
`<function_name>-parallel` (config `pipeline_name` `<pipeline_name>_parallel`, same dataset,
no reserved concurrency) when a group has `page_size` (its paged-snapshot state machine) or
`db.backfill_state_machine = true` (the windowed-backfill state machine, started by the manual DAG
or by hand: output `backfill_state_machine_arn`). It is a second function, not a second state
machine on the first, because its runs are parallel: they need their own `pipeline_name` (the
config is the function's `CONFIG_JSON`) and no reserved concurrency, while the incremental
function keeps a reserved concurrency of 1. It runs under the main function's role, and its
state machines under the source's one states role.

### One source per file

Keep each source in its own `.tf` file holding only its module block (`shopfront.tf`,
`inventory.tf`), so a reader finds a source's ingestion, silver tables and schedules in one
place. Do not split a source's tables into `locals` in other files, and do not load its config
from JSON or YAML files: the module block is the source of truth.

What differs between environments is an ordinary Terraform variable used inside the block
(`base_url = var.shopfront_base_url`), set in each environment's `terraform.tfvars`. Secrets
are never values: they are `{ secret_id, key }` references, resolved at run time.

**Validation.** Every rule on `config`, `silver` and `schedules` (the table above) is a
variable validation: a wrong input fails `plan` with that one error, naming the input, and
nothing that reads it is evaluated (a `.tftest.hcl` names the variable in `expect_failures`).
Terraform checks shape only: `config.py` judges the rendered `config_json` and
`silver_configs` outputs (`tf:configs` does it for the examples; the function's
`{"mode": "validate"}` does it for a db source against the database).

### Several sources, one platform

An environment has one `lake_platform` and one `pipeline` block per source, each in its own
file, all taking `lake = module.platform`:

```
envs/prod/
  versions.tf, variables.tf, terraform.tfvars
  platform.tf          module "platform" (lake_platform), the alarm topic
  shopfront.tf         module "shopfront" (pipeline, kind api)
  inventory.tf         module "inventory" (pipeline, kind db)
  outputs.tf           configs, silver_configs, dags, pools, airflow_policy_json per source
```

Sources share only the platform: the bucket, the ECR repositories, the Glue database and the
shared silver job. Each has its own function(s), dlt state, DAG file and Airflow pool.

### The DAGs (dag-factory 1.1.0)

`dag_yaml` holds one DAG per group and, for a source with incremental tables,
`<source_id>__manual`. Every DAG has a `run_date` param; every templated field uses
`params.run_date or dag_run.run_after.strftime('%Y-%m-%d')` (the UTC date of the run when unset).
Every DAG has `catchup: false` and `max_active_runs: 1` and is tagged `<source_id>` and
`bronze_api` / `bronze_db`, plus `airflow.tags`. A group's DAG runs on its `schedule` in its
`timezone`; the manual DAG has no schedule.

1. `ingest_needed`: a `ShortCircuitOperator` calling `ingest_needed_callable(run_date, force_ingest)`
   (shipped with the Airflow scaffolding, [docs/orchestration/airflow.md](../docs/orchestration/airflow.md)). It skips only `ingest` (`ignore_downstream_trigger_rules: false`).
2. `ingest`: `LambdaInvokeFunctionOperator` with `{"source_id", "mode", "tables", "partition_date"}`
   (a read timeout a minute past the function timeout, no botocore retries); or, for a looping group, a
   deferrable `StepFunctionStartExecutionOperator` on the drain loop with `{"event": {...}}`; for a db
   `page_size` group, the paged-snapshot state machine with `{"source_id", "table", "page_size", "partition_date"}`.
3. `silver__<table>`: one deferrable `GlueJobOperator` per silver table of the group, `trigger_rule:
   none_failed`, in the source's pool (create it in Airflow with **1 slot**; output `pool`).
   `script_args`: `--pipeline_config` (base64), `--mode`, `--partition_date`, `--bronze_root`,
   `--warehouse`; `run_job_kwargs`: `WorkerType`, `NumberOfWorkers`, `Timeout` from the config's `glue`.
   Each emits an Asset `silver.<source_id>__<table>` (URI `iceberg://glue_catalog/silver/<source_id>__<table>`).

The manual DAG has the params `mode` (default `backfill`), `window_start`, `window_end`,
`tables` (default: the incremental tables, every table for `full`), `run_date` and
`force_ingest`; it invokes the function directly and runs silver for every table with
`--mode` = the `mode` param. A past `run_date` skips ingestion and re-runs silver for that
date's bronze (O5). With `db.backfill_state_machine = true` it also has `windows`, and an
`ingest_route` task (`BranchPythonOperator` calling `ingest_route_callable`) after
`ingest_needed`: `mode=backfill` with `windows` starts the windowed-backfill state machine
(`ingest_windows`, deferrable, `{"source_id", "table", "windows", "partition_date"}`; exactly one
table), anything else invokes the function; the silver tasks wait for whichever ran.

### The Airflow role

The Airflow role lives outside this repo. Output `airflow_policy_json` is the policy it needs
for one pipeline (null when it has no DAG), on exactly that pipeline's resources: `lambda:InvokeFunction` on the
function the DAGs invoke, `states:StartExecution` on the state machines they start and
`states:DescribeExecution` on their executions, and `glue:StartJobRun`, `GetJobRun`,
`GetJobRuns`, `GetJob`, `BatchStopJobRun` on the silver jobs (what `GlueJobOperator` calls).
The parallel function is never in it: only its state machines invoke it.

Validate the rendered documents before apply: `config_json` (and db `parallel_config_json`),
`silver_configs` and `dag_yaml` are outputs.

The other outputs: `function_name`, `function_arn`, `role_arn`, `state_machine_role_arn`,
`loop_state_machine_arn`, `grants`, `silver_jobs` (the Glue job per table),
`custom_job`, `dag_ids` and `dag_s3_uri`; db also `security_group_id`,
`parallel_function_name`, `parallel_security_group_id`, `snapshot_state_machine_arn` and
`backfill_state_machine_arn` (all null for api). Allow both security groups in the database's
ingress: the parallel function has its own.

## What a source module encodes

A source is a config document plus a function. `pipeline` passes the config (decoded JSON)
to its bronze component (`_internal/bronze_api` or `_internal/bronze_db`), which passes it to the function in the `CONFIG_JSON` environment variable (output
`config_json`, to validate before apply) and derives from it:

| From the config | Becomes |
|---|---|
| `bucket_url` + `dataset_name` | S3 list/read/write/delete on `<bucket_url>/<dataset_name>/` (data, `_dlt_loads`, `_dlt_pipeline_state`, db `_manifests`) |
| `quarantine_url` (default `bucket_url`) + `pipeline_name` | api: the same on `<quarantine_url>/_quarantine/<pipeline_name>/` |
| `{"secret_id": ...}` under `client.auth`/`client.headers` (api) or `connection` (db) | `secretsmanager:GetSecretValue` on those secrets; add nested ones with `extra_secret_ids` |
| `resources[*].incremental.sorted_ascending` (api) | `loop = true` is rejected unless every resource the event runs (its `tables`, else all) is sorted |
| `tables[*].name` (db) | one alarm per table for each EMF metric (`PreflightFailed`, `ConnectorXFailed`, `BackendChanged`) |
| `connection.port` (db) | the security group's egress to the database |

The module output `grants` shows what was derived. The S3 action set is a first guess:
confirm it on the first real-S3 run.

Lambda allows 4 KB of environment variables in total, so a precondition fails `plan` when
the config does not fit beside `SAFETY_MARGIN_S` and `LOG_LEVEL` (measured conservatively:
the whole variable map as JSON, in UTF-8 bytes). Shorten the config: drop defaults, keep
long values in secrets.

**Roles are off by default**: every `create_*_role` is `false`, so with no role input `plan`
fails asking for an ARN (the IAM repo owns the roles and their policies, as docs/deployment.md
explains; the examples set `create_*_role = true` to apply on their own). Roles are created
or brought in, like the platform's components: `create_function_role`
or `existing_function_role_arn`, and `create_state_machine_role` or
`existing_state_machine_role_arn` (one role for all the source's state machines), exactly
one of each pair. A db source's main and parallel functions share the one function role.
The bronze components own both roles, through two building blocks that create the role or
pass the ARN through (`_internal/lambda_function`: the function role; `_internal/states_role`:
the states role); the state machines take the ARN (`_internal/drain_loop` creates no role). A role the module did not create gets nothing attached: `grants` is then
what it must allow ([docs/deployment.md](../docs/deployment.md#permissions-an-existing-role-must-have)).
The outputs `role_name`, `role_arn` and `state_machine_role_arn` are the same either way.

Defaults (`pipeline`'s `function` attributes): 900 s timeout (`timeout_s`; 60 to 900, and
more than `safety_margin_s` + 60), `SAFETY_MARGIN_S` 120
(`safety_margin_s`), memory 1536 MB api / 1024 MB db (`memory_mb`),
2048 MB of `/tmp` (`ephemeral_storage_mb`), `LOG_LEVEL` `INFO`
(`log_level`), 30 days of logs (`log_retention_days`); `api.architecture` `arm64`. Reserved
concurrency is 1 (the components' `reserved_concurrency`; `null` only for a function whose
config has its own `pipeline_name`, as the db parallel function). Fixed by the modules: container image,
Lambda's own async retries off (a failed run lands nothing and holds the
cursor; the next run retries), `Errors` alarm, a failure alarm on every state
machine, and on api sources a `BrokenPageError` log-metric alarm (names in
[docs/deployment.md](../docs/deployment.md#alarms)). db functions are x86_64 in a VPC; their subnets need a
path to S3 and Secrets Manager (VPC endpoints or NAT).

**Names**: the function is `bronze-api-<source_id>` or `bronze-db-<source_id>` (underscores
as dashes) unless `function.function_name` is set. The rest is named from it: the roles
`<function_name>-function` and `-states` (one of each per source), the drain loop
`<function_name>-loop`, and on db the parallel function `<function_name>-parallel` with its
state machines `<function_name>-parallel-snapshot` and `-parallel-backfill`.

**Network** (db, the `db` object): the function runs in `subnet_ids` of `vpc_id` with a security group of its
own (output `security_group_id`: allow it in the database's ingress; the parallel function
has its own, `parallel_security_group_id`). Its egress is TCP
`port` (default `connection.port`) to `cidr_blocks` and/or `security_group_id` (at
least one), and HTTPS to `https_egress_cidr_blocks` (default `0.0.0.0/0`) for S3, Secrets Manager
and CloudWatch. `extra_security_group_ids` adds further groups.

**Drain loop**: a source with at least one incremental table (api: a resource with
`incremental`; db: a table with a `cursor`) gets a state machine `<function_name>-loop` that
re-invokes the function while `is_empty` is false, capped by `max_loop_iterations` (48;
reaching it fails the execution, which alarms). It exists whatever the schedules say; a DAG
starts it only for a group with `loop = true`. Only incremental events may loop: a full or
backfill run returns `is_empty: false` whenever it lands rows. The loop fixes
`partition_date` once (the event's own, else the UTC date the execution started) and passes
it to every invocation. Start it with `{"event": <Lambda event>}`. db: the parallel function
has none.

**Paged snapshots** (db, a schedule group with `page_size`): the state machine is
`_internal/bronze_db/templates/db_snapshot.asl.json.tftpl` rendered with the function ARN and
`snapshot_max_concurrency` (4) as its `MaxConcurrency`; `tests/db/test_db_asl.py` renders the
same template and runs it against the handler. It runs on the parallel function (its own `pipeline_name`, no
reserved concurrency). Start an execution with
`{"source_id": "...", "table": "...", "page_size": N}` and optionally `"partition_date"`;
every page lands under the plan's date.

**Windowed backfills** (db, `db.backfill_state_machine = true`): `_internal/bronze_db/templates/db_backfill.asl.json.tftpl`
rendered with the function ARN (tested the same way). The manual DAG starts it (`mode=backfill`
with `windows`), or start an execution with
`{"source_id": "...", "table": "...", "windows": N}` and optionally `"partition_date"`;
every window lands under that one date. Like snapshots it runs on the parallel function;
`backfill_max_concurrency` bounds the load.

## Deploying an example

A function cannot be created before its image exists in ECR, so the first apply is two-phase:

```sh
cd terraform/examples/api
cp terraform.tfvars.example terraform.tfvars        # edit; uncomment the backend in versions.tf
mise run silver:package                             # build/silver: glue_artifacts_dir
terraform init
terraform apply -target=module.platform             # ECR, lake bucket, Glue database, role and jobs

repo=$(terraform output -raw api_repository_url)
tag=$(git rev-parse --short HEAD)
mise run docker:build -t "$repo:$tag"               # -p linux/amd64 for x86_64 functions
aws ecr get-login-password | docker login --username AWS --password-stdin "${repo%%/*}"
docker push "$repo:$tag"

terraform apply -var image_tag="$tag"               # everything else
```

The db example is the same with `db_repository_url` and `mise run docker:build --db`; allow
both of its `function_security_group_ids` in the database's ingress.
Repositories are immutable-tagged, so every build needs a new tag.

After the apply, outside Terraform:

- **Secrets:** create the secrets the config references (api: `ingest/shopfront` with
  `api_token`; db: `ingest/inventory` with `host`, `username`, `password`).
- **Airflow:** create each output `pools` entry with 1 slot, attach `airflow_policy_json` to
  the Airflow role, and deploy `deploy/airflow/` once
  ([docs/orchestration/airflow.md](../docs/orchestration/airflow.md)).
- **Database check** (db): before the first scheduled run, invoke the function with
  `{"mode": "validate"}` ([docs/db/preflight.md](../docs/db/preflight.md)).

From then on, changing a source is editing its module block and `terraform apply`: it updates
the function's `CONFIG_JSON`, the silver configs and the DAG YAML, and the next run uses them. Never
change `pipeline_name`, `dataset_name` or `bucket_url` of a running source: that restarts
it from `initial_value`.

## Checks

```sh
mise run tf            # all of the below
mise run tf:fmt        # terraform fmt -check (--fix rewrites)
mise run tf:validate   # init -backend=false + validate, every module and example
mise run tf:test       # terraform test: plan against a mocked AWS provider, asserts + validation guards
mise run tf:lint       # tflint, terraform + AWS rulesets (terraform/.tflint.hcl)
mise run tf:configs    # the examples' rendered configs through config.py, their DAG YAML into an Airflow DagBag
```

They need the Terraform registry and GitHub (tflint plugin) but no AWS credentials, so
they are not part of the offline `mise run check`; CI runs `mise run tf`
([docs/testing.md](../docs/testing.md#ci)). `tf:configs` also installs the `airflow` uv
group ([docs/orchestration/airflow.md](../docs/orchestration/airflow.md#checking-before-apply)).
