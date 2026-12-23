# Terraform

Reusable modules and runnable examples that deploy bronze_api and bronze_db as the
operator docs describe them ([docs/deployment.md](../docs/deployment.md)). They have
been planned against a mocked AWS provider only; like the rest of the project, they have
**not been applied to a real account yet** ([docs/open-items.md](../docs/open-items.md) item 1).

```
modules/
  lakehouse_platform/  once per root (so per environment): lake bucket (bronze/, silver/, artifacts/), ECR repositories,
                       Glue database silver, Glue role(s), shared silver and iceberg_maintenance jobs,
                       weekly maintenance DAG
  data_source/         once per access path to a source system (kind api or db): its connection, the shared
                       bronze function(s), drain loop and state machines, roles, alarms, the ingest pool
  pipeline/            once per table: one bronze ingestion (standard or custom), zero or one silver
                       (standard or custom), its schedules and its DAG file (db: its table's EMF alarms)
  _internal/           what the modules are built from: components (one concern) and
                       building blocks (one AWS resource family with this repo's defaults)
    bronze_api/        component: the data source's API function + drain loop + states role + alarms
    bronze_db/         component: same, in a VPC, + optional parallel function with paged-snapshot/backfill state machines
    dags/              component: one pipeline's DAG YAML and Airflow policy, from the ARNs and job name it is given
    glue_job/          building block: one Glue job from the lake's glue_job_defaults and common_arguments
    lambda_function/   building block: one image Lambda function, log group, Errors alarm, invoke config, optional role
    drain_loop/        building block: the drain-loop state machine (its function, or one the input names) and its alarms (no role)
    states_role/       building block: the data source's Step Functions role, created (invokes its functions only) or brought in
examples/              one data source file each (an api and a db), commented step by step (docs/terraform.md explains the concepts)
  api/                 kind api, shopfront: a data_source and one pipeline per table: orders (incremental, drain
                       loop), products and customers (daily full), orders_export (custom ingestion: your own Lambda), refunds_export (custom ingestion from a zip the pipeline deploys),
                       silver with cleaning, scd2 and scd1, a custom silver job
  db/                  kind db, inventory (Postgres): a data_source and one pipeline per table: stock_movements
                       (incremental loop + a weekly paged snapshot through extra_schedules), warehouses (nightly
                       full) and warehouses_keys (a keys pipeline: weekly hard-delete detection for warehouses),
                       silver with cleaning, append and scd2, windowed backfill
```

Author a source with `data_source` and one `pipeline` per table; the `_internal/` components
are what they are built from. Airflow is the only scheduler (docs/orchestration/design.md O7).

## The lakehouse platform

`lakehouse_platform` is instantiated once per environment and its outputs feed the data sources
(`bronze_root` is where every source lands; `warehouse`, `database_name`, the job names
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
variables (`bronze_prefix`, `silver_prefix`, `artifacts_prefix`); `kms_key_arn` is optional
and output as `kms_key_arn`, so every data source given `lake = module.platform` grants it to its functions.

While the maintenance job is on, the module also renders the **weekly maintenance DAG**
`iceberg_maintenance` (create only; `create_maintenance_dag = false` turns it off): one
deferrable `GlueJobOperator` running the maintenance job with `--database silver` plus
`maintenance_arguments`, on `maintenance_schedule` (default `0 3 * * 0`, UTC). With
`dag_bucket` it is written to `<dag_prefix>/iceberg_maintenance.yaml` next to the pipelines'
DAGs; it is output as `maintenance_dag_yaml` either way. `airflow` takes `start_date`, `tags`
and `aws_conn_id`, as on the pipelines. Attach
`platform_airflow_policy_json` to the Airflow role: the Glue actions on the shared silver job
(every pipeline's standard silver task) and on the maintenance job, one statement for each
that exists (null when neither does).

Lifecycle, versioning and encryption are set **only on a bucket the module creates**: an
existing bucket's lifecycle configuration would be replaced whole. The rules are in
[docs/deployment.md](../docs/deployment.md#lake-bucket-lifecycle) and in the output
`lifecycle_rules`, to merge where that bucket is managed. A role the module did not create
gets nothing attached; what it must allow is the `glue_role_policy_json` and `maintenance_role_policy_json` outputs
(with their trust principals; [docs/deployment.md](../docs/deployment.md#permissions-an-existing-role-must-have)).

The examples turn the jobs on: `glue_artifacts_dir` points at `mise run silver:package` output.

## Data sources and pipelines: `data_source`, `pipeline`

A **data source** is one access path to a source system: its connection, the shared bronze
function, its drain loop and state machines, its roles and its ingest pool. A **pipeline** is
one table: its bronze ingestion, its silver and its schedules ([docs/orchestration/design.md](../docs/orchestration/design.md)
O1, O8, O16). Both are written inline in HCL (O14): Terraform renders every runtime document
from the blocks, and nothing else is read; there is no config folder.

```hcl
module "shopfront" {
  source = "../../modules/data_source"
  kind   = "api"                                     # or "db" (then connection and db = { vpc_id, subnet_ids, ... })

  source_id = "shopfront"                            # ^[a-z][a-z0-9_]*$, no "__"
  lake      = module.platform                        # lakehouse_platform outputs
  function  = { image_uri = local.bronze_api_image_uri } # <repository>@<digest>, see "Deploying"
  client = {                                         # the client of the bronze config (docs/api/configuration.md)
    base_url  = var.shopfront_base_url               # what differs per environment is a variable
    paginator = { type = "json_link", next_url_path = "links.next" }
    auth      = { type = "bearer", token = { secret_id = "ingest/shopfront", key = "api_token" } }
  }
  max_concurrency = 1                                # ingestions at once against this source: the pool's slots
  dag_bucket      = "acme-airflow-dags"
}

module "shopfront_orders" {
  source      = "../../modules/pipeline"
  data_source = module.shopfront                     # not `source`: Terraform reserves it
  name        = "orders"                             # the table: bronze folder, DAG, silver table
  bronze      = { standard = { path = "orders", records_path = "data", id_path = "id", incremental = { ... } } }
  silver      = { config = { columns = [...], key = ["order_id"], cursor = "updated_at" } }
  schedule    = { cron = "*/15 * * * *", mode = "incremental", loop = true }
  extra_schedules = {
    weekly_full = { cron = "0 2 * * 0", mode = "full" }
  }
}
```

The examples ([api](examples/api/shopfront.tf), [db](examples/db/inventory.tf)) are this,
filled in and commented key by key. A source system reached two ways (an API and its database
replica) is two data sources sharing `source_system_name`; they have separate budgets,
functions, bronze datasets and silver tables.

### `data_source`

| Input | Meaning |
|---|---|
| `source_id` | The bronze dataset folder `<bronze_root>/<source_id>/`, the function `bronze-<kind>-<source_id>`, the pool `ingest__<source_id>` and the prefix of its pipelines' names `<source_id>__<name>`. `^[a-z][a-z0-9_]*$` with no `__` |
| `kind` | `api` (bronze_api) or `db` (bronze_db). Explicit, never inferred; it decides which of `client` / `connection`, and `db`, applies |
| `source_system_name` | Optional, default `source_id`. Tags only (`source_system:<name>`) |
| `lake` | `module.platform` (the `lakehouse_platform` outputs), passed on to the pipelines. Its `kms_key_arn` (optional) is granted to the function role (`kms:Decrypt`, `kms:GenerateDataKey`) |
| `client` | api only, optional: the bronze config's client (`base_url`, `paginator`, optional `auth`, `headers`; values may be `{"env"}` / `{"secret_id"}` references). Set, it builds the shared function and drain loop. Without it only custom-ingestion pipelines may use the data source |
| `connection` | db only, optional: the bronze config's connection fields (`dialect`, `host`, `port`, `database`, ... [docs/db/configuration.md](../docs/db/configuration.md)). Same as `client`: without it nothing is built |
| `function` | Required with a `client` or `connection`: `image_uri`, `function_name`, `architecture` (api, `arm64`), `memory_mb` (1536 api, 1024 db), `timeout_s`, `ephemeral_storage_mb`, `safety_margin_s`, `log_level`, `log_retention_days`, `max_loop_iterations` ([defaults below](#what-a-data-source-encodes)) |
| `db` | db only, required with a `connection`: `{ vpc_id, subnet_ids, port, cidr_blocks, security_group_id, https_egress_cidr_blocks, extra_security_group_ids }` |
| `snapshot_state_machine`, `backfill_state_machine` | db only: `{ max_concurrency }` (4) builds the paged-snapshot or the windowed-backfill state machine on the parallel function; a pipeline's `page_size` or a manual backfill with `windows` starts it. `max_concurrency` bounds the pages or windows in flight, so the load on the database |
| `max_concurrency` | Source protection: ingestions at once against the data source (default 1; null: unlimited). The size of the Airflow pool and the shared function's reserved concurrency |
| `extra_secret_ids`, `kms_key_arns` | Secrets beyond the `{"secret_id"}` references found directly under `client.auth` / `client.headers` / `connection`; customer managed keys the function needs beyond the lake's `kms_key_arn` (granted already; one listed in both is granted once) |
| `dag_bucket`, `dag_prefix`, `airflow` | Defaults for its pipelines (each may override): where DAG files are written (`dag_prefix` default `dags`), and `start_date` (`2026-01-01`), `tags`, `ingest_needed_callable`, `ingest_route_callable`, `ingest_timeout_min` (720), `aws_conn_id` |
| `create_function_role`, `existing_function_role_arn`, `create_state_machine_role`, `existing_state_machine_role_arn`, `alarm_actions`, `tags` | [Roles and alarms below](#what-a-data-source-encodes) |

The outputs the pipelines read are `function`, `drain_loop`, `snapshot_state_machine`,
`backfill_state_machine`, `pool` (name `ingest__<source_id>`, `slots`, `include_deferred`: create it in
Airflow with these settings), `lake`, `client` / `connection`, `dag_bucket`, `dag_prefix`, `airflow` and
`tags`. Pass the module itself: `data_source = module.<source_id>`. Also `grants`, `state_machine_role_arn`,
`security_group_ids` (db: allow them in the database's ingress; the parallel function has its own) and
`airflow_policy_json`, the policy the Airflow role needs for the data source's shared function and state
machines (null without a connection). `handoff` gathers what the IAM and Airflow repos need for the data
source (both role policies and trust principals, the pool, the Airflow policy, `secret_ids`,
`security_group_ids`); see [docs/handoff.md](../docs/handoff.md).

### `pipeline`

| Input | Meaning |
|---|---|
| `data_source` | The `data_source` module (`data_source = module.<source_id>`): its source_id, kind, lake, shared function, pool and defaults. Not with `keys_of`, which takes its target's |
| `name` | The table: the bronze folder `<source_id>/<name>/`, the dlt pipeline name and DAG `<source_id>__<name>`, the silver table and Asset `silver.<source_id>__<name>`. `^[a-z][a-z0-9_]*$` with no `__`. Never configurable otherwise: an override would let two pipelines share dlt state |
| `bronze` | Exactly one of `standard` (one entry of the bronze config's `resources` (api) or `tables` (db), without `name`; run by the data source's shared function) or `custom` (exactly one of `{ function_arn, timeout_s, config }`, your own Lambda function, `{ package, timeout_s, config }`, the same function deployed by the pipeline from a zip (`package = { zip_path, zip_sha256, handler, runtime, role_arn, memory_mb?, architecture?, environment?, vpc? }`; the policy for `role_arn` is the `custom_ingest_role_policy_json` output), or `{ state_machine_arn, timeout_min, config }`, your own Step Functions state machine started with the event as its input and waited for, deferred, up to `timeout_min`; [docs/bronze-contract.md](../docs/bronze-contract.md#custom-ingestion); no `page_size` or `windows`, and no `loop` beside a state machine) |
| `silver` | Null (bronze only), or exactly one of `config` (the silver config document, run by the lake's shared silver job; `source_id`, `table` and `kind` are filled in; each rendered config must stay under 100000 bytes of base64, Glue's argument limit is 260 KB; needs the platform's `create_silver_job = true`) or `custom` (`{ script, arguments, role_arn, max_retries, config, glue_version, worker_type, number_of_workers, timeout_min, connections, max_concurrency }`: the pipeline's own Glue job `silver-<source_id>-<name>` running your script, silver design S1; the Glue settings default to the lake's (`timeout_min` 60, `max_concurrency` 2) and the DAG waits for `timeout_min`; a `--extra-py-files` in `arguments` is appended after `silver_glue.zip`; the script is uploaded to `<artifacts_prefix>/glue/pipelines/<source_id>/`) |
| `schedule` | Null (manual runs only), or `{ cron, timezone, mode, loop, page_size }`. `mode` is `incremental` (needs `incremental` / `cursor` in `bronze.standard`) or `full`; a backfill is a manual run. `loop = true` (incremental only; api: `sorted_ascending`): ingest through the data source's drain loop, else one Lambda invocation. db `page_size` (mode `full`, standard ingestion): a paged snapshot. Any other attribute is an error |
| `extra_schedules` | `{ <key> = { cron, timezone, mode, loop, page_size } }`: more schedules for the table. Each renders a trigger DAG `<source_id>__<name>__<key>` that starts the main DAG with conf `{ mode, loop, page_size }` (`loop` when anything loops, `page_size` when set); the main DAG's `max_active_runs = 1` queues the triggered run behind an active one |
| `keys_of` | Makes this a keys pipeline (hard deletes, silver design S13): `keys_of = module.<pipeline>`, the table whose deleted rows it finds. `data_source`, `bronze` and `silver` are derived from the target and rejected beside it. Its bronze is a `full` landing of only the target's key columns (its `table`, `schema`, `where`, `backend`, `primary_key`; no cursor) on the target's data source; its silver is the [keys form](../docs/silver/configuration.md#the-keys-form-deletes_of) over the target's key columns, tombstoning keys missing from the snapshot; its silver task runs in the target's silver pool. The target must be a standard db ingestion (no `query`, no integer cursor) with shared-job `scd2` silver. `schedule` and `extra_schedules` take mode `full` only, with no `page_size`, `windows` or `loop` |
| `dag` | Null (the generated YAML), or `{ custom = "<path to a .py file>" }`: your own DAG file, uploaded as `<dag_prefix>/<source_id>__<name>.py` instead, with the pipeline's spec beside it as `<source_id>__<name>.json` for `lake_airflow.pipeline_tasks` ([docs/orchestration/airflow.md](../docs/orchestration/airflow.md#a-custom-dag)). Its DAG id must be `<source_id>__<name>`. Not with `extra_schedules` |
| `dag_bucket`, `dag_prefix`, `airflow`, `tags` | Overrides of the data source's defaults (`tags` and `airflow.tags` merge) |

Outputs: `bronze_config` (the rendered bronze config of a standard pipeline, db also
`parallel_bronze_config` under `<source_id>__<name>_parallel`), `silver_config`, `silver_table`,
`silver_job` (a custom job), `keys_target` (what a keys pipeline derives from this one), `schedule`, `extra_schedules`, `dag_ids`, `dag_yaml` (null with `dag.custom`),
`dag_key`, `dag_s3_uri`, `dag_spec` (the spec, JSON), `dag_spec_key`, `dag_spec_s3_uri`, `dag_custom` (the
custom DAG file's content), `dag_bucket`,
`dag_prefix`, `airflow`, `tags` and `airflow_policy_json` (the pipeline's own: its custom function or Glue
job; null when it has neither). Validate the rendered documents before apply: `bronze_config`,
`parallel_bronze_config`, `silver_config` and `dag_yaml` are outputs.

The bronze config of a standard pipeline is built by the module: the data source's `client` or
`connection`, a one-entry `resources` / `tables` list, `pipeline_name = <source_id>__<name>`, `dataset_name`
the `source_id` and `bucket_url` the lake's bronze root. It travels inline in each event the DAG sends: the
shared function carries no config.

### One file per data source

Keep a data source and its pipelines in one `.tf` file (`shopfront.tf`, `inventory.tf`), so a reader
finds a source's ingestion, silver tables and schedules in one place; each pipeline is one block. Do not
load config from JSON or YAML files: the module blocks are the source of truth.

What differs between environments is an ordinary Terraform variable used inside the block
(`base_url = var.shopfront_base_url`), set in each environment's `env/<env>.tfvars`. Secrets
are never values: they are `{ secret_id, key }` references, resolved at run time.

**Validation.** Every rule on `bronze`, `silver`, `keys_of`, `schedule`, `extra_schedules` and the data
source's inputs is a variable validation: a wrong input fails `plan` with that one error, naming the input,
and nothing that reads it is evaluated (a `.tftest.hcl` names the variable in `expect_failures`). Terraform
checks shape only: `config.py` judges the rendered `bronze_config` and `silver_config` outputs (`tf:configs`
does it for the examples; the function's `{"mode": "validate"}` does it for a db source against the
database). Uniqueness of `<source_id>__<name>` is caught by AWS and Airflow name collisions at apply or
DagBag time: no cross-module validation exists.

### Several data sources, one platform

The root has one `lakehouse_platform`, a `data_source` block per access path and a `pipeline` block per
table, all taking `lake = module.platform` (through their data source). The same files serve every
environment; `env/<env>.tfvars` and `env/<env>.s3.tfbackend` choose which one a run is for
([docs/terraform.md](../docs/terraform.md#environments-and-state)):

```
terraform/
  versions.tf, providers.tf, backend.tf, variables.tf
  platform.tf          module "platform" (lakehouse_platform)
  shopfront.tf         module "shopfront" (data_source, kind api) and its pipelines
  inventory.tf         module "inventory" (data_source, kind db) and its pipelines
  outputs.tf           configs, silver_configs, dags, pools, airflow_policies
  env/
    dev.tfvars, dev.s3.tfbackend
    prod.tfvars, prod.s3.tfbackend
```

Data sources share only the platform: the bucket, the ECR repositories, the Glue database and the
shared silver job. Each has its own function(s), concurrency budget and Airflow pool; each pipeline has
its own dlt state, DAG file and silver table.

### The DAGs (dag-factory 1.1.0)

A pipeline's DAG file `<dag_prefix>/<source_id>__<name>.yaml` holds its main DAG `<source_id>__<name>`
and one trigger DAG per extra schedule. Every DAG has `catchup: false` and `max_active_runs: 1`, and is
tagged `source:<source_id>`, `source_system:<name>`, `kind:<kind>`, `bronze:standard|custom` plus
`airflow.tags`. The main DAG runs on `schedule` (none: manual runs only) and has the params `run_date`
(every templated field uses `params.run_date or dag_run.run_after.strftime('%Y-%m-%d')`, the UTC date of
the run when unset), `mode` (default: the schedule's), `window_start`, `window_end`, `force_ingest`, and,
where they apply, `loop`, `page_size` and `windows`. Manual runs (backfills, ad hoc full reloads, silver
for a past `run_date`) are runs of the main DAG with these params.

1. `ingest_needed`: a `ShortCircuitOperator` calling `ingest_needed_callable(run_date, run_after, force_ingest)`
   (shipped with the Airflow scaffolding, [docs/orchestration/airflow.md](../docs/orchestration/airflow.md)). It skips only the ingest tasks (`ignore_downstream_trigger_rules: false`).
2. `ingest_route` (only when the pipeline can loop, page or window): a `BranchPythonOperator` calling
   `ingest_route_callable`, which picks one of the next tasks from the run's params.
3. `ingest`: `LambdaInvokeFunctionOperator` on the shared function (the pipeline's own for `bronze.custom.function_arn`; for `state_machine_arn`, `StepFunctionStartExecutionOperator` on it, deferred, waiting `timeout_min`, in the ingest pool)
   with `{"source_id", "mode", "window_start", "window_end", "partition_date", "config"}` (a read timeout a
   minute past the function timeout, no botocore retries). `ingest_loop`: a deferrable
   `StepFunctionStartExecutionOperator` on the drain loop with `{"event": {...}}`. db: `ingest_snapshot`
   (paged snapshot, `{"source_id", "table", "page_size", "partition_date", "config"}`) and `ingest_windows`
   (windowed backfill, `windows` instead of `page_size`), both with the `_parallel` config. Every ingest task
   runs in the data source's pool.
4. `silver__<name>`: one deferrable `GlueJobOperator`, `trigger_rule: none_failed`. `script_args`:
   `--pipeline_config` (base64), `--mode`, `--partition_date`, `--bronze_root`, `--warehouse`;
   `run_job_kwargs`: `WorkerType`, `NumberOfWorkers`, `Timeout` from the config's `glue` (a custom job
   keeps its own sizing). It emits an Asset `silver.<source_id>__<name>` (URI
   `iceberg://glue_catalog/silver/<source_id>__<name>`). The task runs in the pipeline's pool `silver__<source_id>__<name>` (1 slot: one writer per silver table, S13); the `silver_pool` output carries it.

A `run_date` earlier than the date of the run's own `run_after` skips ingestion and re-runs silver for
that date's bronze (O5).

### The Airflow role

The Airflow role lives outside this repo. The data source's `airflow_policy_json` is the policy it needs
for the shared function and state machines: `lambda:InvokeFunction` on the function, `states:StartExecution`
on the drain loop and, for db, the snapshot and backfill state machines, and `states:DescribeExecution` on
their executions. A pipeline's `airflow_policy_json` covers what is its own: a custom function (or `states:StartExecution` on a custom state machine and `states:DescribeExecution` on its executions), and a custom
Glue job (`glue:StartJobRun`, `GetJobRun`, `GetJobRuns`, `GetJob`, `BatchStopJobRun`, what `GlueJobOperator`
calls). The lake's shared silver job is the platform's to grant: `lakehouse_platform`'s
`platform_airflow_policy_json` (with the maintenance job). The parallel function is never in a policy:
only its state machines invoke it.

## What a data source encodes

A data source is a connection plus a shared function. `data_source` passes the connection and the
lake's bronze root to its bronze component (`_internal/bronze_api` or `_internal/bronze_db`), which derives:

| From | Becomes |
|---|---|
| `lake.bronze_root` + `source_id` | S3 list/read/write/delete on `<bronze_root>/<source_id>/` (data, `_dlt_loads`, `_dlt_pipeline_state`, db `_manifests`) |
| api: `lake.bronze_root` | the same on `<bronze_root>/_quarantine/<source_id>__*/`: one quarantine folder per pipeline |
| `{"secret_id": ...}` under `client.auth` / `client.headers` (api) or `connection` (db) | `secretsmanager:GetSecretValue` on those secrets; add nested ones with `extra_secret_ids` |
| `connection.port` (db) | the security group's egress to the database |

The output `grants` shows what was derived. The S3 action set is a first guess: confirm it on the first
real-S3 run. The function has no config: each event carries its pipeline's, so `loop = true` is checked
per pipeline (api: `sorted_ascending`), and a db pipeline's table is validated by the function itself.

**Roles are off by default**: every `create_*_role` is `false`, so with no role input `plan`
fails asking for an ARN (the IAM repo owns the roles and their policies, as docs/deployment.md
explains; the examples set `create_*_role = true` to apply on their own). Roles are created
or brought in, like the platform's components: `create_function_role`
or `existing_function_role_arn`, and `create_state_machine_role` or
`existing_state_machine_role_arn` (one role for all the data source's state machines), exactly
one of each pair (neither when the data source has no `client` or `connection`). A db data source's main and parallel functions share the one function role.
The bronze components own both roles, through two building blocks that create the role or
pass the ARN through (`_internal/lambda_function`: the function role; `_internal/states_role`:
the states role); the state machines take the ARN (`_internal/drain_loop` creates no role). A role the module did not create gets nothing attached: the `function_role_policy_json` and `state_machine_role_policy_json` outputs (with `function_role_managed_policy_arns` and the trust principals) are then
what it must allow, `grants` listing what the first is derived from ([docs/deployment.md](../docs/deployment.md#permissions-an-existing-role-must-have)).

Defaults (`function` attributes): 900 s timeout (`timeout_s`; 60 to 900, and
more than `safety_margin_s` + 60), `SAFETY_MARGIN_S` 120
(`safety_margin_s`), memory 1536 MB api / 1024 MB db (`memory_mb`),
2048 MB of `/tmp` (`ephemeral_storage_mb`), `LOG_LEVEL` `INFO`
(`log_level`), 30 days of logs (`log_retention_days`); api `architecture` `arm64`. Reserved
concurrency is `max_concurrency` (1). Lambda allows 4 KB of environment variables in total, which now
holds only `SAFETY_MARGIN_S`, `LOG_LEVEL` and `extra_environment`. Fixed by the modules: container image,
Lambda's own async retries off (a failed run lands nothing and holds the
cursor; the next run retries), `Errors` alarm, a failure alarm on every state
machine, on api data sources a `BrokenPageError` log-metric alarm, and on each db pipeline with
standard ingestion an alarm per `bronze_db` EMF error metric of its table (names in
[docs/deployment.md](../docs/deployment.md#alarms)). db functions are x86_64 in a VPC; their subnets need a
path to S3 and Secrets Manager (VPC endpoints or NAT).

**Names**: the function is `bronze-api-<source_id>` or `bronze-db-<source_id>` (underscores
as dashes) unless `function.function_name` is set. The rest is named from it: the roles
`<function_name>-function` and `-states` (one of each per data source), the drain loop
`<function_name>-loop`, and on db the parallel function `<function_name>-parallel` with its
state machines `<function_name>-parallel-snapshot` and `-parallel-backfill`.

**Network** (db, the `db` object): the function runs in `subnet_ids` of `vpc_id` with a security group of its
own (output `security_group_ids`: allow them in the database's ingress; the parallel function
has its own). Its egress is TCP
`port` (default `connection.port`) to `cidr_blocks` and/or `security_group_id` (at
least one), and HTTPS to `https_egress_cidr_blocks` (default `0.0.0.0/0`) for S3, Secrets Manager
and CloudWatch. `extra_security_group_ids` adds further groups.

**Drain loop**: a data source with a `client` or `connection` always gets a state machine
`<function_name>-loop` that re-invokes the function while its result's `cut_short` is true (the time budget stopped extraction; a run that was not is drained, whatever rows it landed), capped by
`max_loop_iterations` (48; reaching it fails the execution, which alarms). A pipeline's DAG starts it only
for a schedule with `loop = true`. Only incremental events loop: no other mode gets a time budget, so
a full or backfill run is drained after one invocation. The loop fixes `partition_date` once (the event's own, else the
UTC date the execution started) and passes it to every invocation. Start it with `{"event": <Lambda event>}`
(a custom pipeline also names its `function`). db: the parallel function has none. The definition is
`_internal/drain_loop/templates/loop.asl.json.tftpl`; `tests/orchestration/test_drain_loop.py` runs it.

**Paged snapshots** (db, `snapshot_state_machine`): the state machine is
`_internal/bronze_db/templates/db_snapshot.asl.json.tftpl` rendered with the parallel function's ARN and
`max_concurrency` (4) as its `MaxConcurrency`; `tests/db/test_db_asl.py` renders the
same template and runs it against the handler. It runs on the parallel function (each pipeline's
`_parallel` pipeline name, no reserved concurrency) and forwards the execution input's `config` into every
payload. Start an execution with
`{"source_id": "...", "table": "...", "page_size": N, "config": {...}}` and optionally `"partition_date"`;
every page lands under the plan's date. A pipeline with `schedule.page_size` does this from its DAG.

**Windowed backfills** (db, `backfill_state_machine`): `_internal/bronze_db/templates/db_backfill.asl.json.tftpl`
rendered the same way (tested the same way). A manual run of a pipeline's main DAG (`mode=backfill`
with `windows`) starts it, or start an execution with
`{"source_id": "...", "table": "...", "windows": N, "config": {...}}` and optionally `"partition_date"`;
every window lands under that one date. Like snapshots it runs on the parallel function;
`max_concurrency` bounds the load.

## Deploying

Images are built and pushed outside Terraform by `mise run docker:push`, and each example pins
its functions to the **digest** the pushed tag points at (`data "aws_ecr_image"` in
`platform.tf`; [docs/orchestration/design.md](../docs/orchestration/design.md) O18). A plan
fails at that lookup, before anything changes, when `image_tag` was never pushed.

You need Docker (with arm64 emulation to build the api image on x86, or amd64 emulation to
build the db image on Apple silicon), AWS credentials for the target account, and
`mise install` (`docker:push` installs the pinned AWS CLI on first use).

### First run

A function cannot be created before its image is in ECR, and ECR is created by the platform,
so the first apply is two-phase: the platform alone, then the image, then everything else.

`mise run deploy:bootstrap --env dev` runs all of this (`--dry-run` prints it); the steps are:

```sh
cd terraform
$EDITOR env/dev.tfvars env/dev.s3.tfbackend         # the placeholders; region is required (data residency)
mise run silver:package                             # build/silver: glue_artifacts_dir
terraform init -reconfigure -backend-config=env/dev.s3.tfbackend

# 1. The platform alone: ECR repositories, lake bucket, Glue database, role and jobs.
#    -target skips a data source's image lookup, which would fail: there is no image yet.
terraform apply -var-file=env/dev.tfvars -target=module.platform

# 2. Build and push the image (from a clean work tree: the tag names the commit).
#    -p linux/amd64 for x86_64 functions (variable architecture).
mise run docker:push --api-repo "$(terraform output -raw api_repository_url)"

# 3. Add a data source file (copy examples/api/shopfront.tf, changing the module sources to
#    ./modules/...), set its variables (image_tag, ...) in env/dev.tfvars, and apply everything.
terraform apply -var-file=env/dev.tfvars
```

Another environment is the same with its own files: `terraform init -reconfigure
-backend-config=env/prod.s3.tfbackend` and `-var-file=env/prod.tfvars`. The examples under
`examples/` are runnable on their own (their own `terraform.tfvars.example` and backend
placeholders) and are what `mise run tf:test` plans offline.

`terraform output images` then shows the `<repository>@sha256:...` the functions run.

The db example is the same with `db_repository_url` and `mise run docker:push --db-repo <db_repository_url>` (the db image
is linux/amd64 only); allow both of its `function_security_group_ids` in the database's ingress.

After the first apply, outside Terraform:

- **Secrets:** create the secrets the config references (api: `ingest/shopfront` with
  `api_token`; db: `ingest/inventory` with `host`, `username`, `password`).
- **Airflow:** create each output `pools` entry (the slots it gives), attach each `airflow_policies` entry to
  the Airflow role, and pass `dag_bucket` to `lakehouse_platform`, which uploads `src/orchestration/`
  ([docs/orchestration/airflow.md](../docs/orchestration/airflow.md)).
- **Database check** (db): before the first scheduled run, invoke the function with
  `{"mode": "validate"}` ([docs/db/preflight.md](../docs/db/preflight.md)).

### Later deploys

Changing a pipeline is editing its module block and `terraform apply`: it updates
the silver config and the DAG YAML (which carries the bronze config), and the next run uses them. Never
rename a pipeline or change a data source's `source_id` or the lake's bronze root: that restarts
it from `initial_value`.

A change to the bronze code or its dependencies is a new image: commit, push it, then apply with
its tag. A change to HCL only is `terraform apply` with the same tag.

```sh
mise run release:build --env dev     # pushes both images to dev's ECR, prints the tag
mise run deploy:apply --env dev      # (deploy:plan first); the tag defaults to the commit
```

`docker:push` builds through `docker:build` (so it regenerates `src/images/*/requirements.lock` first), logs
in to ECR, pushes `<repository>:<tag>` and prints the tag and digest:

- The default tag is `<commit date>-<short sha>` of `HEAD`, e.g. `2026-11-26-7b89afe`. With
  uncommitted changes it refuses to pick one; pass `--tag` to name such a build yourself.
- Repositories are immutable-tagged, so a tag is pushed once. A tag that is already there is
  left alone and only its digest is printed, so re-running for the same commit is harmless.
  To rebuild a commit (a different `--platform`, say), give it a new `--tag`.
- The repositories given pick the images: `--api-repo` (or `API_IMAGE_REPOSITORY`) pushes the
  api image, `--db-repo` (or `DB_IMAGE_REPOSITORY`) the db image, and both push both under the
  same tag. They are the only required input, so CI can run the same task. It needs credentials
  that can push to the repositories.

The functions only change when the digest does: re-applying with a tag that points at the same
image changes nothing, and a tag can never be moved to point elsewhere.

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
