# How the Terraform fits together

A short orientation to `terraform/`: what each module is for, what one source turns into,
and how a change gets from a file to a running pipeline. For every input and output, see
[terraform/README.md](../terraform/README.md). For the reasons behind the design, see
[orchestration/design.md](orchestration/design.md). For worked examples to open file by
file, see [terraform/examples/api/](../terraform/examples/api/platform.tf) (a REST API source)
and [terraform/examples/db/](../terraform/examples/db/platform.tf) (a Postgres source); the
comment at the top of each `platform.tf` gives the reading order.

## The one idea

**Terraform is the source of truth for every pipeline.** You describe a source once, in one
`pipeline` module block written in HCL: its bronze config, a silver config per table, and when
the tables run. There are no config files to keep beside it. Terraform then:

1. creates the AWS resources (Lambda, IAM, state machines, Glue jobs, alarms), and
2. **renders the documents the runtimes read**:

| Document | Rendered from | Delivered as | Read by |
|---|---|---|---|
| Bronze config | the block's `config` | The Lambda's `CONFIG_JSON` env var | `bronze_api` / `bronze_db` `config.py` |
| Silver config, one per table | the block's `silver` | Base64 in the DAG, passed as the Glue `--pipeline_config` argument | `silver_glue` |
| DAGs | the block's `schedules` | `dags/<source_id>.yaml` in your DAG bucket | dag-factory in Airflow |

Nothing is configured by hand in AWS or Airflow, apart from the handful of one-off steps in
[After apply](#after-apply-outside-terraform). To change a pipeline, edit its module block and
run `terraform apply`.

The JSON configs under `tests/fixtures/configs/` are **test data** for the Python and Terraform
tests, not deployment config: nothing deployed reads them.

## The modules, in layers

```
an environment root (e.g. terraform/examples/api/)
│
├── lake_platform          once per environment: what every source shares
│     └── _internal/glue_job                     building block: one Glue job from the lake's defaults
│
├── pipeline               once per source: everything for that source (kind = "api" | "db")
│     ├── _internal/bronze_api or _internal/bronze_db   the Lambda side, picked by kind (functions, IAM, loops, alarms)
│     │     ├── _internal/lambda_function        building block: one Lambda function, its logs, alarm, optional role
│     │     ├── _internal/drain_loop             building block: one function's drain-loop state machine
│     │     └── _internal/states_role            building block: the source's Step Functions role, created or brought in
│     ├── _internal/silver                       component: silver configs, the custom Glue job, table -> job name
│     │     └── _internal/glue_job               the custom silver job, built like the shared one
│     └── _internal/dags                         component: DAG YAML, Airflow policy (from ARNs and job names)
```

You only ever write `lake_platform` and `pipeline` blocks. The rest is internal: components
(one concern of a source) and building blocks (one AWS resource family with this repo's
defaults).

### `lake_platform`: once per environment

| Creates | Used for |
|---|---|
| Lake bucket with `bronze/`, `silver/`, `artifacts/` prefixes (plus lifecycle rules) | Bronze Parquet, the Iceberg warehouse, Glue code |
| Two ECR repositories (api image, db image) | The Lambda container images |
| Glue database `silver`, a Glue role | The silver Iceberg tables |
| Shared silver Glue job, Iceberg maintenance Glue job | Run every table's silver config; weekly compaction and snapshot expiry |
| The weekly `iceberg_maintenance` DAG | Runs the maintenance job |

Each component can be **created** (`create_x`) or **brought in** (`existing_x_name`), for
accounts that already have a bucket. **IAM roles are off by default**: every `create_*_role`
is `false`, so each role is brought in (`existing_*_role_arn`, owned by the IAM repo along
with its policies) unless you set `create_*_role = true`, as the examples do to apply on
their own. [deployment.md](deployment.md#who-owns-which-policy) lists the grants per role.

A source takes the platform as `lake = module.platform`. Besides the bucket roots and role
ARNs, that `lake` object carries what every Glue job shares: `glue_job_defaults` (Glue 6.0,
G.1X × 2 workers, a Python 3 `glueetl` job) and `common_arguments` (`silver_glue.zip`,
Iceberg, `--conf`, `--warehouse`, logging). The building block `_internal/glue_job` makes
one job from them plus its caller's arguments, which override shared ones by key: the
shared silver job adds `--bronze_root`, the maintenance job `--database`, and a pipeline's
custom silver job `--bronze_root` and its `custom_job.arguments`. A Glue version bump or a
new shared argument is made once, in `lake_platform`, and reaches all three.

### `pipeline`: once per source

One block is one source. `kind` says what the source is: `"api"` (a REST API, run by the
bronze_api image) or `"db"` (a relational database, bronze_db). Settings both kinds share sit
at the top level, the function's in a `function` object (`image_uri`, `memory_mb`, ...); what
only one kind takes sits in an `api` object (optional) or a `db` object (required for a
database: its VPC, subnets and network rules). On apply it creates:

- **A Lambda function** (`bronze-api-<source_id>` / `bronze-db-<source_id>`) running the
  shared image, with its config in `CONFIG_JSON`. Reserved concurrency is 1, so two runs of
  one source never overlap.
- **An IAM role** (only with `create_function_role = true`; otherwise yours is passed in) derived from the config: S3 on `bronze/<source_id>/` only, and Secrets
  Manager on exactly the secrets the config references. With
  `create_state_machine_role = true`, one Step Functions role for all the source's state
  machines, allowed to invoke its functions.
- **A drain-loop state machine**, if the source has an incremental table. It re-invokes the
  Lambda until an incremental run has caught up (one run is capped at 15 minutes). A DAG
  starts it only for a schedule group with `loop: true`.
- **Alarms**: Lambda errors and state machine failures; for an API source, broken pages too.
- **db only** (from the `db` object):
  - The function runs in your VPC, with its own security group.
  - Optionally a **parallel function**, for paged snapshots and parallel backfill windows,
    under the same function role.
- **Silver configs and DAGs**, rendered and written to the DAG bucket. The output
  `airflow_policy_json` is the IAM policy the Airflow role needs for this source's resources.

### `data_source` and `pipeline`: the api example

The api example ([terraform/examples/api/shopfront.tf](../terraform/examples/api/shopfront.tf))
is written in the per-table model, which replaces `legacy_pipeline` (the db example still uses
it until it is migrated). Two modules, both written by you:

- **`data_source`**, once per access path to a source system (`kind = "api"`): its `client`
  (base URL, auth), the shared bronze function (`bronze-api-<source_id>`), the drain-loop
  state machine, the roles and alarms, and the Airflow pool `ingest__<source_id>` sized by
  `max_concurrency`. It reads no table: a table is a pipeline.
- **`pipeline`**, once per table (`data_source = module.<source_id>`, `name = "<table>"`): one
  `bronze.standard` entry (the keys of a single `resources` entry, without `name`), an optional
  `silver` (`config`, or `custom` for its own Glue job), and its own `schedule`. It renders the
  table's bronze config, which its DAG sends inline in the event (the function carries no
  `CONFIG_JSON`), its silver config and its DAG file `dags/<source_id>__<table>.yaml`.
  Instead of `bronze.standard`, `bronze.custom = { function_arn, timeout_s, config }` points
  the table at a Lambda function you build and deploy, for authentication or pagination the
  shared function cannot handle; it must land exactly what the shared function would
  ([bronze-contract.md](bronze-contract.md#custom-ingestion)). The `orders_export` pipeline
  in the example shows one; a data source without a `client` serves only such pipelines.

Each pipeline has its own dlt pipeline name, `<source_id>__<name>`: derived, never
configurable. dlt keeps a cursor under that name, so **per-table names start every cursor
fresh** from `initial_value`, as does renaming or recreating a pipeline. The example outputs
`pools` (name to slots, created by hand in Airflow) and `airflow_policies` (name to IAM policy
JSON) for the operators who own Airflow.

## Why a module per source, not per table

A source's tables share one function, one dlt state (`pipeline_name`), one drain loop, one
DAG file, one manual DAG and one Airflow pool. So the **module** stays per source.

The **file** is per source too: one `.tf` file holding only the source's module block, so its
ingestion, silver tables and schedules are read in one place. Tables are entries in
`config.resources` (api) or `config.tables` (db), keyed by `name`; `silver` and the schedule
groups refer to them by that name. Details:
[terraform/README.md](../terraform/README.md#one-source-per-file).

## Names come from `source_id`

Pick `source_id` once (`^[a-z][a-z0-9_]*$`, no `__`). Everything else is named from it:

| Thing | Name |
|---|---|
| Bronze path | `s3://<lake>/bronze/<source_id>/<table>/year=/month=/day=/mode=/` |
| Silver table | `silver.<source_id>__<table>` |
| DAGs | `<source_id>__<group>` per schedule group, plus `<source_id>__manual`; per-table pipelines: `<source_id>__<table>` |
| DAG file | `dags/<source_id>.yaml`; per-table pipelines: `dags/<source_id>__<table>.yaml` |
| Airflow pool | `silver__<source_id>` (1 slot: a source's silver jobs run one at a time); per-table data sources: `ingest__<source_id>` (`max_concurrency` slots) |
| dlt pipeline name | `<source_id>__<table>` for a pipeline (derived) |
| Lambda | `bronze-api-<source_id>` / `bronze-db-<source_id>` (underscores become dashes) |

**Never change `pipeline_name`, `dataset_name` (= `source_id`) or the bucket of a running
source.** dlt keys its cursor state on them, so a change silently restarts the source from
`initial_value`.

## What a DAG does

Each schedule group becomes one DAG, on its cron:

1. **`ingest_needed`** skips ingestion for a past `run_date`, so a re-run of an old date only
   re-runs silver.
2. **`ingest`** invokes the Lambda. For a group with `loop: true`, it starts the drain-loop
   state machine and waits for it.
3. **`silver__<table>`** runs one Glue job per table, reading that run's bronze partition.
   Each publishes an Airflow Asset that downstream (gold) DAGs can trigger on.

The `__manual` DAG takes parameters (`mode`, window, tables, `run_date`) for backfills,
ad-hoc full reloads and re-runs.

Airflow is the only scheduler: nothing else runs a source on a schedule
([orchestration O7](orchestration/design.md#o7-who-triggers-runs-airflow-only)).

## Environments and state

One **root folder** with its own state and `terraform.tfvars` is one environment. A source's
module block is the same in every environment: what differs is a Terraform variable used in the
block (`base_url = var.shopfront_base_url`) or a secret (for example a database host).

## Deploying

The first apply has two phases, because a Lambda needs its image in ECR and ECR is created by
the platform:

1. `terraform apply -target=module.platform`
2. Build and push the images (`mise run docker:build`, `--db` for the db image).
3. `terraform apply` with the image tags.

The full commands are in [terraform/README.md](../terraform/README.md#deploying-an-example).
Images are immutable-tagged, so every build needs a new tag. Later changes are just
`terraform apply`.

### After apply: outside Terraform

- Create the secrets the configs reference.
- Allow each db function's security group in its database's ingress.
- In Airflow:
  - Deploy `deploy/airflow/` once ([orchestration/airflow.md](orchestration/airflow.md)).
  - Create each output `pools` entry (legacy sources: 1 slot; data sources: the slots the output gives).
  - Attach each `airflow_policy_json` (api example: each `airflow_policies` entry) to the Airflow role.
- Run a new database source once with `{"mode": "validate"}`.

## Day-to-day changes

| Change | What to do |
|---|---|
| Add a table (per-table model) | Add a `pipeline` block for it (bronze, silver, schedule); apply |
| Add a table (legacy source) | In the source's module block: add an entry to `config.resources` / `config.tables`, its `silver` entry, and name it in a `schedules` group; apply |
| Change when something runs | Edit the group in `schedules`; apply |
| Change silver columns | Edit the table's `silver` entry; apply. The next silver run uses it ([silver/configuration.md](silver/configuration.md) covers schema evolution) |
| Add a source | Add a `<source_id>.tf` file with its module block; apply; then do the [after-apply](#after-apply-outside-terraform) steps for it |
| Reset a source's cursor | Use a new `pipeline_name` ([deployment.md](deployment.md#operations)); never delete bronze objects |
| New code version | Build and push an image with a new tag; apply with that tag |

## Checking without AWS

None of these need AWS credentials:

```sh
mise run tf            # everything below
mise run tf:test       # plans every module and example against a mocked AWS provider, with assertions
mise run tf:configs    # renders each example, validates configs with the real config.py,
                       # and loads the DAG YAML into a local Airflow DagBag
mise run tf:lint       # tflint
```

A key the module rejects, a schedule naming a table that doesn't exist, or a silver config
`config.py` would reject all fail here, before any `apply`.

## Where to read more

| Question | Document |
|---|---|
| Every module input and output | [terraform/README.md](../terraform/README.md) |
| What the bronze config keys mean | [api/configuration.md](api/configuration.md), [db/configuration.md](db/configuration.md) |
| What the silver config keys mean | [silver/configuration.md](silver/configuration.md) |
| Function sizing, alarms, operations | [deployment.md](deployment.md) |
| Airflow side: params, re-runs, pools | [orchestration/airflow.md](orchestration/airflow.md) |
| Why it is designed this way | [orchestration/design.md](orchestration/design.md) (O1 to O15) |
| What has not been proven on real AWS yet | [open-items.md](open-items.md) |
