# Design: orchestration, run dates and the lake platform

**Status:** built, not yet applied to a real account or Airflow (spikes SP1 and SP2 are open:
[../open-items.md](../open-items.md)). The operator docs ([airflow.md](airflow.md),
[../bronze-contract.md](../bronze-contract.md), [../deployment.md](../deployment.md),
[../../terraform/README.md](../../terraform/README.md)) describe what the code accepts; this
document records why.

The silver job itself is designed in [../silver/design.md](../silver/design.md).

## Requirement

Put **Terraform-managed, generated Airflow orchestration** over ingestion (bronze_api,
bronze_db) and the bronze-to-silver Glue jobs, so that adding a source is one Terraform
block. Two constraints shape everything below:

- **Operational logic stays on AWS.** Any ingestion that takes more than one Lambda
  invocation is a Step Function that can be run without Airflow.
- **Airflow decides the run date** and passes it to every component, so any pipeline run
  can be re-run for its date.

## Facts that constrain the design

| Fact | Evidence |
|---|---|
| Lambda environment variables are limited to **4 KB in total**, not adjustable. | *researched*: Lambda quotas |
| Target Airflow: **3.x**, self-managed on Kubernetes, DAG files synced from S3, AWS access through the pod's role, same account as the Lambdas and Glue. | user |
| astronomer **dag-factory 1.1.0** (7 May 2026) supports Airflow 2.9–3.2. Any operator can be named by dotted path. `+task_id` XCom references resolve only in TaskFlow (`decorator:`) tasks; operator kwargs need Jinja. | *researched*: dag-factory v1.1.0 source |
| `LambdaInvokeFunctionOperator` returns the payload to XCom as a JSON **string**; `GlueJobOperator` passes `script_args` as `Arguments` and splats `run_job_kwargs` into StartJobRun (per-run `NumberOfWorkers`, `WorkerType`, `Timeout`). | *researched*: apache-airflow-providers-amazon 9.41.0 source |
| In Airflow 3 a manually triggered run may have **no `logical_date`**; `run_after` is always set. | *researched*; the template is to be confirmed in SP2 (open) |
| af-south-1: Lambda python3.13 images, Step Functions and EventBridge Scheduler are available (Step Functions has the lower "other Regions" default quotas). af-south-1 is an opt-in region. | *researched* |
| An S3 bucket has **one** lifecycle configuration; `aws_s3_bucket_lifecycle_configuration` replaces it whole. | *researched*: Terraform AWS provider |

## Decisions

### O1. Terraform is the source of truth

A pipeline is authored once, as a Terraform module block (`pipeline`, with
`kind = "api"` or `"db"`, O8). Terraform renders every runtime document from it: the bronze config,
each table's silver config, and the DAG YAML. Each runtime still validates its own strict
JSON (`config.py` stays authoritative).

- **Bronze config:** delivered in the **`CONFIG_JSON`** environment variable, read by the
  handler before `event["config"]` and `CONFIG_URI`. Env-var only: a Terraform
  `precondition` fails `plan` when the rendered config exceeds the 4 KB limit. The S3
  config object and config bucket are removed.
- **Silver config:** base64 JSON in the DAG YAML as the Glue `--pipeline_config` argument
  ([silver S9](../silver/design.md#s9-job-arguments)).
- **Validation before apply:** the modules output every rendered document; `mise run
  tf:configs` validates them with the Python validators and loads the YAML into a
  `DagBag`. Light Terraform checks catch typos at plan time (variable validations on
  `config`, `silver` and `schedules`, O14).

### O2. Names

`source_id` and table names of every pipeline match `^[a-z][a-z0-9_]*$` with no `__`
(Terraform `validation` and the silver schema). Silver tables are `silver.<source_id>__<table>`;
mapping `-` to `_` automatically was rejected because two sources could collide.

### O3. Bronze layout: `year/month/day/mode`

The bronze path becomes:

```
<bucket_url>/<dataset_name>/<name>/year=YYYY/month=MM/day=DD/mode=<mode>/<load_id>.<file_id>.parquet
```

with `bucket_url` = `s3://<lake>/bronze` (O11). A silver run addresses one
`{table, partition_date, mode}` folder directly. No bronze data has landed anywhere yet,
so there is no migration.

### O4. The run date: `partition_date` on every mode

- Both Lambdas accept **`partition_date`** (`YYYY-MM-DD`) on **every** mode (db already
  accepts it for snapshot pages). Bronze writes `year/month/day` from it through dlt's
  `current_datetime` (the mode goes through `extra_placeholders`). Absent (console run, a
  caller's own trigger), it defaults to the UTC date when the invocation starts. Future dates are
  rejected; past dates are allowed.
- **Backfills are dated by the run date**, no longer by window start.
- Pages of a planned db snapshot keep the plan's `partition_date`, which is the plan's own
  run date, so a snapshot whose pages cross midnight stays in one folder.
- State machines pass `partition_date` unchanged to every invocation (drain-loop
  iterations, pages, windows); `plan` returns the date it was given.
- **In Airflow**, every DAG has a `run_date` param; left empty, every templated field falls
  back to the UTC date of `dag_run.run_after` (SP2 is to confirm the template); the manual
  DAG can override it. It is passed to ingestion as `partition_date` and to every Glue run as
  `--partition_date`.

A fixed date per run means a run that crosses midnight lands in one folder, and silver for
that run reads exactly that folder ([silver S4](../silver/design.md#s4-what-a-run-reads-table-mode-partition_date)).

The api event also gains **`tables`** (db already has it), so both Lambdas take the same
input contract and a DAG can run a subset of a source's endpoints.

### O5. Re-runs: ingestion only for today

A DAG's first task, `ingest_needed` (a short-circuit with a small shipped callable),
skips ingestion unless `run_date` is today (UTC). Silver tasks use
`trigger_rule: none_failed`, so a skipped ingest still runs silver against that date's
bronze. Re-running a past date therefore re-runs silver only, which is the intended use.
Re-running an incremental ingest for a past date would land today's changes under the
old date. The manual DAG has a `force_ingest` param for the rare deliberate case
(re-landing a past date's `full` snapshot). Clearing today's run re-ingests, which is
harmless.

*Considered:* detecting that a pipeline already ran (Airflow task history, reading
`_dlt_loads`). Rejected: needs state; the date rule does not.

### O6. Step Functions only for multi-invocation ingestion

A state machine wraps **ingestion only**, and only for the three shapes that need more
than one invocation, so they can run without Airflow:

1. **Drain loop** (split loading): invoke until `is_empty`, capped by `max_loop_iterations`.
   Built in the `_internal/drain_loop` building block, for every source with at least one
   incremental table (O7).
2. **Paged db snapshot:** `plan` → Map over pages → `finalize`. Exists today
   (`bronze_db/snapshot.tf`, `templates/db_snapshot.asl.json.tftpl`).
3. **Windowed db backfill:** `plan` with `plan=backfill` → Map over windows. **New**, now
   built (`bronze_db/backfill.tf`, `templates/db_backfill.asl.json.tftpl`).

Terraform creates a state machine only when the pipeline's config needs it. Single-
invocation ingestion is invoked by Airflow directly. Silver and everything after it is
orchestrated by Airflow, never by a state machine.

*Considered:* one state machine per source doing ingestion and silver (keeps all logic on
AWS, Airflow only triggers); the plan Lambda starting a state machine. Rejected: silver
belongs to Airflow; a Lambda starting an orchestrator hides failures.

### O7. Who triggers runs: Airflow only

**Airflow is the only scheduler.** The modules create no EventBridge Scheduler schedule and
no scheduler role; there is no `orchestrator` input and a schedule group has no
`expression`. A schedule group is an Airflow DAG and nothing else.

The **drain loop exists for every source with at least one incremental table** (api: a
resource with `incremental`; db: a table with a `cursor`), whatever the schedules say. A
group's `loop` flag only chooses the DAG's ingest operator: `loop = true` starts the drain
loop, otherwise the DAG invokes the Lambda once. The state machine therefore does not
appear or disappear as groups change, and the manual DAG or an operator can start it
without a looping group. db: the parallel function never drains, so it has none.

*Previously:* each pipeline had `orchestrator = "airflow" | "aws"`. With `aws` every group
became an EventBridge schedule (its `expression`) on the function or the drain loop, and
no DAG was rendered; with `airflow` no schedule was created, so two orchestrators never ran
one source. The drain loop existed only when a group had `loop = true`, which tied a
bronze resource to the schedules.

*Why dropped:* `orchestrator = "aws"` gave **ingestion only**: no silver and no manual
DAG. That narrow mode doubled the scheduling surface (two trigger paths, a scheduler role,
schedule ARNs as outputs, an `expression` beside every `schedule`) and made a bronze
resource, the drain loop, depend on how the source was scheduled.
*Consequence:* a source can no longer run on a schedule without Airflow. Without Airflow
the function and the drain loop still exist and can be invoked or started by hand or by a
caller's own trigger outside these modules.

### O8. DAGs

Generated as **dag-factory 1.1.0 YAML** by the Terraform module `pipeline` (for either
kind; the YAML comes from its `_internal/dags` component). For each source:

- One **scheduled DAG per schedule group** (a mode, a schedule and its tables, declared in
  the module's `schedules`), `<src>__<group>`, e.g. `<src>__incremental`,
  `<src>__daily_full`. A mixed source (incremental orders, daily-full countries) gets both;
  each passes `tables` to select its own.
- A **`<src>__manual`** DAG for any source with incremental tables: params `mode`,
  `window_start`/`window_end`, `tables`, `run_date`, `force_ingest` (and `windows` with a
  windowed-backfill state machine), for backfills and ad hoc full reloads.

Every DAG:

1. `ingest_needed` (O5)
2. `ingest`: `LambdaInvokeFunctionOperator`, or a deferrable
   `StepFunctionStartExecutionOperator` that waits for the execution (O6). The manual DAG with
   a windowed-backfill state machine has both (`ingest`, `ingest_windows`), and an
   `ingest_route` branch picks one.
3. One static **`GlueJobOperator` per silver table**, in parallel (the shared job, or the
   table's custom job), `trigger_rule: none_failed`, in a per-source **pool of size 1**,
   sizing in `run_job_kwargs`. The table list is known when Terraform renders the DAG, so
   no `expand` and no XCom.
4. Each Glue task emits an **Airflow 3 Asset** for its silver table, so downstream (gold)
   DAGs can trigger on data.

Stock provider operators only. A weekly maintenance DAG runs `iceberg_maintenance` for
`silver` ([silver S11](../silver/design.md#s11-maintenance)).

### O9. Pivots kept on record

If DAGs ever need data from the bronze result (load ids, partitions), two shapes were
designed and set aside:

- **TaskFlow helpers** (the first choice): a shipped module of callables
  (`invoke_bronze` with the drain loop, `plan_snapshot` returning pages for `expand`,
  `finalize_snapshot`), so `+task_id` references work in dag-factory and the helpers are
  unit-testable without Airflow.
- **Provider operators wired with Jinja** (`xcom_pull` + `fromjson` in templated fields).

### O10. Delivery to Airflow

- Each pipeline module writes `dags/<src>.yaml` to a bucket and prefix you pass in (your
  S3 sync picks it up) and also outputs the rendered YAML.
- The repo scaffolds `deploy/airflow/` with one loader `.py` (`load_yaml_dags`), a `defaults.yml`
  (owner, retries; Terraform names the pools) and the `ingest_needed` and `ingest_route`
  callables (`lake_airflow.py`); you deploy those once.
- Terraform outputs an **IAM policy document** for the Airflow role, which lives outside
  this repo: `lambda:InvokeFunction` on the pipeline Lambdas, `states:StartExecution` /
  `DescribeExecution` on its state machines, `glue:StartJobRun` / `GetJobRun` /
  `GetJobRuns` / `GetJob` / `BatchStopJobRun` on its jobs.

### O11. `lake_platform`: every component optional

`bronze_platform` becomes **`lake_platform`**, instantiated **once per environment**; the
pipeline modules take its outputs. Every component is either created or brought in:

- An explicit **`create_<x>` flag** plus an **`existing_<x>_name`/`_arn`** variable, with
  a `validation` requiring exactly one (create = true and no name, or create = false and a
  name). Created resources are named from a module-level `name_prefix`. Outputs are the
  same either way.

| Component | Create or bring | Notes |
|---|---|---|
| Lake bucket | either | Prefixes are variables: `bronze_prefix`, `silver_prefix`, `artifacts_prefix` |
| ECR repositories (api, db) | either | |
| Glue database `silver` | either | |
| Glue role (silver and maintenance jobs; one by default, separable) | either | |
| Shared silver Glue job, maintenance Glue job, maintenance DAG | create only, each can be turned off | They exist to run this repo's code |
| Uploads to `artifacts/` (job scripts, `silver_glue` zip) | always, when their job is on | |

The pipeline modules accept existing **Lambda execution roles** and **state machine
roles** the same way. Nothing for gold is created: no `gold/` prefix, no gold lifecycle
rules, no gold database or permissions.

**Existing roles are assumed sufficient.** The module attaches nothing to a role it did
not create and outputs no policy for it; the permissions each role needs are documented
in the operator docs. Roles the module creates get exactly what they need. An optional
`kms_key_arn` adds `kms:Decrypt`/`kms:GenerateDataKey` to created roles and a Glue
security configuration that uses the key.

### O12. Bucket lifecycle rules

**Only on a bucket the module creates.** On an existing bucket the module touches no
lifecycle, versioning or encryption settings (a lifecycle configuration is replaced
whole, which would delete other teams' rules); the required rules are documented and
also output as data to merge wherever that bucket's lifecycle is managed.

| Prefix | Rule |
|---|---|
| `bronze/` | Transition to Intelligent-Tiering after 30 days. **Never expire**: bronze is the replayable source of truth. |
| `silver/` (and any other Iceberg prefix, including gold's) | **No expiration and no transition rules.** Iceberg owns these files; deleting or archiving data or metadata files corrupts tables. Only abort incomplete multipart uploads and expire noncurrent versions (objects Iceberg already deleted; versioning is bucket-wide). Retention is done by `expire_snapshots` / `remove_orphan_files` ([silver S11](../silver/design.md#s11-maintenance)). |
| `artifacts/` | Versioning on; expire noncurrent versions (keeps a rollback window for a bad deploy) |

The `silver/` rule is also written as a comment in the module, next to the lifecycle
resource.

### O13. Alarms

The existing Lambda alarms stay. Each state machine gets a failure alarm, because state
machines run without Airflow too. Glue jobs get no CloudWatch alarms: they only run from
Airflow, which owns failure notification.

### O14. HCL in the module block is the only config input (supersedes `config_dir`)

A source's bronze config, silver configs and schedule groups are the `pipeline` module's
`config`, `silver` and `schedules` variables, written inline in HCL in its module block. The
module reads no files. Convention: one `.tf` file per source, holding only its module block.
What differs per environment is an ordinary Terraform variable used inside the block; secrets
are `{secret_id, key}` references.

**Superseded (2026-12-03): `config_dir`.** The module used to also read a folder per source
(`bronze.yaml`, `schedules.yaml`, `tables/<table>/{bronze,silver}.yaml`) and merge the
variables over it, top-level keys for `config` and per attribute for `silver` / `schedules`.
It was removed because:

- **Two sources of truth.** A developer could configure a source in the block, in the folder
  or in both, and the repo's sample JSON (then `config/examples/`, read by the Terraform
  examples) looked like a third. Which file wins had to be learnt.
- **The merge caused drift.** `config` replaced top-level keys whole, so overriding
  `client.base_url` per environment meant copying `client.auth` and the paginator into HCL,
  where they could drift from the folder. Test fixtures copied the samples by hand and drifted
  too.
- **It forced preconditions.** A validation cannot read a local derived from its own
  variable (a cycle), so the merged inputs were checked by preconditions on one
  `terraform_data.inputs`, with placeholder config and gated `silver` / `schedules` so a
  broken input failed in one place.

Its benefits did not need it: HCL takes comments as YAML does, and a source's tables read
best together, in one block, rather than one folder per table.

What replaced it:

- `config` is a required variable; `_internal/config_dir`, its fixtures and the walkthrough
  example built on it are gone. `terraform/examples/api` and `db` write their sources in HCL.
- **Checks are variable validations.** Each rule is a `validation` on the variable it is about,
  written over that variable (not its normalised local); cross-checks read the other
  variables' locals (the `silver` and `schedules` checks read the table names derived from
  `config`). Measured on Terraform 1.17: a failing validation is the only error reported and
  nothing downstream of the variable is evaluated, so no placeholders or gating are needed.
- **The sample JSON is test data**, under `tests/fixtures/configs/`. The JSON Schemas that
  mirrored `config.py` (`config/schemas/`, `config:validate`) are gone: no developer writes a
  JSON config, and `tf:configs` validates the rendered configs with `config.py` itself. The
  Step Functions sample copies are gone too: `tests/db/test_db_asl.py` runs the module's
  templates.

The module stays one per source, for the reasons that held before: a source's tables share one
function (reserved concurrency 1 and the drain loop), one dlt state (`pipeline_name`,
`dataset_name`, `bucket_url`), schedule groups that span tables, one DAG file, one
`<src>__manual` DAG and one pool.

### O15. Two public modules: `lake_platform` and `pipeline`

`terraform/modules/` exposes `lake_platform` (once per environment) and `pipeline` (once per
source, `kind = "api" | "db"`). Everything else lives in `_internal/`: components (one concern
of a source: bronze Lambda side, silver, DAGs) and building blocks (one AWS resource family
with this repo's defaults: `lambda_function`, `drain_loop`, `states_role`, `glue_job`).
Internal modules are not an interface: they change shape freely and are promoted to public
only when a real outside caller appears. The db snapshot and backfill state machines stay
templates until a second caller needs them as blocks.

*Rejected names for the bronze function block:* `bronze_source_*`, `bronze_function`. Both
read as public source modules and hid that the block is one Lambda; `lambda_function` says
what it builds. Earlier names `pipeline_api`, `pipeline_db`, `pipeline_dags` and
`pipeline_config_dir` made the kind a module choice and exposed internals; `kind` is now an
input of one module. IAM roles follow one rule: no module creates a role unless its
`create_*_role` input is true.

## Build order

1. Python 3.13 across the repo
2. Bronze contract change (O3, O4, api `tables`)
3. `CONFIG_JSON` (O1)
4. `silver_glue` ([silver design](../silver/design.md)), then SP1
5. Maintenance job
6. Terraform: `lake_platform`, the windowed-backfill state machine, the pipeline module
   (first built as `pipeline_api` / `pipeline_db`, now the single `pipeline`, O15)
7. Airflow scaffolding, SP2

## Spikes

| # | Question | Settles |
|---|---|---|
| SP1 | Glue 6.0 in af-south-1, Iceberg MERGE, `IS NULL` partition pruning | see [silver design](../silver/design.md#spikes) |
| SP2 | On Airflow 3 with dag-factory 1.1.0: the `run_after` template for `run_date` in a param default and in templated operator fields, for scheduled and manual runs; `none_failed` behind a skipped short-circuit; Asset emission from a generated `GlueJobOperator` | O4, O5, O8. Runbook: [open-items.md](../open-items.md#sp2-airflow-3) |
