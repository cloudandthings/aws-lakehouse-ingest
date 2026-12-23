# Design: orchestration, run dates and the lakehouse platform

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

**Superseded in part by [O16](#o16-one-pipeline-per-table-grouped-by-data-source)**: a pipeline
is one table, and its bronze config travels inline in the event, not in `CONFIG_JSON`.

A pipeline is authored once, as a Terraform module block (`pipeline`, with
`kind = "api"` or `"db"`, O8). Terraform renders every runtime document from it: the bronze config,
each table's silver config, and the DAG YAML. Each runtime still validates its own strict
JSON (`config.py` stays authoritative).

- **Bronze config** (*superseded by O16*: each run's DAG now sends the pipeline's config inline
  in the event's `config`, and Terraform sets no `CONFIG_JSON`): was delivered in the
  **`CONFIG_JSON`** environment variable, read by the handler before `event["config"]` and
  `CONFIG_URI`, with a Terraform `precondition` on its 4 KB limit. The S3 config object and
  config bucket removed then stay removed.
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

### O5. Re-runs: ingestion only for the run's own date

A DAG's first task, `ingest_needed` (a short-circuit with a small shipped callable),
skips ingestion only when `run_date` is earlier than the run's own date: the date of
`dag_run.run_after`, passed to the callable as `run_after`. A run that takes the default
`run_date` (the date of `run_after`, O4) therefore always ingests, even when it is queued,
retried or cleared after midnight UTC. Silver tasks use `trigger_rule: none_failed`, so a
skipped ingest still runs silver against that date's bronze. Asking for a past date
therefore re-runs silver only, which is the intended use. Re-running an incremental
ingest for a past date would land today's changes under the old date. The manual DAG
has a `force_ingest` param for the rare deliberate case (re-landing a past date's `full`
snapshot). Clearing a run re-ingests under its own date, which is harmless: bronze is
append only and silver deduplicates.

*Considered:* detecting that a pipeline already ran (Airflow task history, reading
`_dlt_loads`). Rejected: needs state; the date rule does not. Comparing `run_date` with
the current UTC date (the first version). Rejected: a run scheduled at 23:59 that starts
or retries after midnight skipped ingest and still succeeded, so a day landed nothing
without failing (readiness review).

### O6. Step Functions only for multi-invocation ingestion

A state machine wraps **ingestion only**, and only for the three shapes that need more
than one invocation, so they can run without Airflow:

1. **Drain loop** (split loading): invoke until a run is **drained** (`cut_short` false: the
   time budget did not stop it), capped by `max_loop_iterations`. Built in the
   `_internal/drain_loop` building block, for every source with at least one incremental
   table (O7). Row counts do not decide: a `lag` window (bronze_db) and an API's inclusive
   `since` (bronze_api, `primary_key=()`) re-land rows on every run, so a loop that waited for
   an empty run never ended and failed at `MaxIterationsReached`, landing duplicates on every
   pass (readiness review B3). `time_limited` alone does not decide either: it says a budget
   applied, not that it ran out. *Considered:* cursor progress (stop when the cursor did not
   move). Rejected: the cursor moves on every run that lands a newer record, and a lag window
   holds the cursor still while rows keep landing; the budget is what actually leaves work
   behind. **Contract change for custom ingestion:** a custom function drained by the loop
   must return `cut_short` ([bronze-contract.md](../bronze-contract.md#custom-ingestion)). One
   written against the earlier contract (the loop read `is_empty`) has no `cut_short`: the
   `Run` state's `ResultSelector` cannot find `$.Payload.cut_short` and the execution fails
   after the first invocation (a `States.Runtime` error, *researched*; the local ASL
   interpreter does not model it).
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

**Superseded by [O16](#o16-one-pipeline-per-table-grouped-by-data-source)**: one main DAG per
pipeline with the manual params, trigger DAGs for extra schedules, the ingest pool per data
source, and a silver pool per pipeline (O16). The task chain and Asset outlets below carry over.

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
   table's custom job), `trigger_rule: none_failed`, in a **pool of size 1** (per pipeline from O16),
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

**Superseded in part by [O16](#o16-one-pipeline-per-table-grouped-by-data-source)**: one DAG file
per pipeline, `<dag_prefix>/<source_id>__<name>.yaml`, and IAM policy outputs per data source and
per pipeline.

- Each pipeline module writes `dags/<src>.yaml` to a bucket and prefix you pass in (your
  S3 sync picks it up) and also outputs the rendered YAML.
- The repo scaffolds `src/orchestration/` with one loader `.py` (`load_yaml_dags`), a `defaults.yml`
  (owner, retries; Terraform names the pools) and the `ingest_needed` and `ingest_route`
  callables (`lake_airflow.py`); `lakehouse_platform` uploads those to `dag_bucket`/`dag_prefix` with each
  release. The loader (and each custom DAG file, which Airflow parses on its own) puts its own folder on
  `sys.path`, so the prefix may be a subfolder of a shared DAG folder (the platform's real layout is unknown; this is a default to refactor).
- Terraform outputs an **IAM policy document** for the Airflow role, which lives outside
  this repo: `lambda:InvokeFunction` on the pipeline Lambdas, `states:StartExecution` /
  `DescribeExecution` on its state machines, `glue:StartJobRun` / `GetJobRun` /
  `GetJobRuns` / `GetJob` / `BatchStopJobRun` on its jobs.
- **Policy outputs for every role the repo consumes** (client-fit): `data_source` outputs
  `function_role_policy_json` and `state_machine_role_policy_json`, `lakehouse_platform` outputs
  `glue_role_policy_json` and `maintenance_role_policy_json`, each with its trust principal. A
  created role has exactly that document attached (one data block feeds both), so a test of the
  output covers the created-role path. The documents read no managed resource: the log group
  and function ARNs in them are built from the function name (`function_arn_static`), because a
  data source that reads a resource pending creation is deferred to apply, which would make
  the output unknown at plan (and every pipeline test, which takes the whole `data_source`
  object, fail with "unknown value"). Alternative: reading the resources' own `arn`, rejected
  for that reason.

### O11. `lakehouse_platform`: every component optional

`bronze_platform` becomes **`lakehouse_platform`** (named `lake_platform` until 2026-12-23), instantiated **once per environment**; the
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
security configuration that uses the key. `lakehouse_platform` outputs the key, so it reaches every
data source through `lake` and their created function roles get it too, without being listed in
`kms_key_arns` (which stays for other keys, such as a secrets key).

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

**Superseded in part by [O16](#o16-one-pipeline-per-table-grouped-by-data-source)**: HCL in the
module blocks stays the only config input, but the blocks are one `data_source` per data source
and one `pipeline` per table, so the closing paragraph's reasons for one module per source no
longer hold.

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

### O15. Two public modules: `lakehouse_platform` and `pipeline`

**Superseded in part by [O16](#o16-one-pipeline-per-table-grouped-by-data-source)**: three
public modules, `lakehouse_platform`, `data_source` (one per data source, with the `kind`) and
`pipeline` (one per table). The `_internal/` rule and the IAM role rule stay.

`terraform/modules/` exposes `lakehouse_platform` (once per environment) and `pipeline` (once per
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

### O16. One pipeline per table, grouped by data source

**Status:** decided 2026-12-03, revised 2026-12-08 (client-fit), built: the `data_source` and `pipeline` modules, with the per-source module
(`legacy_pipeline`), schedule groups, the `<source_id>__manual` DAG, the shared silver map and custom job,
the `silver__<source_id>` pool and `CONFIG_JSON` rendering removed. O1, O8, O10, O14 and O15 are kept as history,
each with a pointer here for the part this decision replaces. Terms are the
[glossary](../glossary.md)'s: source system, data source, kind, pipeline, custom ingestion, dlt
pipeline name.

**Why the per-source module goes.** One `pipeline` block is one data source with many tables,
tied together by name across four variables: `config.resources` / `config.tables` lists the
tables, `silver` is a map keyed by them (with a `custom` flag routing a table to the block's one
`custom_job`), `schedules.<group>.tables` picks each DAG's tables, and one `<source_id>__manual`
DAG covers all of them. Every cross-reference needs a validation, a table's behaviour is spread
over four places, one custom silver script serves unrelated tables, and a schedule group couples
tables that have nothing else in common (one ingest call, one failure, one retry). Operators
think **one pipeline = one bronze table → at most one silver table, on its schedule(s)**; the
modules now match.

#### The split: data source and pipeline

| Module | One per | Owns |
|---|---|---|
| `lakehouse_platform` | lake | unchanged (O11) |
| `data_source` (new) | data source | `kind`, `source_system_name`, the optional connection and its secrets, networking (db), the shared bronze function and its state machines, the ingest pool, DAG delivery and Airflow defaults |
| `pipeline` (reworked) | table | one bronze ingestion (standard or custom), zero or one silver (standard or custom), a schedule plus optional extra schedules, one main DAG |

A **data source** is what tables share: one access path, one kind, one connection, one shared
function and one concurrency budget. A **pipeline** is what a table owns. With no connection the
data source builds no function and no state machines, and only custom-ingestion pipelines may
use it.

A **source system reached two ways is two data sources** (ServiceNow's API and its database
replica: `servicenow_api` with `kind = "api"`, `servicenow_db` with `kind = "db"`), grouped only
by a shared `source_system_name` (tags `source_system:<name>`, default `source_id`). The two
paths share nothing the modules build: different functions, connections and concurrency budgets,
and different bronze formats and silver tables. Reconciling one entity across them is gold work.

*Considered:*

- **Keep the per-source module** and trim its cross-references. Rejected: the cross-references
  are the model (a table list plus maps keyed by it), not a detail of it.
- **One self-contained module per table**, connection and function included. Rejected: the
  connection and its secrets would be repeated per table, each table would get its own function,
  and there would be no one place for a budget protecting the data source.
- **The source system as the grouping unit**, spanning kinds. Rejected: everything a group shares
  (function, connection, concurrency, bronze format) differs by kind; a source system is a label.

#### Naming

- The module is `data_source`, and the pipeline's variable is `data_source` too: `source` is a
  Terraform meta-argument of every module block. Accepted cost: "data source" also names
  Terraform `data` blocks. `connection` was rejected (a data source may have none) and
  `source_system` names the grouping label.
- `source_id` keeps its name and meaning: the bronze dataset folder and the config key.
- A pipeline's `name` is its table: the bronze folder `<source_id>/<name>/`, the DAG
  `<source_id>__<name>`, the silver table `silver.<source_id>__<name>` (O2). Two pipelines may
  read one endpoint or table under different names, each with its own state and bronze table.
- Uniqueness of `<source_id>__<name>` is left to AWS and Airflow name collisions at apply or
  `DagBag` time. A Terraform validation cannot see other module instances, so a cross-module check
  would need a registry input that every pipeline had to be added to by hand.

#### Concurrency

- **State safety is per pipeline**: each pipeline has its own dlt pipeline name, and its main DAG
  has `max_active_runs = 1`, which covers scheduled, extra-scheduled and manual runs alike.
- **`max_concurrency` on the data source protects the source only**: `1` = one ingestion against
  it at a time, `N` = up to N, `null` = unlimited.
- **The mechanism is the Airflow pool `ingest__<source_id>`** (size `max_concurrency`,
  `include_deferred = true`, so a deferred drain loop or snapshot holds its slot for the whole
  run). Every pipeline's ingest task, standard or custom, runs in it.
- **Reserved concurrency on the shared function is the backstop** (= `max_concurrency`). A
  throttled synchronous invoke is not queued, and the DAG makes one attempt
  (`total_max_attempts = 1`), so the pool must serialise first. The drain loop keeps its
  `TooManyRequestsException` retry. The snapshot Map's `MaxConcurrency` on the unreserved parallel
  function stays a separate, per-execution bound.
- Pools are still created by hand in Airflow from the Terraform output (no Airflow provider).
  `max_concurrency = null` outputs `slots = -1`, Airflow's unlimited pool (*researched*: Airflow
  3.2.2's `Pool.open_slots` returns infinity for `-1`, the scheduler counts its total as infinite,
  and the REST API's pool model documents "Use -1 for unlimited"), and leaves the shared function
  unreserved (Lambda's `-1`).

*Considered:*

- **Reserved concurrency alone**, as with one function per source today. Rejected: once tables of
  one data source are separate DAGs, they collide at the function, and a throttled invoke fails
  the task instead of waiting. A queue belongs in Airflow, which can wait.
- **The pool for state safety too.** Rejected: with `max_concurrency > 1` two runs of one
  pipeline could hold two slots. One pipeline's state is guarded by its own DAG
  (`max_active_runs = 1`), whatever the budget.
- **Per-DAG limits** (`max_active_tasks`). Rejected: they bound one DAG, and a data source's
  budget spans all its pipelines' DAGs.

#### The dlt pipeline name: derived, never configurable

`<source_id>__<name>`, and `<source_id>__<name>_parallel` for paged snapshots and windowed
backfills (the db invariant that those never share the incremental's state holds). *Considered:*
an override, for continuity with the per-source `pipeline_name`. Rejected: it would let two
pipelines share state by mistake, and changing it silently restarts from `initial_value`. New
names restart every cursor; nothing is deployed, so there is no migration, and the examples and
docs say so.

#### Config delivery: inline in the event

The pipeline renders its full bronze config (the data source's connection, its one resource or
table, `bucket_url`, `dataset_name = source_id`, the dlt pipeline name) plus a `_parallel` copy for
the db state machines. The DAG sends it **inline as the event's `config`**, and the shared
function sets no `CONFIG_JSON` (this replaces O1's bronze-config bullet; the handlers already fall
back to `event["config"]`). Every state machine template forwards `config` into each Lambda payload
it builds. The Python schema is unchanged: a config with exactly one `resources` / `tables` entry,
so `config.py`, `tests/fixtures/configs/` and `tf:configs` keep working. The config holds secret
references, never values, so it is safe to show in the Airflow UI.

*Considered:*

- **`CONFIG_JSON` holding every table** of the data source, as today. Rejected: the shared
  function would be redeployed whenever any pipeline changed, every pipeline's config would sit in
  one 4 KB variable, and the table list it implies is what this decision removes.
- **An S3 config object per pipeline.** Rejected again (O1 removed it): another object to deploy
  and keep in step with the function, and a read on every invocation.
- **Merging the connection from the environment with the table from the event.** Rejected: two
  halves and a merge rule to learn, the drift O14 removed from `config_dir`.

#### DAGs

- **One main DAG per pipeline**, `<source_id>__<name>`, scheduled by `schedule`:
  `ingest_needed → [ingest_route] → ingest | ingest_loop | ingest_windows → silver__<name>`, with
  `max_active_runs = 1`. `ingest` invokes the function once; `ingest_loop` starts the drain loop
  and exists when the schedule has `loop = true`. It is a task of its own, picked by
  `ingest_route` for an incremental run only, because the mode param lets a manual run pick
  `full` or `backfill`, and the drain loop exists to resume incremental runs that a time budget
  cut short (split loading is incremental only, O6); a full or backfill run gets one invocation
  or a db state machine. Both get the same event: the mode and window params, the run
  date and the bronze config inline (in a Jinja `raw` block, so nothing in the config is read as
  a template).
- **Manual runs fold into the main DAG**: its params are `run_date`, `mode`, `window_start`,
  `window_end`, `windows` (db with the backfill state machine), `page_size` and `force_ingest`. A
  backfill is a manual trigger with `mode = backfill`. *Considered:* a manual DAG per pipeline (or
  per data source, as today). Rejected: `max_active_runs` is per DAG, so a manual backfill could
  run beside a scheduled run of the same pipeline, on the same state.
- **`page_size` and `windows` exist only where their state machine does.** `page_size` is also a
  schedule input, so a variable validation rejects it on a pipeline whose data source lacks the
  paged-snapshot state machine (or on a custom pipeline). `windows` is no Terraform input, only a
  run param: the rule there is that the main DAG of a pipeline without the windowed-backfill
  state machine (no `backfill_state_machine`, a table without a cursor, or custom ingestion) has
  no `windows` param and no `ingest_windows` task (the pipeline tftests assert both). Airflow
  adds a conf key the DAG has no param for as a new param, without error, so a hand-written conf
  with `windows` on such a DAG reaches no route: its `mode = backfill` without bounds invokes the
  function, which fails the run (`mode=backfill needs window_start and window_end`). *Considered:*
  rendering the route on every main DAG to reject `windows` there. Rejected: a task on every DAG
  for a conf only a hand-written trigger could send, which fails anyway.
- **Extra schedules are trigger DAGs**: each `extra_schedules` entry renders
  `<source_id>__<name>__<key>`, which starts the main DAG with `conf = { mode, loop, page_size }` (`loop` only when the main
  DAG has the param, `page_size` only when set: a conf key the DAG has no param for would be
  added as a new param, silently).
  The triggered run queues behind any active run, so one pipeline never ingests twice at once (the
  db example's `stock_movements`, incremental every 15 minutes plus a weekly paged full snapshot,
  is the case). *Considered:* a main DAG per schedule (two DAGs could ingest one pipeline at once)
  and one DAG with a combined timetable (an Airflow DAG has one schedule; its runs cannot carry a
  different mode per cron).
- **A silver pool per pipeline.** The silver task runs in pool `silver__<source_id>__<name>` with
  1 slot and `include_deferred = true` (the task defers its Glue wait; without it a deferred task
  frees its slot and a second MERGE could start), so one silver table has one writer at a time, which silver S13 (hard deletes from a keys
  snapshot) relies on: a keys pipeline's silver task shares its target's pool (the `dags` component's `silver.pool`), so two
  pipelines never write one table at once, which `max_active_runs = 1` per DAG cannot prevent.
  The pipeline module outputs it (`silver_pool`: name, slots, include_deferred, description). It is per pipeline,
  not per source (O8's `silver__<source_id>` pool made unrelated tables wait for each other).
  `airflow.silver_pool` (an optional shared pool) is removed. *Considered:* no pool, leaning on
  `max_active_runs = 1` (it serialises one DAG, not two DAGs writing one table).
- **One DAG file per pipeline**, `<dag_prefix>/<source_id>__<name>.yaml`, holding the main DAG and
  its trigger DAGs (this replaces O10's `dags/<src>.yaml`), or a custom DAG's
  `<source_id>__<name>.py` and its spec `<source_id>__<name>.json` ([O19](#o19-a-custom-dag-the-operators-python-file-fed-the-standard-spec)). Destroying a pipeline deletes its
  file. *Considered:* one file per data source. Rejected: adding or removing a pipeline would
  rewrite a file the data source's other pipelines live in.
- Tags: `source:<source_id>`, `source_system:<source_system_name>`, `kind:<kind>`,
  `bronze:<standard|custom>`, plus the merged `airflow.tags`.

O4 and O5 carry over to the main DAG unchanged (`run_date`, `force_ingest`, the ingest-only-for-the-run's-own-date
rule); where they say "the manual DAG", read the main DAG's params. The drain loop (O6, O7) is
built once per data source with a connection and shared by its pipelines, since the event carries
everything.

#### Alarms follow what knows the table

The function, state machine and api `BrokenPageError` alarms stay on the data source (O13). The
db alarms on the `bronze_db` EMF error metrics (`PreflightFailed`, `ConnectorXFailed`,
`BackendChanged`) have dimensions `pipeline` and `table`, so they were one per table; the data
source no longer knows its tables, so each db `pipeline` with standard ingestion creates them for
its own table, under its dlt pipeline name and, when one of the data source's state machines runs
it, under `<source_id>__<name>_parallel`, notifying the data source's `alarm_actions` (output for
this). *Considered:* dropping them (watch the metrics instead). Rejected: a frozen-schema
`BackendChanged` or a `PreflightFailed` stops a table until someone acts, and the Lambda `Errors`
alarm does not say which table or why.

#### Inputs the spec left open

The spec names the inputs; these rules and fills were added while building, each a validation on
the variable it is about (O14):

- **`name` matches `^[a-z][a-z0-9_]*$` with no `__`**, as `source_id` does (O2), so
  `<source_id>__<name>` splits unambiguously into its two parts.
- **`bronze.custom.function_arn` is a Lambda function ARN** (optionally with an alias or version):
  the pipeline's Airflow policy and the drain loop's grant name it as a resource, and a typo would
  otherwise surface only on the first run.
- **`bronze.custom.timeout_s` is whole seconds from 1 to 900**, Lambda's limit: the DAG's invoke
  `read_timeout` is derived from it.
- **A schedule's `mode` is `incremental` or `full`**: a backfill needs a window, which only a
  manual run of the main DAG gives.
- **`silver.config` stays under 100,000 bytes of base64** (the Glue arguments limit,
  [silver S9](../silver/design.md#s9-job-arguments)).
- **`silver.config`'s `source_id`, `table` and `kind` are filled in** from the data source and the
  pipeline's `name`; given, they must match. They are fixed by where the pipeline sits, so writing
  them could only disagree.
- **A custom silver job's timeout is `silver.custom.timeout_min`**, default 60 minutes (the
  shared job's definition). The shared job's runs override it per config (`glue.timeout_min`, S9);
  a custom job's config is the script's own, so its timeout is a `silver.custom` attribute, and
  the DAG's wait is derived from it as for the shared job.

#### Custom ingestion: a supplied function, state machine or zip

*Revised 2026-12-08 (client-fit review; built: `function_arn`, `state_machine_arn`, `package`, the landing writer, `bronze:check`, `docs/custom.md` and `templates/`):* custom ingestion became a
first-class escape hatch for migrated code, not only for auth or pagination; the contract split
into must and should; a state machine or a supplied zip may stand in for a function ARN; the
drain loop stays tied to a connection. The original wording is in *Considered*.

A pipeline's `bronze` is exactly one of `standard` (one resource or table entry for the data
source's function) or `custom`, which takes exactly one of:

- `function_arn`: a Lambda function its operator deploys, invoked synchronously (`timeout_s`,
  at most 900);
- `state_machine_arn`: a Step Functions state machine, started with the same event as its
  execution input and waited for, deferred, holding the ingest pool slot (`timeout_min`). A
  succeeded execution is a finished ingestion; draining, retries and any orchestration inside are
  the author's. `loop = true` is rejected beside it;
- `package`: a zip the operator builds (with lambdabuild or anything else), plus `handler`,
  `runtime`, `role_arn` and optional sizing, environment and VPC. The pipeline deploys it as
  `ingest-<source_id>-<name>` through `_internal/lambda_function` (log group, alarms, outputs as
  for the standard functions) and attaches nothing to the role: its policy is an output for the
  IAM repo.

The modules **build** nothing: packaging the code is the author's job. The contract is in the
"Custom ingestion" section of [../bronze-contract.md](../bronze-contract.md#custom-ingestion),
split into **must** (what silver reads: the path layout, the load-id format, the file name, a
`_dlt_loads` entry written after the data, append-only, a manifest for a db `full` load, stable
column types) and **should** (the provenance columns and, for api, the record's JSON cut
verbatim). `bronze.common` holds a dlt-free landing writer the author may use, and the
`bronze:check` task reports what silver would see for a `{table, date, mode}`.

- **For anything the standard function cannot do,** including code migrated from other
  codebases. On a data source without a connection, `kind` only chooses the bronze row format.
- **The modules grant only invocation**: `lambda:InvokeFunction` on the ARN in the pipeline's
  Airflow policy (plus the drain loop when `loop = true`). The function's role, bronze access,
  secrets and networking are the author's. The ingest pool and `max_active_runs = 1` apply as to
  any pipeline.
- **Not available**: the db paged-snapshot and windowed-backfill state machines, which need the
  standard function's `plan` / `finalize` modes; `page_size` and `windows` are rejected.
- **The event is the standard one plus `table` and `bronze_root`**: a custom function has no
  standard config to read them from. `config` is `bronze.custom.config` as given. The standard
  function's event gains neither: `bronze_db` rejects unknown event keys.
- **`loop = true` uses the data source's one drain loop.** The execution input names the function
  to drain (`{"function": <arn>, "event": ...}`); without `function` it drains the shared one, so
  standard pipelines' input is unchanged. The drain loop exists only on a data source with a
  connection, so a looping custom pipeline needs one; on a data source without, the schedule is
  rejected. The pipeline attaches invoke on its ARN to the drain loop's role only when the data
  source created that role: a role brought in gets nothing attached, as everywhere else (the
  operator grants it).

*Considered:*

- **"Only for authentication or pagination", landing exactly what the standard function
  would** (the original decision). Dropped 2026-12-08: it ruled out migrated code, and asked for
  columns silver never reads (all 12 api `RECORD_SCHEMA` columns) while saying nothing of what
  silver does depend on. The must/should split keeps the guarantee silver needs.
- **A Lambda function only, at most 900 s.** Dropped 2026-12-08: the client's migrated
  ingestions include runs longer than that and ones a state machine already orchestrates.
- **A layer or base image for the landing writer.** Rejected by decision: the writer is source
  in the repo, and packaging it is the author's.
- **A drain loop on a data source without a connection**, for a looping custom pipeline there
  (spec 5.2 lists the drain loop without qualification and 8.2 has the result make `loop = true`
  work). Rejected: spec 5.1 builds no state machines without a connection, and the drain loop
  lives with the shared function in `_internal/bronze_api` / `bronze_db` (its default target, its
  role and its `max_loop_iterations` come from `function`). Building it alone would add a
  state-machine role pair to a data source that otherwise needs no role, and the custom function
  can drain itself within its own timeout. Revisit when a connectionless data source needs it.
- **Attaching invoke to a brought-in drain-loop role** (spec 8.4 grants it "for the shared drain
  loop's role" without qualification). Rejected: no module attaches anything to a role it did
  not create (O15, `existing_*_role_arn` "Nothing is attached to it"); the IAM repo that owns the
  role grants `lambda:InvokeFunction` on the custom ARN, as it grants everything else.

- **The modules build the function** from a code path or image. Rejected: a custom function's
  language, packaging, dependencies, networking and role are open-ended, and building them would
  make the modules a general Lambda builder. Deploying a zip the author built (`package`) is
  allowed since 2026-12-08: it is one `aws_lambda_function` through the existing building block.
- **A hook inside the standard function** (a `module:function` named in config). Rejected, as
  [silver S1](../silver/design.md#s1-one-shared-job-one-custom-job-per-exception) rejected one:
  custom code would be bound to the standard image and its dlt pin.
- **No tooling** (no helper library or checker; the original decision). Dropped 2026-12-08: a
  mistake in the completeness markers fails silently (silver logs "nothing to do"), so every
  author re-implementing them is the risk. The writer and `bronze:check` are dlt-free and live
  beside the reader rules they mirror.
- **A custom bronze format with custom silver to read it.** Rejected: bronze stays one format per
  kind, so the shared silver reader, the completeness rule and every operator doc hold for every
  pipeline.

**Why this differs from custom silver (S1).** Custom silver is a Glue job the modules build
(`silver-<source_id>-<name>`, one per pipeline, by `_internal/glue_job`): its runtime is fixed
(Glue, one script file, the shared `silver_glue.zip` on hand), so building it costs one upload, and
its output is a silver table only it writes, so it may transform freely. Custom ingestion is the
reverse: its runtime is open-ended, so the modules do not build it, and its output is bronze that
the shared silver reader consumes, so its format is fixed.

### O17. A Glue task waits out its run and never starts a second one

**Status:** decided 2026-12-07, built: the silver tasks (`_internal/dags/pipeline.tf`) and the
maintenance task (`lakehouse_platform/airflow.tf`). Readiness review finding B5.

**The failure.** The deferrable `GlueJobOperator` waits `waiter_delay` × `waiter_max_attempts`,
by default 60 s × 75 (75 minutes). Only the ingest tasks set their own wait. The maintenance job's
Glue timeout is 240 minutes and silver's `glue.timeout_min` had no upper bound, so the Airflow task
could fail while its Glue run was still going. The DAGs' `retries: 1` (`src/orchestration/defaults.yml`)
then started a second run on the same table: the shared silver job allows concurrent runs, and two
runs of one table race their Iceberg commits.

**The decision.** Every Glue task (each pipeline's silver task, standard or custom, and
`iceberg_maintenance`) gets:

- **`waiter_max_attempts = ceil(timeout_min × 60 / waiter_delay) + 15`**, `waiter_delay = 60`:
  the run's own Glue timeout plus 15 one-minute polls (time before the run starts executing, and
  the poll after the timeout fires). The timeout is the run's: a standard silver task's
  `glue.timeout_min` (default 60, the same value it passes as `run_job_kwargs.Timeout`), a custom
  silver job's (60) and the maintenance job's (240). Glue then ends the run before Airflow gives up
  on it, so a wait never times out on a run that is still working.
- **`durable: true` and `resume_glue_job_on_retry: true`**: a retry (a worker lost mid-wait, or a
  wait that failed anyway) reattaches to the run its first try started, found by the
  `--airflow_task_uuid` argument the operator adds, instead of starting another. Only an active
  run is reattached; a finished or failed one gets a fresh run, as before. On the pinned Airflow
  3.2 `durable` alone does nothing: provider amazon 9.41.0 routes it to a compat stand-in that warns
  "`durable` has no effect on Airflow versions below 3.3" and turns it off; the deprecated
  `resume_glue_job_on_retry` is what sets it there (and maps to `durable` on 3.3+). Drop
  `resume_glue_job_on_retry` when Airflow moves to 3.3. The DagBag tests
  (`tests/orchestration/test_airflow.py`) assert the loaded operator's effective `durable`, so a
  version where this stops holding fails them. Loading the DAGs logs the two warnings.
- **No `stop_job_run_on_kill`**: with `durable` a retried or cleared task would stop its previous
  run and start a new one (and in deferrable mode it needs Airflow 3.3+).
- **Silver's `glue.timeout_min` is 1 to 2880** (48 hours, Glue's maximum), in `silver/config.py`
  and as a `pipeline` variable validation, so the wait is always bounded.

*Considered:*

- **A long fixed wait** for every Glue task. Rejected: a lost run would hold its task (and a
  silver pool slot) for the full fixed wait; deriving the wait from the timeout bounds it by the
  run itself.
- **`stop_job_run_on_kill` with no reattach**: a retry stops the old run and starts afresh.
  Rejected: it throws away a run that may be about to finish, and needs Airflow 3.3 when
  deferrable.
- **`max_concurrent_runs = 1` on the shared silver job**. Rejected: it serialises every table's
  silver, not one table's.

### O18. Images are pushed outside Terraform and pinned by digest

**Status:** decided 2026-12-08, built: `mise run docker:push` (`.mise/tasks/docker/push`), the
`lakehouse_platform` outputs `api_repository_name` / `db_repository_name`, and the examples'
`data "aws_ecr_image"` lookups (`terraform/examples/*/platform.tf`). Not yet run against a real
registry.

**The problem.** A function's `image_uri` was `<repository>:<image_tag>`, and the push was a
hand-run sequence (`docker:build`, `aws ecr get-login-password | docker login`, `docker push`) in
terraform/README.md. Nothing checked that the tag had been pushed before an apply, and the
function was bound to a tag rather than to an image.

*Revised 2026-12-08 (client-fit review, built: `release:build` and `docs/deployment.md#delivery-tasks`):* each environment is its own account with
its own ECR and no cross-account pulls, so each environment's deploy **builds and pushes its own
images** from the same commit, into its own registry, and pins them by digest. The images are
equivalent (same `uv.lock`, hash-checked installs, base images pinned by digest) but not
byte-identical. The Glue zip and custom zips are deterministic, so they are identical across
environments. See O20.

**The decision.**

- **Build and push stay outside Terraform**, in one mise task: `docker:push --api-repo <url>`
  and/or `--db-repo <url>` (the repositories given pick the images; `--tag`, `--platform`). It builds
  through `docker:build` (so the lock files are
  regenerated first), logs in, pushes, and prints the tag and digest. The default tag is the
  commit (`<commit date>-<short sha>`); a dirty work tree needs an explicit `--tag`. A tag
  already in the repository is not rebuilt (immutable tags: it can only be the earlier push), so
  a re-run for the same commit is a no-op. Being a mise task, CI can run it unchanged
  (`--api-repo` / `--db-repo` or their environment variables, and push credentials).
- **Terraform pins the digest.** The examples look `image_tag` up with
  `data "aws_ecr_image"` and set `image_uri = "<repository>@<digest>"`. A plan fails at the
  lookup, before anything changes, when the tag was never pushed; a function updates only when
  the image does. The `data_source` module is unchanged: it still takes any `image_uri`.
- **The first apply stays two-phase** (`-target=module.platform`, push, apply): ECR is a
  platform component, and the lookup is outside the target, so it is not read in phase one.
- **`docker:build` drops provenance and SBOM attestations**, so a containerd image store pushes a
  single image manifest, not an image index (*researched*, not yet confirmed against Lambda).

*Considered:*

- **Build and push from Terraform** with the community Docker provider (`docker_image` with a
  `build` block, `docker_registry_image`) or a `terraform_data` + `local-exec`. One apply, no
  `-target`. Rejected:
  - Every plan and apply then needs a Docker daemon (and emulation for the other
    architecture), which rules out remote runners such as Terraform Cloud.
  - The db image (1.2-1.5 GB, amd64 only) would rebuild inside an apply, under emulation on Apple
    silicon, and a failed build leaves the apply half done.
  - The lock export (`docker:lock`) runs outside the provider; the build context hash that
    decides a rebuild would have to be maintained by hand.
  - The build arguments that name internal mirrors would land in state.
  - Each environment's apply would build its own image inside the apply. (Each environment
    now builds its own image anyway, but in a mise task before the apply.)
- **Promote one digest across environments** by copying the dev image into prod's registry
  (cross-account pull, or a CI job holding both accounts' credentials). Rejected 2026-12-08 by
  decision: no cross-account access, each deploy pushes only to its own account's ECR.
  - The repo already builds outside and uploads from Terraform for silver (`silver:package`, then
    `glue_artifacts_dir`).
- **Tag only, no digest lookup** (the previous state). Rejected: no plan-time check that the
  image exists, and the function is bound to a name instead of to an image.
- **Split ECR into a bootstrap stack** to drop `-target`. Deferred: it changes the platform's
  shape for one first-run step, and `create_*_repository = false` with
  `existing_*_repository_name` already lets a separate stack own the repositories.

### O19. A custom DAG: the operator's Python file, fed the standard spec

**Status:** decided 2026-12-08 (grilling), built: `dag` on the `pipeline` module
(`_internal/dags/main.tf`), the spec (`pipeline_spec` in `_internal/dags/pipeline.tf`),
`lake_airflow.pipeline_dag_args` and `pipeline_tasks` (`src/orchestration/lake_airflow.py`), and the id
check in `tf:configs` (`.mise/helpers/tf_configs.py`). The api example's `products` pipeline runs one. Loaded
into a local `DagBag` only, like every DAG here.

A pipeline may set `dag = { custom = "<path to a .py file>" }`. Terraform uploads that file to
`dag_bucket` as `<dag_prefix>/<source_id>__<name>.py` (whatever its local name) instead of the
generated YAML, and writes `<source_id>__<name>.json` beside it: the pipeline's **spec**, everything
the standard main DAG is built from. Everything else about the pipeline stays standard: its
functions, silver job, pools and policies. The DAG id must stay `<source_id>__<name>`, and
`tf:configs` fails when the file defines any other DAG, or more than one.

**One set of rendered data.** The spec is a Terraform object (`dag_spec` output): `dag_id`,
`source_id`, `name`; `dag` (start date, schedule, timezone, catchup, `max_active_runs`, description,
tags and params); `pools` (ingest, silver); `asset`; and `tasks`, the main DAG's task entries as
dag-factory reads them (`operator`, `dependencies`, the operator's arguments, `{"__type__": ...}`
objects). These hold the ingest event template and its target (the function, the drain loop, a db
state machine or a custom one), the route's arguments, the silver job name and script arguments,
the pools, and the waits and timeouts. The generated YAML's main DAG is `dag` plus `tasks`, so the
two cannot disagree; `lake_airflow.pipeline_tasks(dag, spec_path)` builds the same entries the way
dag-factory does (import the operator, build `__type__` objects, resolve `python_callable`, wire
`dependencies`) inside the author's DAG and returns the tasks by id, and
`pipeline_dag_args(spec_path)` gives `DAG(...)` the spec's settings plus `defaults.yml`'s
`default_args`. The DagBag test (`tests/orchestration/test_airflow.py`) loads a custom DAG built
this way from the spec fixtures the pipeline tftests assert, and compares every task's operator,
arguments, pool and upstream tasks, and the DAG's settings, with the generated DAG's.

**No extra schedules.** `extra_schedules` is rejected beside `dag.custom`: its trigger DAGs live in
the YAML the custom file replaces, and the custom file holds one DAG.

*Considered:*

- **Extra dag-factory tasks declared in HCL**, spliced in before or after ingest and silver.
  Rejected: limited to what dag-factory can express, and awkward to write in HCL; a Python file
  plus the standard tasks covers sensors, approval gates and anything else.
- **A hand-written DAG in the prefix with no spec** (the previous last resort). Rejected: it loses
  the pools, policy and config Terraform renders.
- **A semantic spec** (`ingest: { target, event, timeout }`, `silver: { job, args, wait }`), with
  Terraform rendering YAML from it and `lake_airflow` building operators from it in Python. Rejected:
  every task would be implemented twice, and each change to a task (a new ingest target, a new
  wait) would have to be mirrored in Python or the custom DAG would drift from the generated one.
  The task entries are what both already consume.
- **`pipeline_tasks` calling dag-factory itself** (`DagBuilder.make_task`). Rejected: the builder
  is a dozen lines over the notation, and dag-factory's internals are not its public interface.
- **Trigger DAGs for extra schedules in the custom file**, or a YAML holding only them. Rejected for
  now: the id check would have to admit `<source_id>__<name>__<key>`, and a custom DAG can schedule
  itself. Revisit if a custom-DAG pipeline needs a second schedule.

*Evidence:* *decision* (2026-12-08 grilling); *prototyped*: the DagBag tests above, Airflow 3.2 and
dag-factory 1.1.0, local `DagBag` only.

### O20. One Terraform root, one file per data source, environments as var files

*Decided 2026-12-08, built: the root, `schedules_enabled` and the delivery tasks (`.mise/tasks/release/build`, `.mise/tasks/deploy/*`).* `terraform/` itself is the root module: `versions.tf`,
`providers.tf`, `backend.tf` (a partial `s3` backend), `variables.tf`, `platform.tf` (the
`lakehouse_platform` block) and one `<data source>.tf` per data source, holding its `data_source` and
`pipeline` blocks (O14, O16). It ships with the platform and no data sources; `modules/` and
`examples/` stay subfolders, which the root does not load. Each environment is
`env/<env>.tfvars` plus `env/<env>.s3.tfbackend`, so every source file exists once. Only these
vary per environment: account and region (provider `assume_role`), the brought-in role ARNs, the
bucket and DAG prefix, VPC, subnets and security groups, secret ARNs, the image digests, and
`schedules_enabled` (paused DAGs, for dev). Schedules, pipelines and silver configs do not.
`schedules_enabled` is a `lakehouse_platform` input, passed to every pipeline through the `lake` object
(`lake.schedules_enabled`): false sets `is_paused_upon_creation` on the maintenance DAG and on each
pipeline's main and trigger DAGs (and on a custom DAG's arguments, `pipeline_dag_args`). It sets the state
at creation only; Airflow keeps a DAG's pause state afterwards.

Delivery is mise tasks, which the client's CI/CD calls:

- `release:build --env`: the deterministic Glue zip (one unversioned path, so a plan changes it
  only when its content changes) and both images, pushed to that environment's ECR, tagged by
  commit and pinned by digest (O18). It fails on stale lock files (`lock:check`) rather than
  regenerating them: a release builds what was committed.
- `deploy:plan --env`, `deploy:apply --env`; `deploy:bootstrap --env`, the one-off first apply
  that creates the platform before its images exist.
- **The branch and release flow is the client's CI/CD, not this repo's.** Their pipelines, in
  their own repository, decide which branch or release plans and applies which environment and
  call the tasks above with `--env`. This repo ships no deploy workflow, no release tooling and no
  version file; its own CI (`.github/workflows/ci.yml`) only tests pull requests and `main`.

*Considered:*

- **One root folder per environment** (the previous docs: `envs/prod/` with its own source
  files). Rejected: every source file exists once per environment and the copies drift, which
  breaks "one file per source".
- **A starter root under `terraform/live/`.** Rejected by decision: the client forks this repo,
  so `terraform/` is the root.
- **Deploy workflows, release tooling and a branch model in this repo.** Rejected by decision
  (scope change, 2026-12-08): they are the client's CI/CD, bound to their accounts, credentials and
  branch rules; the tasks keep every Terraform and ECR step out of those pipelines, so the client
  can change their flow without changing this repo.
- **Version-stamped artifact paths.** Rejected by decision: no build step relies on a release
  version; images are tagged by commit and pinned by digest, and the Glue zip changes only with
  its content.

*Evidence:* *decision* (the client's release flow and accounts, 2026-12-08 grilling).

## Build order

1. Python 3.13 across the repo
2. Bronze contract change (O3, O4, api `tables`)
3. `CONFIG_JSON` (O1)
4. `silver_glue` ([silver design](../silver/design.md)), then SP1
5. Maintenance job
6. Terraform: `lakehouse_platform`, the windowed-backfill state machine, the pipeline module
   (first built as `pipeline_api` / `pipeline_db`, now the single `pipeline`, O15)
7. Airflow scaffolding, SP2
8. One pipeline per table (O16): the `data_source` module, then `pipeline` with standard bronze
   and silver, db parity, custom silver, custom ingestion, cleanup

## Spikes

| # | Question | Settles |
|---|---|---|
| SP1 | Glue 6.0 in af-south-1, Iceberg MERGE, `IS NULL` partition pruning | see [silver design](../silver/design.md#spikes) |
| SP2 | On Airflow 3 with dag-factory 1.1.0: the `run_after` template for `run_date` in a param default and in templated operator fields, for scheduled and manual runs; `none_failed` behind a skipped short-circuit; Asset emission from a generated `GlueJobOperator` | O4, O5, O8. Runbook: [open-items.md](../open-items.md#sp2-airflow-3) |
