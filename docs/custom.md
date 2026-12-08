# Escape hatches: custom ingestion, custom silver, custom DAG

The standard pipeline (a shared bronze function, a config-driven silver job, a generated DAG)
covers most tables. When one part does not fit, replace **that part** with your own code and
leave the rest standard. There are three escape hatches, one per part. Templates for all three
are in [`templates/custom/`](../templates/custom/): copy them and change them.

| Your table needs | Use | Replaces |
|---|---|---|
| Ingestion the shared function cannot do: signed requests, an unusual pagination, a source that is neither REST nor a database, code migrated from an existing Lambda, a run longer than 15 minutes, an existing Step Functions job | [Custom ingestion](#custom-ingestion) | the pipeline's bronze function |
| Silver logic that config cannot express: another column's value for a `key`, a lookup, other rows, a change of row grain, a business rule | [Custom silver](#custom-silver) | the shared silver job |
| Tasks the generated DAG does not have: a sensor, an approval gate, a notification | [Custom DAG](#custom-dag) | the generated DAG file |

Pick the smallest one. Each is chosen per pipeline (per table), in the pipeline's block of the
data source's `.tf` file, and the other parts stay as they were.

## What a data source's `kind` means here

On a data source **with a connection**, `kind` (`api` or `db`) picks the standard function and
connection. On a data source **with no connection** (all the pipelines on it use custom
ingestion), `kind` only chooses the **bronze row format** your code lands: `api` is one JSON
`payload` per row, `db` is typed source columns. So a REST API can land typed Parquet by
declaring `kind = "db"`, and silver then reads it with the db reader (`source` columns, no
JSON paths). The row formats are in [bronze-contract.md](bronze-contract.md).

## Custom ingestion

You supply the code that lands bronze; everything after (silver, DAG, pools, alarms) is
standard. The one thing you must get right is **what you land**: the
[contract](bronze-contract.md#custom-ingestion) splits it into *must* (path layout, load-id
format, file name, a `_dlt_loads` entry written after the data, append-only, a manifest for a
db `full` load, stable column types), which silver depends on, and *should* (provenance
columns, the api record's JSON cut verbatim). A mistake in a must fails silently: silver finds
nothing to do. So land through the landing writer and check with `bronze:check`.

### 1. Choose the runtime

| Runtime | Use when | Set |
|---|---|---|
| `function_arn` | you already deploy the Lambda function yourself | `function_arn`, `timeout_s` (at most 900) |
| `package` | you have a zip (for example migrated code) and want the pipeline to deploy it | `package = { zip_path, zip_sha256, handler, runtime, role_arn, ... }`, `timeout_s` (at most 900) |
| `state_machine_arn` | the run is longer than 15 minutes, or is already a state machine | `state_machine_arn`, `timeout_min` |

All three get the same event and must land the same bronze. A looping schedule (`loop = true`)
needs the standard drain loop, which belongs to a connection: a `state_machine_arn` rejects it
(draining is your state machine's job). `page_size` and `windows` need the standard function.

### 2. Write the handler

Start from [`templates/custom/ingest_handler.py`](../templates/custom/ingest_handler.py). It
reads the event, yields Arrow tables, and lands them with
`bronze.common.landing.land(...)`: data files first, then the `_dlt_loads` entry, then (db
`full`) the manifest. If your rows raise midway the load never completes and silver ignores
its files. Return `{"load_ids": [...], "time_limited": false, "cut_short": false}`.

The event (`source_id`, `table`, `bronze_root`, `mode`, `window_start`, `window_end`,
`partition_date`, `config`) and the response are specified in
[bronze-contract.md](bronze-contract.md#custom-ingestion). The data source's connection is not
sent; secrets in `config` are references (`{"env": ...}`, `{"secret_id": ...}`) that you
resolve. Fail the invocation for a mode you do not support.

Package `src/bronze/common/` into the zip beside your handler, with `pyarrow` and `fsspec`
(and `s3fs` for S3). It needs no dlt. This repo publishes no layer or image: building the zip
is yours. For a `package`, the pipeline deploys it; for a state machine, call the same
function (or your own task) with the same event.

### 3. Check it locally, then deploy

Run your handler against a local directory as `bronze_root` with a sample event, then:

```sh
mise run bronze:check <bronze_root> <source_id> <table> <partition_date> <mode> --kind <api|db>
```

It reports what silver would read: the completed loads, each ignored file and why (a bad
name, no `_dlt_loads` entry, no manifest), the row count and the columns with their types.
Use it first when a silver run finds nothing to do.

Then set `bronze = { custom = { ... } }` on the pipeline ([terraform.md](terraform.md);
worked examples in [`terraform/examples/api/shopfront.tf`](../terraform/examples/api/shopfront.tf):
`orders_export` (function), `refunds_export` (package), `inventory_sync` (state machine)). The
modules grant Airflow what it needs to start the run; the function's own role (S3 access to
`<bronze_root>/<source_id>/`, secrets, networking) is yours, and for a `package` the pipeline's
`custom_ingest_role_policy_json` output is the policy to grant it.

## Custom silver

Use it when the shared job's config cannot express the logic. The job gets the shared job's
arguments (`--pipeline_config`, `--mode`, `--partition_date`, `--bronze_root`, `--warehouse`)
and `silver_glue.zip` on `--extra-py-files`, so it can reuse the shared reader, merge and
quarantine.

1. Copy [`templates/custom/silver_job.py`](../templates/custom/silver_job.py). It calls
   `silver.job.main` unchanged: put your logic before, around or instead of that call.
2. Set `silver = { custom = { script = "...", config = {...} } }` on the pipeline. The optional
   `glue_version`, `worker_type`, `number_of_workers`, `timeout_min`, `connections` and
   `max_concurrency` size the job; each defaults to the lake's Glue default (60 minutes
   timeout), except `max_concurrency`, which defaults to 2 (one table, one writer at a time). The DAG waits for `timeout_min`. An `--extra-py-files` in `arguments` is appended
   after `silver_glue.zip`, never replacing it.
3. Test it the way [silver tests](testing.md) run `silver.job.main`: land bronze with the
   writer, run your script with the arguments (`mise run silver:args` prints them), read the
   Iceberg table.

Configuration and what stays config: [silver/configuration.md](silver/configuration.md);
why one custom job per exception: [silver/design.md S1](silver/design.md).

## Custom DAG

Use it for tasks the generated DAG lacks. You write the DAG file; Terraform uploads it as
`<dag_prefix>/<source_id>__<name>.py` and writes the pipeline's spec (`<source_id>__<name>.json`)
beside it.

1. Copy [`templates/custom/dag.py`](../templates/custom/dag.py). `pipeline_dag_args(SPEC)`
   gives the DAG its id, schedule, params and defaults; `pipeline_tasks(dag, SPEC)` builds the
   standard tasks and returns them by id, so you can add yours around them. Keep the lines that
   put the file's own folder on `sys.path` before `import lake_airflow`: Airflow parses each DAG
   file on its own, and the prefix may be a subfolder of a shared DAG folder.
2. Set `dag = { custom = "<path to your file>" }` on the pipeline. The DAG id must stay
   `<source_id>__<name>` and the file holds no other DAG; `extra_schedules` are not available
   beside it.
3. `mise run tf:configs` loads the DAG into a local Airflow DagBag against its rendered spec
   and fails if the id is wrong.

Details and the full list of what the spec holds: [orchestration/airflow.md](orchestration/airflow.md#a-custom-dag).
Why: [orchestration/design.md O19](orchestration/design.md).
