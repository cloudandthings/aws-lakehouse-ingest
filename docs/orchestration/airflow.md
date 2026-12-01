# Airflow: the scaffolding and the generated DAGs

The `pipeline_api` and `pipeline_db` Terraform modules render each pipeline's DAGs as
dag-factory 1.1.0 YAML ([terraform/README.md](../../terraform/README.md#the-dags-dag-factory-110));
the files in `deploy/airflow/` turn that YAML into DAGs. Why it is built this way:
[design.md](design.md) (O4, O5, O8, O10).

Target: Airflow 3.2 with `apache-airflow-providers-amazon` (9.41.0 or later) and
`dag-factory==1.1.0` installed (the uv group `airflow` pins what the checks use). The DAGs have
been loaded into a local `DagBag` only, not run on a real Airflow yet (spike SP2,
[open-items.md](../open-items.md)).

## Deploying the scaffolding

Copy the three files in `deploy/airflow/` once into the DAGs folder your Airflow syncs, the same
folder (or a parent of the folder) the pipeline modules write `<dag_prefix>/<source_id>.yaml`
to (`dag_bucket`, `dag_prefix` default `dags`):

| File | What it does |
|---|---|
| `lake_dags.py` | The loader: `load_yaml_dags` over every `*.yaml` under its own folder, with `defaults.yml` merged in. A YAML dag-factory cannot build is logged and skipped, not an import error; `mise run tf:configs` catches it before apply |
| `defaults.yml` | `default_args` for every DAG: `owner` (`data-platform`), `retries` (1), `retry_delay` (5 minutes). A DAG's own keys win. Only `*.yaml` files are DAG files, so the `.yml` name keeps it out |
| `lake_airflow.py` | The `ingest_needed` callable, imported from the DAGs folder by its dotted path `lake_airflow.ingest_needed` (the modules' `airflow.ingest_needed_callable`), and `ingest_route` (db `airflow.ingest_route_callable`), the manual DAG's branch to the windowed-backfill state machine |

Change `owner` or the retries in `defaults.yml` to suit. A retry re-invokes the ingest Lambda
(an incremental source resumes from the state in bronze) or re-runs a silver job for the same
run date. Every other `*.yaml` in the folder is also read as a dag-factory file, so give
the pipeline DAGs a folder of their own.

For each pipeline also:

- create its **pool** in Airflow with **1 slot**: `silver__<source_id>` unless set with
  `airflow.pool` (output `pool`; the examples output `pools`). Every silver Glue task of the
  source runs in it, so two runs never write the same source's silver tables at once.
- attach its `airflow_policy_json` output to the Airflow role
  ([terraform/README.md](../../terraform/README.md#the-airflow-role)).

## Params

Every DAG has `run_date` (`YYYY-MM-DD`, default empty). Every templated field uses
`params.run_date or dag_run.run_after.strftime('%Y-%m-%d')`: the given date, else the UTC date
of the run. It reaches ingestion as `partition_date` and every Glue run as `--partition_date`.

`<source_id>__manual` (rendered for a source with incremental tables, no schedule) adds:

| Param | Default | Meaning |
|---|---|---|
| `mode` | `backfill` | `incremental`, `full` or `backfill`: the bronze mode to ingest, and the `mode=` folder silver reads |
| `window_start`, `window_end` | empty | `mode=backfill`: the window, ISO-8601 or an integer cursor (end exclusive) |
| `tables` | empty | Bronze tables to ingest. Empty: the incremental tables, or every table for `mode=full` |
| `force_ingest` | `false` | Ingest even though `run_date` is not today |
| `windows` | empty | Only with a windowed-backfill state machine (db `backfill_state_machine = true`). `mode=backfill`: split one table's whole cursor range into this many windows and run them in parallel through the state machine. Needs exactly one table (`tables`, or the only incremental table) and no `window_start`/`window_end` |

With `windows` available, an `ingest_route` task (`BranchPythonOperator`) follows `ingest_needed`:
`ingest_route(mode, windows, tables, window_start, window_end)` returns `ingest_windows` (start the
state machine with `{"source_id", "table", "windows", "partition_date"}` and wait for it) when
`windows` is set, else `ingest` (invoke the function). A `windows` it cannot run (another mode,
not exactly one table, a window bound set, not a positive integer) fails the task. The silver
tasks wait for whichever ingest ran (`none_failed`).

## Re-runs

`ingest_needed(run_date, force_ingest)` is a short-circuit: it returns true (ingest) only when
`run_date` is today in UTC or `force_ingest` is true. Otherwise `ingest` is skipped and the silver
tasks still run (`trigger_rule: none_failed`) against that date's bronze. An unreadable
`run_date` or `force_ingest` fails the task rather than skipping.

- **Clear today's run:** re-ingests and re-runs silver. Harmless: bronze is append only and
  silver deduplicates.
- **Clear or trigger a past date:** re-runs silver only. An incremental ingest now would land
  today's changes under the old date.
- **Re-land a past date's `full` snapshot:** trigger `<source_id>__manual` with `mode=full`,
  that `run_date` and `force_ingest` on.
- **Backfill:** trigger `<source_id>__manual` with `mode=backfill` and the window (one
  invocation), or, with a windowed-backfill state machine, with `windows` and one table (the
  table's whole cursor range in parallel windows). Leave `run_date` empty (today), so ingestion
  runs; the backfill lands under today's date and silver reads it from there.

## Assets

Each silver task emits an Airflow Asset for its table: name `silver.<source_id>__<table>`, URI
`iceberg://glue_catalog/silver/<source_id>__<table>`. A downstream (gold) DAG schedules on it
with both: `schedule=[Asset(name="silver.<source_id>__<table>", uri="iceberg://glue_catalog/silver/<source_id>__<table>")]`
(`airflow.sdk.Asset`). The Asset is emitted when the Glue task succeeds, also when ingestion
was skipped.

## The maintenance DAG

`lake_platform` renders one more DAG, `iceberg_maintenance`: weekly (`maintenance_schedule`,
default Sunday 03:00 UTC), one `GlueJobOperator` running the maintenance job on the `silver`
database ([../silver/maintenance.md](../silver/maintenance.md)), with `maintenance_arguments`
added to its arguments. With the platform's `dag_bucket` its YAML is written to
`<dag_prefix>/iceberg_maintenance.yaml`, next to the pipelines'; it is also output as
`maintenance_dag_yaml`. `create_maintenance_dag = false` (or no maintenance job) leaves it out.
It needs no pool and no scaffolding beyond the loader; attach the platform's
`maintenance_airflow_policy_json` to the Airflow role. Its id has no `__`, so it never
collides with a pipeline DAG.

## Checking before apply

`mise run tf:configs` renders every Terraform example's outputs (a plan against the mocked AWS
provider), validates each bronze config with `bronze_api` / `bronze_db` `config.py` and each silver
config with `silver.config`, and loads every DAG YAML with this scaffolding into an Airflow
`DagBag`. It fails on an invalid config, a `DagBag` import error, or a DAG the YAML declares that
dag-factory did not build. It installs the `airflow` uv group and is part of `mise run tf`.
`mise run test:airflow` runs the scaffolding's own tests (`tests/orchestration/test_airflow.py`).
