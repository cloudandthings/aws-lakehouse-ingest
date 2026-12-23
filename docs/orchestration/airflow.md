# Airflow: the scaffolding and the generated DAGs

The `pipeline` Terraform module renders each pipeline's DAGs (a main DAG and a trigger DAG per extra schedule) as
dag-factory 1.1.0 YAML ([terraform/README.md](../../terraform/README.md#the-dags-dag-factory-110));
the files in `src/orchestration/` turn that YAML into DAGs. A pipeline may bring its own DAG file
instead ([a custom DAG](#a-custom-dag)). Why it is built this way:
[design.md](design.md) (O4, O5, O8, O10).

Target: Airflow 3.2 with `apache-airflow-providers-amazon` (9.41.0 or later) and
`dag-factory==1.1.0` installed (the uv group `airflow` pins what the checks use). The DAGs have
been loaded into a local `DagBag` only, not run on a real Airflow yet (spike SP2,
[open-items.md](../open-items.md)).

What the Airflow platform provides once, and does for each new data source, is on [../handoff.md](../handoff.md).

## Deploying the scaffolding

`lakehouse_platform` uploads the three files in `src/orchestration/` to `dag_bucket`/`dag_prefix` (default
`dags`) when given `dag_bucket`, beside the `<dag_prefix>/<source_id>__<name>.yaml` files the pipeline
modules write, so the scaffolding ships with each release (`airflow_scaffolding_dir` points elsewhere).
Give the same `dag_bucket` and `dag_prefix` to `lakehouse_platform` and every pipeline module.

**A subfolder of a shared DAG folder works.** `dag_prefix` may be a subfolder, even a nested one, of
the DAG folder your Airflow syncs (for example `teams/lake/dags`). Airflow puts only the top DAG folder
on `sys.path`, so the default callables (`lake_airflow.ingest_needed`) would not import from there:
`lake_dags.py` adds its own folder to `sys.path` when it loads, and the callables resolve from the same
copy that ships with the YAML. Airflow parses each DAG file on its own, so a custom DAG file does the
same before `import lake_airflow` ([A custom DAG](#a-custom-dag)). The alternative, a dotted `airflow.*_callable` value that includes the
subfolder, was not taken: it would need every pipeline module to know the layout. The platform's real
layout is unknown; this is a default you may refactor (for example to a package installed on the
workers, with `airflow.ingest_needed_callable` and `airflow.ingest_route_callable` set to its path).

| File | What it does |
|---|---|
| `lake_dags.py` | The loader: `load_yaml_dags` over every `*.yaml` under its own folder, with `defaults.yml` merged in. A YAML dag-factory cannot build is logged and skipped, not an import error; `mise run tf:configs` catches it before apply |
| `defaults.yml` | `default_args` for every DAG: `owner` (`data-platform`), `retries` (1), `retry_delay` (5 minutes). A DAG's own keys win. Only `*.yaml` files are DAG files, so the `.yml` name keeps it out |
| `lake_airflow.py` | The `ingest_needed` callable, imported from the DAGs folder by its dotted path `lake_airflow.ingest_needed` (`airflow.ingest_needed_callable`), and `ingest_route` (`airflow.ingest_route_callable`), the branch from `ingest_needed` to the drain loop or a db state machine. Also `pipeline_dag_args` and `pipeline_tasks`, which a [custom DAG](#a-custom-dag) builds the standard tasks with |

Change `owner` or the retries in `defaults.yml` to suit. A retry re-invokes the ingest Lambda
(an incremental pipeline resumes from the state in bronze) or re-runs a silver job for the same
run date. A Glue task (silver, maintenance) waits its run's whole Glue timeout plus 15 minutes, and
a retry reattaches to its earlier run while that run is still going rather than starting a second
one ([design.md O17](design.md#o17-a-glue-task-waits-out-its-run-and-never-starts-a-second-one)). Every other `*.yaml` in the folder is also read as a dag-factory file, so give
the pipeline DAGs a folder of their own.

For each data source and pipeline also:

- import the **pools** (below), or create each data source's **pool** in Airflow by hand:
  `ingest__<source_id>`, with the `slots` and
  `include_deferred` of the data_source module's `pool` output (the examples output `pools`).
  Every ingestion task of every pipeline of the data source runs in it (a drain loop or a state
  machine holds its slot while deferred), so `max_concurrency` bounds how many run against the
  source at once. Each pipeline with silver also has its own **silver pool**
  `silver__<source_id>__<name>` (1 slot: one writer per silver table; `include_deferred`, so the
  silver task holds its slot while its Glue wait is deferred), from the pipeline module's
  `silver_pool` output (the examples' `pools` output lists them too).

  **Importing the pools.** With a `dag_bucket`, each data source writes its ingest pool to
  `<dag_prefix>/ingest__<source_id>.pools.json` and each pipeline with silver (a keys pipeline
  has none) its silver pool to `<dag_prefix>/silver__<source_id>__<name>.pools.json`, in the
  format `airflow pools import` reads (`{"<pool>": {"description", "slots", "include_deferred"}}`;
  unlimited ingest is `slots = -1`). The files sit beside the DAGs and are not DAG files, so the
  DAG sync can leave them. Import them file by file after syncing them down
  (`airflow pools import ingest__vendor.pools.json`), or merge them into one file first (each
  file is one JSON object keyed by pool name, so `jq -s add *.pools.json > pools.json`) and
  import that once. Importing is an upsert: re-run it after a `max_concurrency` change. Import
  before unpausing a DAG: a task whose pool does not exist waits without an error.
- attach the `airflow_policy_json` outputs (the data source's, and a pipeline's own when it has custom
  ingestion or a custom Glue job) and `lakehouse_platform`'s `platform_airflow_policy_json` (the shared
  silver job every standard silver task runs, and the maintenance job) to the Airflow role
  ([terraform/README.md](../../terraform/README.md#the-airflow-role)).

## Params

A pipeline's main DAG `<source_id>__<name>` has `run_date` (`YYYY-MM-DD`, default empty). Every
templated field uses `params.run_date or dag_run.run_after.strftime('%Y-%m-%d')`: the given date, else
the UTC date of the run. It reaches ingestion as `partition_date` and the Glue run as `--partition_date`.
Manual runs (backfills, ad hoc full reloads, re-runs) are runs of this same DAG with these params; a
scheduled run takes the defaults (the schedule's mode, loop and page size):

| Param | Default | Meaning |
|---|---|---|
| `mode` | the schedule's mode, else `incremental` (`full` for a snapshot table) | `incremental`, `full` or `backfill` (the choices the table supports): the bronze mode to ingest, and the `mode=` folder silver reads |
| `window_start`, `window_end` | empty | `mode=backfill`: the window, ISO-8601 or an integer cursor (end exclusive) |
| `force_ingest` | `false` | Ingest even though `run_date` is earlier than the run's own date |
| `loop` | the schedule's | Only a pipeline with a looping schedule. Drain an incremental run through the data source's drain loop (ignored for any other mode) |
| `page_size` | the schedule's | db with a paged-snapshot state machine. `mode=full`: rows per page of a paged snapshot, run in parallel through the state machine (ignored for any other mode) |
| `windows` | empty | db with a windowed-backfill state machine. `mode=backfill`: split the table's whole cursor range into this many windows and run them in parallel through the state machine. Needs no `window_start`/`window_end` |

When the pipeline can loop, page or window, an `ingest_route` task (`BranchPythonOperator`) follows
`ingest_needed`: `ingest_route(mode, windows, window_start, window_end, loop, page_size)` returns
`ingest_windows` when `windows` is set, `ingest_snapshot` for a `full` run with `page_size`,
`ingest_loop` for an `incremental` run with `loop`, else `ingest` (invoke the function once). A
`windows` it cannot run (another mode, a window bound set, not a positive integer) or a `page_size`
that is not a positive integer fails the task. The silver task waits for whichever ingest ran
(`none_failed`).

An extra schedule's trigger DAG `<source_id>__<name>__<key>` starts the main DAG with
`conf = { mode, loop, page_size }` (`loop` when anything loops, `page_size` when set); the main DAG's `max_active_runs = 1` queues a triggered run behind
an active one, so a table never ingests twice at once.

## Re-runs

`ingest_needed(run_date, run_after, force_ingest)` is a short-circuit. The DAG passes the run's
`dag_run.run_after` (ISO 8601) as `run_after`; its date is the run's own date, the one an empty
`run_date` falls back to. It returns false (skip ingest) only when `run_date` is earlier than that
date and `force_ingest` is off; it never looks at the clock, so a run queued or retried past
midnight UTC still ingests. When it skips, the silver tasks still run (`trigger_rule: none_failed`)
against that date's bronze. An unreadable `run_date`, `run_after` or `force_ingest` fails the task
rather than skipping. A custom `airflow.ingest_needed_callable` receives the same three keyword
arguments.

- **Clear a run (any day, with an empty `run_date`):** re-ingests under the run's own date and
  re-runs silver. Harmless: bronze is append only and silver deduplicates.
- **Trigger with an earlier `run_date`:** re-runs silver only. An incremental ingest now would land
  today's changes under the old date.
- **Re-land a past date's `full` snapshot:** trigger `<source_id>__<name>` with `mode=full`,
  that `run_date` and `force_ingest` on.
- **Backfill:** trigger `<source_id>__<name>` with `mode=backfill` and the window (one
  invocation), or, with a windowed-backfill state machine, with `windows` (the
  table's whole cursor range in parallel windows). Leave `run_date` empty (today), so ingestion
  runs; the backfill lands under today's date and silver reads it from there.

## Assets

Each pipeline's silver task emits an Airflow Asset for its table: name `silver.<source_id>__<name>`, URI
`iceberg://glue_catalog/silver/<source_id>__<name>`. A downstream (gold) DAG schedules on it
with both: `schedule=[Asset(name="silver.<source_id>__<name>", uri="iceberg://glue_catalog/silver/<source_id>__<name>")]`
(`airflow.sdk.Asset`). The Asset is emitted when the Glue task succeeds, also when ingestion
was skipped.

## A custom DAG

When a pipeline needs tasks the generated DAG does not have (a sensor, an approval gate, a
notification), give it your own DAG file: `dag = { custom = "${path.module}/dags/<source_id>__<name>.py" }`
on its `pipeline` block. Terraform then uploads that file as `<dag_prefix>/<source_id>__<name>.py`
instead of the YAML, and writes the pipeline's spec beside it as `<source_id>__<name>.json`: the
DAG's settings and params, the standard tasks (as dag-factory task entries: the ingest event and
its target, the route, the silver job and its arguments, the waits), the ingest and silver pools
and the silver Asset. Everything else about the pipeline (its functions, silver job, pools,
policies) is as for any pipeline. Why: [design.md O19](design.md#o19-a-custom-dag-the-operators-python-file-fed-the-standard-spec).

Build the standard tasks from the spec and add yours around them
(`terraform/examples/api/dags/shopfront__products.py` is a worked example):

```python
import sys
from pathlib import Path

from airflow.sdk import DAG

# The prefix may be a subfolder of a shared DAG folder: find the lake_airflow.py beside this file.
_HERE = str(Path(__file__).resolve().parent)
if _HERE not in sys.path:
    sys.path.insert(0, _HERE)

import lake_airflow  # noqa: E402

SPEC = Path(__file__).with_suffix(".json")  # the spec Terraform writes beside this file

with DAG(**lake_airflow.pipeline_dag_args(SPEC)) as dag:
    tasks = lake_airflow.pipeline_tasks(dag, SPEC)  # {"ingest_needed": ..., "ingest": ..., "silver__<name>": ...}
    my_check = ...                                  # your own task
    tasks["ingest_needed"] >> my_check >> tasks["ingest"]
```

- **`pipeline_dag_args(spec_path)`**: the keyword arguments for `DAG(...)` that make it the
  pipeline's main DAG: `dag_id`, `schedule`, `start_date` (in the schedule's timezone), `catchup`,
  `max_active_runs` (1), `description`, `tags`, `params`, and `default_args` from `defaults.yml`
  beside `lake_airflow.py`, as the generated DAGs get them. Change one with
  `DAG(**{**lake_airflow.pipeline_dag_args(SPEC), "tags": [...]})`; keep `dag_id`.
- **`pipeline_tasks(dag, spec_path)`**: builds the generated DAG's tasks (same operators,
  arguments, pools and dependencies) inside `dag` and returns them by task id. `dag.dag_id` must be
  the spec's, or it raises. A spec param the DAG does not declare is added to it, since the tasks'
  templates read the params.
- **The DAG id is `<source_id>__<name>`, and the file holds no other DAG.** Pools, the Asset and
  the run model (`max_active_runs = 1`, the params of manual runs) assume it. `mise run tf:configs`
  fails otherwise.
- **No `extra_schedules`** beside `dag.custom` (a plan error): their trigger DAGs live in the YAML
  the file replaces.
- Put your task where its failure should stop the run. After `ingest_needed`, as above, a re-run of
  a past date's silver (which skips ingest) skips it too; a failed task before `ingest` leaves
  `ingest` and silver `upstream_failed`.

## The maintenance DAG

`lakehouse_platform` renders one more DAG, `iceberg_maintenance`: weekly (`maintenance_schedule`,
default Sunday 03:00 UTC), one `GlueJobOperator` running the maintenance job on the `silver`
database ([../silver/maintenance.md](../silver/maintenance.md)), with `maintenance_arguments`
added to its arguments. With the platform's `dag_bucket` its YAML is written to
`<dag_prefix>/iceberg_maintenance.yaml`, next to the pipelines'; it is also output as
`maintenance_dag_yaml`. `create_maintenance_dag = false` (or no maintenance job) leaves it out.
It needs no pool and no scaffolding beyond the loader; the platform's
`platform_airflow_policy_json` grants the Airflow role the maintenance job. Its id has no `__`, so it never
collides with a pipeline DAG.

## Checking before apply

`mise run tf:configs` renders every Terraform example's outputs (a plan against the mocked AWS
provider), validates each bronze config with `bronze_api` / `bronze_db` `config.py` and each silver
config with `silver.config`, and loads every DAG YAML with this scaffolding into an Airflow
`DagBag`, and every custom DAG with its spec beside it (the examples' `custom_dags` output). It fails
on an invalid config, a `DagBag` import error, a DAG the YAML declares that dag-factory did not
build, or a custom DAG file that does not define exactly one DAG, `<source_id>__<name>`. It installs the `airflow` uv group and is part of `mise run tf`.
`mise run test:airflow` runs the scaffolding's own tests (`tests/orchestration/test_airflow.py`).
