# The bronze contract

What silver (and anyone else reading bronze) can rely on, for both packages. The
per-package detail is in [api/](api/) and [db/](db/); the reasons are in
[api/design.md](api/design.md) and [db/design.md](db/design.md). A custom-ingestion
function must land the same; its own rules are in [Custom ingestion](#custom-ingestion).

## Paths

```
<bucket_url>/<dataset_name>/<name>/year=YYYY/month=MM/day=DD/mode=<mode>/<load_id>.<file_id>.parquet
<bucket_url>/<dataset_name>/_dlt_loads/<pipeline_name>__<load_id>.jsonl          completed loads
<bucket_url>/<dataset_name>/_dlt_pipeline_state/...                              cursor state (dlt-owned)
<bucket_url>/<dataset_name>/_manifests/<name>/<snapshot_id>.json                 db: full-snapshot manifests
<quarantine_url>/_quarantine/<pipeline_name>/<endpoint>/year=/month=/day=/<ts>_page<N>.body + .meta.json   api: broken pages
```

- `<name>` is the configured resource (api) or table (db) `name`.
- The date is the run's **`partition_date`** (`YYYY-MM-DD`), which every event of both
  Lambdas accepts, in every mode. Absent, it is the UTC date when the invocation starts.
  A future date fails with `ConfigError`; a past date is allowed (a re-run for its date).
  The whole run lands under that one date, even if it crosses midnight, so a reader
  addresses one `{name, partition_date, mode}` folder directly.
- Backfills are dated by `partition_date` too (the run date), not by the window start.
- Every page of a planned db snapshot carries the plan's `partition_date` (the date
  `plan` was given, or its own today), so a snapshot whose pages cross midnight stays
  in one folder.
- A day with no data has no prefix. Treat a missing path as "nothing to do".
- Quarantined pages sit under `quarantine_url` (default: `bucket_url`), outside the
  dataset. `<endpoint>` is the request path with `/` as `_`, and the date is the UTC day
  the page was received, not `partition_date`.
- Parquet is zstd-compressed by default (`parquet_compression`).
- dlt's own tables (`_dlt_loads`, `_dlt_pipeline_state`, `_dlt_version`) ignore the
  layout and sit flat under the dataset.

## Completeness

| Mode | A data file counts when |
|---|---|
| api, any mode; db `incremental`, `backfill` | its `<load_id>` (the part of the file name before the second-to-last dot) has an entry in `_dlt_loads` with `status = 0` |
| db `full` | its load id is listed in a manifest `_manifests/<name>/<snapshot_id>.json` (`{"table", "snapshot_id", "load_ids", "written_at"}`). A single-invocation `full` run writes the manifest itself on success; a paged snapshot gets it from `finalize`. A `full` load without a manifest is an incomplete snapshot and must be ignored. |

Silver must skip any other file: it belongs to an in-flight or failed load and will be
picked up later.

These rules are `bronze.common.completeness`: silver's readers, the
[landing writer and `bronze:check`](#landing-writer-and-bronzecheck) all take them from
there.

## Append-only, at-least-once

Bronze is **append-only**. Every resource uses `write_disposition="append"`, and there
is deliberately no way to configure `replace`: a `replace` load deletes the whole table
folder, including other `mode=` partitions.

Delivery is **at-least-once**: updated records, overlapping backfill windows, inclusive
API `since` filters and db `lag` windows all re-land rows. Silver deduplicates on the
silver config's `key` and `cursor`, ties going to the latest landing time; how each
`write_mode` applies them is in [silver/scd2.md](silver/scd2.md):

- api: `key` and `cursor` are columns parsed from `payload` (not `record_id` or
  `updated_at_utc`); the landing time is `fetched_at`.
- db: `key` and `cursor` are silver columns mapped from source columns (normally the
  table's `primary_key` and cursor column); the landing time is `_extracted_at`. With
  `cursor.lag`, dlt deduplicates nothing, so **every incremental run re-lands every row
  in its lag window** (`[last cursor - lag, ...)`) and identical row versions repeat
  across loads. Without `lag`, dlt deduplicates at the cursor boundary by `primary_key`.

## State identity

`pipeline_name`, `dataset_name` and `bucket_url` together identify a pipeline's cursor
state. Changing any of them silently restarts every cursor from its `initial_value`.
One concurrent run per pipeline name: two concurrent runs both read state, and the last
writer wins (see [deployment.md](deployment.md#orchestration)).

## API rows (`bronze_api`)

One row per API record.

| Column | Type | Meaning |
|---|---|---|
| `endpoint` | string | Request path as configured |
| `url` | string | Full URL fetched, query included; a query `api_key` value is `REDACTED` |
| `status` | int32 | HTTP status |
| `content_type` | string | Response `Content-Type` |
| `fetched_at` | timestamp (UTC) | When the page was received |
| `page_seq` | int32 | 1-based page number within this run and endpoint |
| `record_index` | int32 | 0-based position in the page's records array |
| `record_id` | string | Value at `id_path` (null if not configured or bad) |
| `payload` | string | **The record's JSON text, verbatim** |
| `payload_raw` | binary | Whole response body, only when it is not valid UTF-8 (then `payload` is null) |
| `error` | string | Null for good rows; otherwise why the row is suspect |
| `updated_at_utc` | timestamp (UTC) | Parsed cursor; what dlt's incremental tracks. Null on error rows |

`(file, page_seq, record_index)` identifies a row exactly. Silver points back to bronze
by load only: every silver row and quarantined row carries `_bronze_load_id`. The same
record lands again when it is updated, when backfill windows overlap, and when the
API's `since` filter is inclusive. Rows with `error` set are
described in [api/broken-responses.md](api/broken-responses.md).

Bronze is verbatim per *record*, not per *response*: top-level response fields
(`pagination`, totals) and the whitespace between records are not kept
([api/design.md](api/design.md#8-limitations-and-risks)).

## Database rows (`bronze_db`)

The source columns, with their source names (case, spaces and dashes kept) and the
backend's types, plus `_extracted_at` (`timestamp[us, UTC]`, the run start). A source
column named `_extracted_at` is rejected. The Parquet type each source type lands as,
per backend and engine, is in [db/types.md](db/types.md).

- **Naive timestamps stay naive.** A source timestamp without a time zone lands as a
  naive Parquet timestamp: no shift, no UTC label. Interpret it with the config's
  `connection.naive_timezone` (default `UTC`). `naive_timezone` converts only cursor
  bounds (`cursor.initial_value`, event window bounds, `plan` output) between UTC and
  the source's wall clock; data values are never touched. Set it to what the source
  database's naive columns mean, or incremental windows will be off by the offset.
- **Types never change within one `name`.** A new source column lands. A type change
  on an existing column (including a decimal precision or scale change) fails the run
  and lands nothing. Fix the source, or land the table under a new `name`.
- **The backend is part of the type.** The two backends produce different Arrow types
  (integer widths, `binary` vs `large_binary`, every decimal). A backend change since
  the last successful run fails with `BackendChanged`, so **switching backend means a
  new table `name`** (a new bronze prefix; silver unions old and new).

## Custom ingestion

Custom ingestion is for anything the standard function of its kind cannot do: an
authentication or pagination it does not handle, code migrated from an existing codebase, an
ingestion longer than 15 minutes, or one already orchestrated by Step Functions. What it
runs on is up to the author; what it lands is not. Silver and the DAG cannot tell a custom
function from a standard one and do not try: silver reads the table with its data source's
`kind` reader, whoever wrote it. The rules below are the whole contract, split into what
silver **must** find ([Must](#must)) and what a reader of the table **should** find
([Should](#should)). The modules build nothing for the function and ship no base image; the
[landing writer and `bronze:check`](#landing-writer-and-bronzecheck) land a load by the
must rules and show what silver would read of it. [custom.md](custom.md) is the step-by-step
guide, with a template in `templates/custom/`.

A pipeline declares it with `bronze = { custom = { ... } }`, with exactly one of three runtimes:
`function_arn` (an existing Lambda function, with `timeout_s`), `package` (a zip the pipeline
deploys as a function, with `timeout_s`) or `state_machine_arn` (an existing state machine, with
`timeout_min`: the DAG starts an execution with the same event as its input, deferred, and a
succeeded execution is a finished ingestion; draining and retries are the state machine's, so
`loop = true` is rejected), plus `config` (see [terraform.md](terraform.md)). Below, `<name>` is the pipeline's `name` (the
table), `<source_id>` the data source's.

**Event in.** The pipeline's main DAG invokes the function synchronously (and, with
`loop = true`, the data source's drain loop invokes it repeatedly) with:

| Key | Value |
|---|---|
| `source_id` | the data source's `source_id` |
| `table` | the pipeline's `name` |
| `bronze_root` | where bronze lands (the lake's bronze root, e.g. `s3://<bucket>/bronze`) |
| `mode` | `incremental`, `full` or `backfill` |
| `window_start`, `window_end` | `backfill`: the window, ISO-8601 or an integer cursor, start inclusive, end exclusive; otherwise null |
| `partition_date` | the run date, `YYYY-MM-DD`: the date folder everything lands under |
| `config` | `bronze.custom.config`, verbatim. It holds `{"env": ...}` / `{"secret_id": ...}` secret references, never values: resolving them is the function's job |

The data source's connection is not sent. A mode the function does not support must
fail the invocation. The DAG waits `timeout_s` plus a minute and never retries the
invocation, so set the function's own timeout to `timeout_s`.

**Response out.** `{"load_ids": [...], "time_limited": <bool>, "cut_short": <bool>}`,
all three always present. `time_limited` is true when a time budget applied to the run;
`cut_short` is true only when that budget stopped it early, leaving work behind. The drain
loop re-invokes while `cut_short` is true: a run that was not cut short is **drained**,
whatever rows it landed (a function that never returns `cut_short = false` fails the loop
at its iteration cap). Any other keys are ignored (the standard functions also return
`is_empty`, true when no rows landed; it decides nothing). A failure raises: the invocation
fails, and so does the task.

### Must

What silver depends on. Break one and silver skips or misreads the load, silently.

**Paths and file names.** Data files go to

```
<bronze_root>/<source_id>/<name>/year=YYYY/month=MM/day=DD/mode=<mode>/<load_id>.<file_id>.parquet
```

with the date from the event's `partition_date` and the event's `mode`, whatever the
run's wall clock says. A `load_id` is the run's start as Unix seconds with a fractional
part, digits on both sides of one dot (`1795437864.2080688`), unique within
`<bronze_root>/<source_id>/` and never reused; one run may write several loads. A
`file_id` is letters, digits, `_` or `-` (no dot), unique within its load.

**Completeness.** A load counts only once its `_dlt_loads` entry exists:
`<bronze_root>/<source_id>/_dlt_loads/<source_id>__<name>__<load_id>.jsonl`, one JSON
line `{"load_id": "<load_id>", "status": 0, "inserted_at": "<ISO-8601 UTC>"}`, written
**after** every data file of the load is in place. A failed load writes no entry, so
its files are ignored.

**Columns, by the data source's kind.** A column's type never changes within one `<name>`.
(On a data source with no connection, `kind` only chooses this row format: `kind = "db"` lands
typed Parquet whatever the source really is.)

- api: the columns silver reads from [API rows](#api-rows-bronze_api) (`RECORD_SCHEMA` in
  `src/bronze/api/envelope.py`): `payload` (the record's JSON text), `payload_raw`, `error`,
  `record_id` and `fetched_at` (the page's arrival time). Land all twelve of `RECORD_SCHEMA`'s
  columns and types: the writer does not check them, and silver reads these five.
- db: as [Database rows](#database-rows-bronze_db): the source columns with their source
  names and types, plus `_extracted_at` (`timestamp[us, UTC]`, the run start). Naive
  timestamps stay naive.

**db `full` loads need a manifest.** For a db data source, every `full` run writes
`<bronze_root>/<source_id>/_manifests/<name>/<snapshot_id>.json`
(`{"table", "snapshot_id", "load_ids", "written_at"}`) listing all of the snapshot's
loads, after all of them completed. Silver ignores an unlisted `full` load.

**Append-only, at-least-once.** Only ever add objects: never overwrite or delete a data
file, a `_dlt_loads` entry or a manifest, yours or another pipeline's. Landing a record
twice is fine (silver deduplicates on its `key` and `cursor`); losing one is not.

### Should

What makes the table readable and debuggable by people, and keeps api silver as the standard
function's would be. Nothing in silver breaks without them.

- **Provenance columns** (api: `endpoint`, `url`, `status`, `content_type`, `page_seq`,
  `record_index`, `updated_at_utc`): they say where each record came from and let you trace
  a row back to a response.
- **The api record's JSON cut verbatim** into `payload`, never parsed and re-serialised, so
  silver sees the vendor's bytes (numbers keep their precision, duplicate keys stay visible).
  A function that parses and re-serialises still works; silver reads what it landed.

### Running it

**State is the function's own.** Cursors, checkpoints and retries are the function's
business: keep them wherever it likes, but never in, or under the name of, another
pipeline's state. The modules guarantee only that one pipeline never ingests twice at
once (its main DAG has `max_active_runs = 1`) and that the data source's ingest pool
bounds how many ingestions run against it.

**What the modules grant, and nothing more.** `lambda:InvokeFunction` on `function_arn`
in the pipeline's `airflow_policy_json` output (plus starting and watching the data
source's drain loop when a schedule loops), and, when a schedule loops, invoke on
`function_arn` for the drain loop's role if the data source created that role (otherwise the
pipeline's `custom_ingest_drain_loop_policy_json` output is that grant, for the IAM repo to add to the role it brought in). The
function's execution role, its S3 access to `<bronze_root>/<source_id>/`, its secrets,
networking and reserved concurrency are the author's.

**A zip the pipeline deploys.** Instead of `function_arn`, `package = { zip_path, zip_sha256,
handler, runtime, role_arn, memory_mb?, architecture?, environment?, vpc? }` (`zip_sha256` is
`filebase64sha256(zip_path)`; `memory_mb` defaults to 512, `architecture` to `arm64`) makes the
pipeline deploy the function `ingest-<source_id>-<name>` from a zip you built, with the same log
group, error alarm and event invoke config as the standard functions. The DAG invokes it exactly
as it invokes a `function_arn`, and `timeout_s` (at most 900) sets the function's timeout. The
modules attach nothing to `role_arn`: the pipeline's `custom_ingest_role_policy_json` output is
the policy the IAM repo grants it (its logs, and listing and writing the table's folder, its
`_dlt_loads` entries and its `_manifests`); add what your code needs besides (secrets, a KMS key). `page_size` and `windows` (the
paged-snapshot and windowed-backfill state machines) need the standard function and are
rejected on a custom pipeline. For a `state_machine_arn` the grants are `states:StartExecution` on it and
`states:DescribeExecution` on its executions; its role and everything it calls are the author's.

### Landing writer and `bronze:check`

**The landing writer** (`bronze.common.landing.land`, pyarrow and fsspec only, no dlt)
lands one load by the rules above: give it the event's `bronze_root`, `source_id`, `table`,
`mode` and `partition_date`, the data source's `kind`, and the rows as Arrow tables (one
data file each; a generator is written as it yields). It writes the data files, then the
`_dlt_loads` entry, then, for a db `full` load, a manifest listing the load, and returns
the `load_id` for the response's `load_ids`. If the rows raise midway, the load writes no
entry and no manifest, so silver ignores its files. The writer checks paths and markers,
not columns: the rows must already be the kind's. A db snapshot made of several loads
(one per invocation, say) lands each with `manifest=False`, then lists them all with
`write_manifest(bronze_root, source_id, table, new_snapshot_id(now), load_ids)` once every
one has landed, as bronze_db's `finalize` does. Packaging it (`src/bronze/common/` copied into the
function's zip, with pyarrow and fsspec, plus s3fs for S3) is the author's job.

```python
from bronze.common.landing import land

landed = land(event["bronze_root"], event["source_id"], event["table"], tables,
              kind="db", mode=event["mode"], partition_date=event["partition_date"])
return {"load_ids": [landed.load_id], "time_limited": False, "cut_short": False}
```

**`mise run bronze:check`** reports what silver would read from one
`{table, partition_date, mode}` folder, with the same completeness rules: the completed
loads, each ignored file and why (a bad name, no `_dlt_loads` entry, no manifest), the row
count, and the columns with their Arrow types. Use it to explain a silver run that found
nothing to do.

```sh
mise run bronze:check s3://lake/bronze core_banking transactions 2026-11-20 full --kind db   # --json for JSON
```
