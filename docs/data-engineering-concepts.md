# Data engineering concepts used here

Data engineering has many patterns, and they often disagree: raw or typed landing, ETL or
ELT, overwrite or append, SCD1 or SCD2, exactly-once or at-least-once. This page names the
ones this repo implements, the choice it makes where there is a choice, and what it
deliberately does not do. It is a map: each section ends with links to the operator doc
(what the code accepts) and the design doc (why, and the evidence).

If you only read one part, read [At a glance](#at-a-glance).

## At a glance

| Concept | What this repo does | Section |
|---|---|---|
| Medallion layers | Bronze (raw, S3 Parquet) and silver (cleaned history, Iceberg). Gold lives in another repo. | [1.1](#11-medallion-layers) |
| ETL or ELT | ELT: land first, transform in Spark later | [1.2](#12-elt-land-first-transform-later) |
| Lakehouse | Open formats on S3 (Parquet, Iceberg v2), Glue Data Catalog, serverless compute | [1.3](#13-lakehouse-on-open-formats) |
| Pipeline definition | Config-driven: one pipeline per table (one bronze config, at most one silver config); custom ingestion or a custom Glue job when config is not enough | [1.4](#14-config-driven-pipelines-with-an-escape-hatch) |
| Source of truth | Terraform renders every runtime config and every DAG | [1.5](#15-infrastructure-as-code-is-the-source-of-truth) |
| Raw fidelity | API: each record's JSON text, byte for byte. Database: typed columns, source names kept | [2.1](#21-what-raw-means-per-source) |
| Schema on read or write | API bronze is schema-on-read; database bronze is schema-on-write under a frozen-type contract | [2.2](#22-schema-on-read-schema-on-write-and-schema-contracts) |
| Incremental loads | Query-based, by a cursor column (high-water mark) kept in dlt state | [2.3](#23-incremental-extraction-with-a-cursor) |
| Late source updates | Optional `lag` lookback window; inclusive lower bounds | [2.4](#24-lookback-windows-and-boundary-ties) |
| Loads per mode | `incremental`, `full` (snapshot), `backfill` (bounded window, stateless) | [2.5](#25-three-load-modes) |
| Delivery guarantee | At-least-once into bronze; deduplication happens in silver | [2.6](#26-at-least-once-delivery) |
| Bronze mutability | Append-only and never expired: bronze is the replayable source of truth | [2.7](#27-append-only-immutable-bronze) |
| Partitioning bronze | By the run's logical date and mode, not by event time | [2.8](#28-partition-by-run-date-not-event-date) |
| Completeness | A file counts only when its load is committed (`_dlt_loads`) or listed in a snapshot manifest | [2.9](#29-completeness-markers) |
| Pipeline state | Stored with the data in S3, restored every run; compute is stateless | [2.10](#210-state-lives-with-the-data) |
| Large reads | Keyset (seek) pagination; offset paging only for snapshots without a usable key | [2.11](#211-chunking-large-reads-keyset-over-offset) |
| Long loads | Time-budgeted split loading, re-invoked by a drain loop | [2.12](#212-resumable-loads-time-budgets-and-the-drain-loop) |
| Validation | Strict configs and a preflight on every run: fail before extracting | [2.13](#213-fail-fast-validation-before-extraction) |
| Bad input | Stop on a broken page, keep a bad record; quarantine the evidence | [2.14](#214-bad-input-stop-the-page-keep-the-record) |
| Time zones | Cursors compared in UTC; naive source timestamps stay naive | [2.15](#215-time-zones) |
| Silver history | SCD2 by default; SCD1 and append available | [3.2](#32-write-modes-scd2-scd1-append) |
| Change detection | A row hash over configured columns; noisy columns excluded | [3.3](#33-change-detection-with-a-row-hash) |
| Late data in silver | Rebuild the timeline of every touched key, then MERGE | [3.5](#35-late-and-out-of-order-data) |
| Deletes | Tombstones from full snapshots, `soft_delete` expressions, a snapshot guard | [3.6](#36-deletes-tombstones-soft-deletes-and-the-snapshot-guard) |
| Idempotency | Every silver run can be repeated; a no-op run writes nothing | [3.7](#37-idempotent-re-runnable-transforms) |
| Schema evolution | Additive only, explicit in config; type changes fail | [3.8](#38-explicit-columns-additive-schema-evolution) |
| Bad rows in silver | Quarantine table, `_rescued_data`, `_unknown_keys` | [3.9](#39-bad-rows-quarantine-rescued-data-unknown-keys) |
| Table maintenance | Weekly compaction, snapshot expiry, orphan-file cleanup | [4.3](#43-table-maintenance) |
| Run date | One logical date per run, passed to every component | [5.1](#51-one-logical-run-date) |
| Re-runs | Ingest only for the run's own date; earlier dates re-run silver only | [5.2](#52-re-runs-ingest-only-for-the-runs-own-date) |
| Concurrency | One writer per pipeline name; one silver writer per table; a budget of concurrent ingestions per data source | [5.3](#53-single-writer) |
| Scheduling | Airflow DAGs; Step Functions only for multi-invocation ingestion; data-aware triggers through Assets | [5.4](#54-orchestration-split-airflow-and-step-functions) |

## 1. Architecture

### 1.1 Medallion layers

The medallion architecture splits a lake into layers of increasing refinement: **bronze**
(data as the source sent it), **silver** (cleaned, typed, deduplicated, conformed) and
**gold** (business-level aggregates and models).

- **Bronze** is written by two dlt-based Lambda functions: `bronze_api` for REST APIs and
  `bronze_db` for relational databases. It keeps what the source sent and adds only
  landing metadata.
- **Silver** is written by one shared Spark job on Glue, `silver_glue`. One bronze table
  becomes one silver table, `silver.<source_id>__<table>`, with history.
- **Gold** is out of scope. Nothing here creates a gold prefix, database or permissions.
  The maintenance job can be pointed at a gold database (`--database gold`), and every
  silver task publishes an Airflow Asset that gold DAGs can trigger on.

More: [bronze-contract.md](bronze-contract.md), [silver/design.md](silver/design.md#requirement).

### 1.2 ELT: land first, transform later

ETL transforms data on the way in; ELT lands it first and transforms it where it is
stored. This repo is ELT. Ingestion does no business transformation, so a parsing or
modelling mistake in silver is fixed by re-running silver over bronze, not by asking the
source again.

The API side takes this furthest: bronze keeps each record's JSON text and silver parses
it. dlt's default behaviour (flattening, renaming keys, coercing types to the first one
seen, rewriting timestamps to UTC, dropping nulls) is a transform on the way in, and it
is bypassed.

More: [api/design.md §2–§3](api/design.md#2-what-dlt-does-to-an-api-payload-by-default-verified).

### 1.3 Lakehouse on open formats

A lakehouse stores tables as open files on object storage and adds a table format and a
catalog on top, so many engines can read the same data.

- Bronze is plain **Parquet** (zstd) on S3, addressed by path, with no catalog.
- Silver is **Apache Iceberg format v2** in the Glue Data Catalog database `silver`, so
  Spark, Athena and other engines read it. v2, not v3: Athena cannot read v3.
- Compute is serverless and per run: Lambda for ingestion, Glue (Spark 4.1) for silver.
  Nothing runs between runs.

More: [silver/design.md S6](silver/design.md#s6-iceberg-v2-one-database-one-bucket),
[deployment.md](deployment.md#lakehouse-platform).

### 1.4 Config-driven pipelines with an escape hatch

A metadata-driven (config-driven) pipeline is generic code steered by a document per
table, instead of code per table. A **data source** (one access path to a source system) holds the
connection and the shared function; a **pipeline** is one table of it.

- One **bronze config** per pipeline: the data source's connection plus the table's endpoint or
  query, cursor and chunking. Strict: an unknown key fails.
- One **silver config** per pipeline: columns, key, cursor, write mode, filters, derived
  columns. One shared Glue job runs every silver config.
- When config cannot express a table's bronze (an API the shared function cannot authenticate against
  or paginate, migrated code, a run longer than 15 minutes), the pipeline points at **its own Lambda
  function, zip package or state machine** (custom ingestion), which must follow the must rules of
  the contract so silver reads what it lands ([bronze-contract.md](bronze-contract.md#custom-ingestion),
  [custom.md](custom.md)).
- When config cannot express a table's silver, the pipeline gets **its own Glue job**. That job
  receives the same arguments and imports the same library (the completeness-aware
  reader, the SCD2 merge, the quarantine writer), so it keeps the same guarantees.
  A plug-in hook inside the shared job was rejected.

**Cleaning and conforming in silver.** Cleaning changes one column's value in place (trim,
case, sentinels to null, value maps, date formats, a source time zone) through config keys, before
the key and cursor checks, so `" abc"` and `"ABC"` are one entity. Conforming builds a new column
from fields of the same row (`derived`); business rules and anything reading other rows belong in
gold or a custom job. Changing a rule changes `_row_hash`, so it opens `scd2` versions.
See [silver/configuration.md](silver/configuration.md#column-cleaning) and
[silver/design.md S12](silver/design.md#s12-column-cleaning).

More: [api/configuration.md](api/configuration.md), [db/configuration.md](db/configuration.md),
[silver/configuration.md](silver/configuration.md), [silver/design.md S1](silver/design.md#s1-one-shared-job-one-custom-job-per-exception).

### 1.5 Infrastructure as code is the source of truth

A data source is one Terraform block (the `data_source` module, `kind = "api"` or `"db"`) and each
of its tables a `pipeline` block. Terraform renders every runtime document from them: the bronze config
(inline in the event its DAG sends), the silver config (into the Glue job arguments), and the
Airflow DAG YAML. Each runtime still validates its own config, and `mise run tf:configs`
runs those validators on the rendered documents before anything is applied.

More: [orchestration/design.md O1](orchestration/design.md#o1-terraform-is-the-source-of-truth),
[terraform/README.md](../terraform/README.md).

## 2. Landing data in bronze

### 2.1 What "raw" means per source

"Raw" means different things to different teams: the exact response bytes, the parsed
records, or source rows with their types. Each source type here picks the strongest form
it can keep without a second writer.

- **API: verbatim per record.** One bronze row per API record. `payload` is the record's
  JSON text, sliced from the response body: same bytes, key order, number literals and
  escapes. Every JSON parser loses something (big integers, `NaN`, duplicate keys,
  precision, invalid UTF-8), and each loses something different, so bronze stores text
  and lets each consumer choose its parser.
- **Database: typed rows.** Source column names exactly as the source has them, types as
  the extraction backend returns them, plus `_extracted_at`. A database already has a
  schema, so there is no text to preserve.
- **Record grain, not page grain.** Storing one row per API page was rejected: incremental
  filtering per page silently drops in-window records on a page that straddles a
  backfill boundary.
- What is not kept: top-level response fields (pagination, totals) and the whitespace
  between records. A per-vendor raw-response zone is the documented add-on if an audit
  ever needs them.

More: [bronze-contract.md](bronze-contract.md), [api/design.md §3–§5](api/design.md#3-why-bronze-keeps-text-not-parsed-values-verified),
[db/design.md D2](db/design.md#decisions).

### 2.2 Schema-on-read, schema-on-write and schema contracts

Schema-on-read stores data untyped and applies a schema when reading; schema-on-write
types it on the way in. A schema contract decides what happens when the incoming shape
changes.

- **API bronze is schema-on-read.** Its row schema is fixed (metadata plus `payload`
  text), so a vendor adding, removing or retyping a field never breaks ingestion. Silver
  applies the schema.
- **Database bronze is schema-on-write with a contract**: new tables and columns
  `evolve`, but `data_type` is `freeze`. A new source column lands; a type change on an
  existing column (including a decimal precision change) fails the run and lands
  nothing. The fix is to land under a new table `name`, so one bronze folder never
  holds two types for one column.
- The extraction backend (ConnectorX or a traditional driver) is part of the type, so
  switching backend is also a new `name`. There is no silent fallback from one backend
  to the other.

More: [db/design.md D3–D6](db/design.md#decisions), [db/types.md](db/types.md).

### 2.3 Incremental extraction with a cursor

Incremental extraction reads only what changed since the last run, tracked by a
**cursor** (also called a high-water mark or watermark): the highest value of a
change-tracking column already loaded.

- The cursor is a column such as `updated_at`, tracked by dlt's `incremental`. Each run
  reads `[last cursor, ...)` and advances the cursor to the highest value it landed.
- This is **query-based** change capture. Log-based CDC (reading the database's
  transaction log) is not used. A consequence: an incremental read cannot see a hard
  delete ([3.6](#36-deletes-tombstones-soft-deletes-and-the-snapshot-guard)).
- Rows with a NULL cursor never match the filter. Database runs count them and report
  `NullCursorRows`; `include_null_cursor` re-reads them every run.
- A cursor far in the future (a `9999-12-31` sentinel) would become the cursor and end
  ingestion. API runs land such a record with `error` set and a null cursor when it is
  more than `max_future_s` past the run start, and count it as `FutureCursorRows`
  ([api/broken-responses.md](api/broken-responses.md)).
- Tables or endpoints without a usable cursor are **snapshot** resources: full loads only.

More: [api/runs.md](api/runs.md), [db/modes.md](db/modes.md).

### 2.4 Lookback windows and boundary ties

Sources commit late (a transaction with an earlier timestamp becomes visible after a
later one) and APIs differ in whether `since` is inclusive.

- **`lag`** (database) steps the lower bound back by a fixed amount, so late commits
  inside the window are read on the next run. With `lag` dlt deduplicates nothing, so
  every run re-lands the whole lag window. That is accepted: silver removes the copies.
- **Inclusive bounds are preferred.** An exclusive `since` misses a record that arrives
  later with exactly the last cursor value. An inclusive one re-lands the boundary
  record, which silver deduplicates.

More: [db/modes.md](db/modes.md#duplicates-from-lag), [api/design.md §5.6](api/design.md#56-cursor-rules-verified).

### 2.5 Three load modes

| Mode | Reads | Cursor state | Typical use |
|---|---|---|---|
| `incremental` | `[last cursor (- lag), ...)` | Read and advanced | The scheduled run |
| `full` | Everything (`[initial_value, run start)` for cursor tables) | Untouched | Snapshot tables; periodic reconciliation; delete detection |
| `backfill` | `[window_start, window_end)` | Untouched | Re-reading a historical period |

- Windows are **half-open**, `[start, end)`, so adjacent windows neither overlap nor
  leave a gap.
- `full` and `backfill` are **stateless**: they never move the cursor, so they can run
  beside the incremental schedule (under their own pipeline name, [5.3](#53-single-writer)).
- Large database snapshots are **paged** by a Step Function (`plan` → pages → `finalize`),
  and large database backfills can be split into parallel windows the same way.

More: [api/runs.md](api/runs.md), [db/modes.md](db/modes.md).

### 2.6 At-least-once delivery

Exactly-once delivery from an arbitrary source is expensive and fragile. This repo takes
**at-least-once** into bronze and makes silver tolerate repeats.

Rows re-land when a record is updated, when backfill windows overlap, when an API's
`since` is inclusive, and on every run inside a `lag` window. Silver deduplicates on the
business key and the cursor, preferring the latest landing (`fetched_at` for API rows,
`_extracted_at` for database rows), and its merges ignore versions it already has.
Deduplicating in bronze instead was rejected: with `lag`, dlt's state would grow with the
number of rows in the lag window.

More: [bronze-contract.md](bronze-contract.md#append-only-at-least-once).

### 2.7 Append-only, immutable bronze

Bronze is only ever appended to. dlt's `replace` write disposition was rejected because
it deletes the whole table folder, including other modes' partitions. Bronze objects are
never expired (they move to S3 Intelligent-Tiering after 30 days): bronze is the
replayable source of truth that silver can always be rebuilt from.

More: [bronze-contract.md](bronze-contract.md#append-only-at-least-once),
[orchestration/design.md O12](orchestration/design.md#o12-bucket-lifecycle-rules).

### 2.8 Partition by run date, not event date

Bronze can be partitioned by when an event happened (event time) or by when it was
loaded (processing time). Here it is the run's **logical date**:

```
<bucket_url>/<dataset_name>/<name>/year=YYYY/month=MM/day=DD/mode=<mode>/<load_id>.<file_id>.parquet
```

- The date is the run's `partition_date`, set once by the orchestrator and passed to every
  invocation. A run that crosses midnight, a paged snapshot and every window of a
  backfill all land under one date.
- Backfills are dated by the run date, not by the window they read.
- `mode=` sits under the date, so a silver run reads exactly one
  `{table, partition_date, mode}` folder: no listing of the whole table and no ledger of
  processed loads.

More: [orchestration/design.md O3–O4](orchestration/design.md#o3-bronze-layout-yearmonthdaymode).

### 2.9 Completeness markers

A reader of files on object storage must not read a load that is still being written or
that failed half way. The usual answer is a commit marker (Hadoop's `_SUCCESS`, a table
format's commit). Bronze has two:

- **`_dlt_loads`**: dlt writes a row per completed load. A data file counts only if its
  load id has `status = 0` there.
- **Snapshot manifests** for database `full` loads: `_manifests/<table>/<snapshot_id>.json`
  lists the load ids of one complete snapshot, written only after every page succeeded.
  A `full` load without a manifest is an incomplete snapshot and is ignored, so silver
  never mistakes half a snapshot for the whole table (and tombstones the rest).

More: [bronze-contract.md](bronze-contract.md#completeness).

### 2.10 State lives with the data

Pipeline state (cursor values, the resolved backend) is stored in the bronze dataset
itself (`_dlt_pipeline_state`), not in a database or in the function.

- Every invocation drops its local working directory and restores state from S3, so a
  warm Lambda container behaves exactly like a cold one.
- Restore takes the newest state attached to a **completed** load (the same `_dlt_loads`
  test as 2.9), so a failed run never advances the cursor; the next run simply retries.
  That includes a run killed after dlt wrote its state but before its `_dlt_loads`
  entry: its state file stays in bronze and is ignored.
- State identity is `pipeline_name` + `dataset_name` + `bucket_url`. Changing any of them
  starts every cursor again from `initial_value`.

More: [bronze-contract.md](bronze-contract.md#state-identity), [api/design.md §5.9](api/design.md#59-state-on-lambda).

### 2.11 Chunking large reads: keyset over offset

- **Stream** (default): one query, ordered by the cursor, streamed in batches.
- **Keyset** (seek) pagination: repeated short queries, each continuing after the last
  row of the previous page (`WHERE (c1, c2) > (:v1, :v2) ORDER BY c1, c2`). Each page is
  an index range scan, no query holds a snapshot or locks for long, and a run can stop
  cleanly between pages.
- **Offset paging** (`ORDER BY ... OFFSET n`) only for big snapshots without a usable
  key. It is not consistent across invocations (rows that change mid-snapshot can be
  duplicated or missed) and deep offsets get slower.
- **Partitioned reads** (parallel connections over an integer column) are opt-in, for
  backfills and snapshots only.

More: [db/modes.md](db/modes.md#chunking-stream-keyset-or-offset-paging), [db/design.md D7–D8](db/design.md#decisions).

### 2.12 Resumable loads: time budgets and the drain loop

A Lambda invocation has a hard time limit. A large incremental load is split across
invocations instead of failing:

- Each incremental run has a **time budget** (the remaining Lambda time minus a safety
  margin). When it runs out, the run stops **between pages**, commits what it landed,
  advances the cursor to there, and reports `cut_short: true`.
- A Step Function **drain loop** re-invokes until a run is **drained**: not cut short,
  whatever rows it landed (a `lag` window or an inclusive `since` re-lands rows on every run).
- This is safe only when rows arrive in cursor order. API endpoints must be declared
  `sorted_ascending`; database reads order by the cursor. A stream that cannot be
  stopped without leaving its query running on the server (ConnectorX, MySQL) is never
  cut: such a table must use keyset.

More: [api/runs.md](api/runs.md#split-loading), [db/modes.md](db/modes.md#time-budget-and-re-invocation).

### 2.13 Fail fast: validation before extraction

- Every config is parsed into strict dataclasses: an unknown or misspelled key fails.
  Terraform renders every deployed config, and `mise run tf:configs` puts the rendered
  configs through the same dataclasses before anything is applied.
- Every database run starts with a **preflight**: reflect the source columns and reject
  types the chosen backend would land wrongly (silent decimal truncation, for example)
  and server versions below the supported minimum. `{"mode": "validate"}` runs the same
  checks without extracting, for onboarding.

More: [db/preflight.md](db/preflight.md), [testing.md](testing.md).

### 2.14 Bad input: stop the page, keep the record

The rule for API responses: **stop when the page is not data; continue when one record
is bad.**

- **Broken page** (not JSON, truncated, records key missing, `null` or duplicated): the
  raw body is written to `_quarantine/` with its metadata, and the run fails. Nothing from
  the run lands and the cursor holds. Skipping the page would advance the cursor past
  records that were never seen. A dead-letter queue that lets the pipeline carry on was
  rejected for the same reason.
- **Bad record** (not an object, id or cursor missing or unparseable): it lands verbatim
  with `error` set, and silver routes it to quarantine. Only a parseable cursor advances
  state.
- A database run fails as a whole, with a typed `errorType` and a metric per failure kind.

More: [api/broken-responses.md](api/broken-responses.md), [db/errors.md](db/errors.md).

### 2.15 Time zones

- API cursors are parsed to UTC before comparison. ISO strings with mixed offsets sort
  wrongly as text (`23:59+02:00` is earlier than `22:30Z`).
- Database timestamps without a time zone stay naive in bronze: no shift and no UTC
  label. `connection.naive_timezone` converts only cursor bounds, never data.
- Silver's Spark session runs in UTC.

More: [bronze-contract.md](bronze-contract.md#database-rows-bronze_db), [db/types.md](db/types.md).

## 3. Building silver

### 3.1 Completeness-aware reads

A silver run reads one bronze folder, `{table, partition_date, mode}`, and within it only
complete loads ([2.9](#29-completeness-markers)). A load still in flight is skipped and
picked up by its own run's silver step. A missing folder means nothing to do.

More: [silver/configuration.md](silver/configuration.md#job-arguments).

### 3.2 Write modes: SCD2, SCD1, append

Slowly changing dimensions (SCD) are the standard ways to handle changing records: type 1
overwrites, type 2 keeps every version with validity dates.

| `write_mode` | Keeps | Use for |
|---|---|---|
| `scd2` (default) | Every version, with `_valid_from` / `_valid_to` / `_is_deleted` | Anything whose history matters (most tables) |
| `scd1` | The current row per key; a strictly newer cursor wins | Reference data where history does not matter |
| `append` | One row per key and cursor, inserted once, never updated | Immutable events and facts |

- The current version has `_valid_to IS NULL`. There is no stored `_is_current` flag:
  it would say the same thing and need updating.
- An SCD2 table also gets a `<table>_current` view (live rows only) on catalogs that
  support Iceberg views.

More: [silver/scd2.md](silver/scd2.md), [silver/design.md S5](silver/design.md#s5-scd2-by-default-idempotent-by-construction).

### 3.3 Change detection with a row hash

A new SCD2 version opens only when the record's content changes. `_row_hash` is a sha256
of the configured columns, excluding metadata columns and any column in `hash_exclude`
(noisy fields such as `last_seen_at`). Because bronze is at-least-once, most incoming rows
are repeats; with an unchanged hash they change nothing.

More: [silver/scd2.md](silver/scd2.md#scd2).

### 3.4 Valid time comes from the source

`_valid_from` is the source's own change time (the configured `cursor`), not the time the
row was loaded. Only snapshot sources without a cursor fall back to landing time
(`fetched_at` / `_extracted_at`). History therefore reflects when things changed at the
source, and a late load does not distort it. This is a single time axis; the landing
time of each version is still traceable through `_bronze_load_id`.

### 3.5 Late and out-of-order data

Rows can reach silver out of order: a backfill of last month after this week's
incrementals, or a late commit picked up by `lag`. Instead of special cases, every run
rebuilds the **whole timeline of each key it touches**: union the key's existing versions
with the new rows, drop repeats by hash, order by `_valid_from`, recompute `_valid_to`
with `lead()`, and MERGE the difference back on (key, `_valid_from`). One code path covers
normal runs, re-runs, backfills and late arrivals. The cost is reading every touched key's
full history, acceptable at daily batch scale.

More: [silver/design.md S5](silver/design.md#s5-scd2-by-default-idempotent-by-construction).

### 3.6 Deletes: tombstones, soft deletes and the snapshot guard

Query-based incremental extraction cannot see a row that was deleted at the source: it
simply stops appearing. So deletes come from two places only.

- **Snapshot diff (tombstones).** In a silver run over a `full` load, every live key
  absent from the complete snapshot gets a tombstone version (`_is_deleted = true`, dated
  by the snapshot's landing time). A key that comes back gets a new live version. The
  snapshot is compared with the keys live when it landed (by bronze load), so re-running
  an old date creates no false deletes.
- **Soft deletes.** `soft_delete` is a Spark SQL expression (`status = 'deleted'`) that
  marks a version deleted, in any mode.
- **Snapshot guard.** A circuit breaker: a snapshot that is empty, or holds fewer keys
  than `snapshot_guard` (default 0.5) times the current live keys, fails the run instead
  of tombstoning. An empty or truncated vendor response must not wipe a table.

- **Keys pipeline.** A source that hard-deletes rows and records nothing gets a second pipeline
  that names its target (`keys_of = module.<pipeline>`) and a weekly schedule. Its bronze is a
  `full` landing of only the target's key columns, with the target's filter; its silver tombstones
  every key live in the target and missing from that snapshot. Both are derived from the target, so
  the filter and the key cleaning cannot drift, and the silver task shares the target's one-slot
  pool so the two never write the table at once. It only tombstones: a recreated key comes back
  through the target's own run. Terraform: [terraform.md](terraform.md#a-keys-pipeline-hard-deletes).

Hard deletes in sources that are only loaded incrementally stay invisible; the docs say
so, and the remedies are a keys pipeline, a periodic `full` run or a soft-delete column.

More: [silver/scd2.md](silver/scd2.md#deletes), [silver/design.md S8](silver/design.md#s8-deletes), [S13](silver/design.md#s13-hard-deletes-from-a-keys-snapshot-through-a-keys-pipeline).

### 3.7 Idempotent, re-runnable transforms

A silver run for a given `{table, partition_date, mode}` can be repeated any number of
times with the same result. Re-running writes nothing when nothing would change (no new
Iceberg snapshot), and quarantine rows carry a deterministic `_reject_id` so a re-run does
not duplicate them. A run that fails part way is simply run again. This is what makes it
safe to retry a task, clear an Airflow run, or re-run silver for a past date. No ledger of processed
loads is kept: the fixed run date plus an idempotent merge make it unnecessary.

More: [silver/design.md S4](silver/design.md#s4-what-a-run-reads-table-mode-partition_date).

### 3.8 Explicit columns, additive schema evolution

- Only columns listed in the silver config reach silver, for both kinds. A new source
  column lands in bronze automatically but reaches silver only when someone adds it to
  the config: silver's schema is a deliberate decision.
- A newly configured column is added with `ALTER TABLE ADD COLUMN`; existing rows read
  null. A changed type or a removed column fails the run (`SchemaChangeError`), the same
  freeze rule as bronze.

More: [silver/configuration.md](silver/configuration.md#schema-evolution).

### 3.9 Bad rows: quarantine, rescued data, unknown keys

Three levels, from "row unusable" to "one field odd":

- **Quarantine table** `silver.<source_id>__<table>__quarantine`: rows that cannot reach
  silver at all (a bronze `error`, a payload Spark cannot parse, a null key or cursor),
  with a `reason` and a pointer back to bronze. Created only when a run has such a row.
- **`_rescued_data`**: a field that is present but fails its cast becomes null and its
  source value is kept in this column (the same idea as Databricks Auto Loader's rescued
  data column).
- **`_unknown_keys`** (API): top-level payload keys that no configured column covers, a
  cheap signal that the vendor added something.

Expressions in `derived` and `filter` run with Spark's ANSI mode on, so a bad cast there
fails the run rather than silently producing null.

More: [silver/configuration.md](silver/configuration.md#quarantine), [silver/design.md S7](silver/design.md#s7-quarantine-only-when-needed).

### 3.10 Lineage back to bronze

Every silver version and quarantine row carries `_bronze_load_id`, the bronze load it came
from. API bronze rows are identified exactly by `(file, page_seq, record_index)`, so any
silver value can be traced back to the record text the vendor sent.

## 4. Table format and storage

### 4.1 Iceberg v2

Iceberg gives silver what plain Parquet folders cannot: atomic commits, `MERGE INTO`,
snapshots (time travel and rollback) and optimistic concurrency.

- The job creates each table on its first run from the config. Terraform owns only the
  database.
- Concurrent writers to one table conflict at commit; commits retry
  (`commit.retry.num-retries` = 20), which is safe because the merge is idempotent.

More: [silver/design.md S6](silver/design.md#s6-iceberg-v2-one-database-one-bucket).

### 4.2 Partitioning SCD2 history

SCD2 tables use Iceberg **hidden partitioning** on `years(_valid_to)` (or `months`).
Every current version has a null `_valid_to`, so it sits in the null partition, and the
common query, `WHERE _valid_to IS NULL`, reads that partition only. History queries prune
by the year a version closed. Closing a version already rewrites its row in the MERGE, so
moving it between partitions costs nothing extra.

More: [silver/design.md S6](silver/design.md#s6-iceberg-v2-one-database-one-bucket).

### 4.3 Table maintenance

Frequent small writes leave many small files and snapshots behind. Managed Iceberg
optimizers are not available in the target region, so one `iceberg_maintenance` Glue job
runs weekly over every table in the database:

1. `rewrite_data_files` (compaction, with partial progress so a conflict loses one file
   group, not the run)
2. `rewrite_manifests`
3. `expire_snapshots` (default: keep 7 days and at least 5 snapshots; history lives in
   the SCD2 rows, snapshots are for recovery)
4. `remove_orphan_files` (older than 3 days)
5. Delete quarantine rows past `quarantine_retention_days`, where set

More: [silver/maintenance.md](silver/maintenance.md), [silver/design.md S11](silver/design.md#s11-maintenance).

### 4.4 Storage lifecycle per layer

| Prefix | Lifecycle |
|---|---|
| `bronze/` | Intelligent-Tiering after 30 days; never expired |
| `silver/` | No expiration or transition of current objects: Iceberg owns these files, and deleting or archiving them corrupts tables. Retention is `expire_snapshots` and `remove_orphan_files` |
| `artifacts/` | Versioned; old versions expire (a rollback window for a bad deploy) |
| every prefix | Incomplete multipart uploads, noncurrent versions and expired delete markers are cleaned up: a noncurrent version is an object dlt or Iceberg already deleted or replaced |

More: [deployment.md](deployment.md#lake-bucket-lifecycle).

### 4.5 Columnar files and compression

Bronze is Parquet with zstd, not JSONL. On a synthetic benchmark of the API envelope,
zstd Parquet was about a quarter the size of dlt's default snappy, and a reader filtering
on the metadata columns read a fraction of the file thanks to column pruning. JSONL
double-escapes the payload text and cannot prune columns.

More: [api/design.md §5.8](api/design.md#58-container-parquet--zstd-not-jsonl-measured).

## 5. Orchestration and operations

### 5.1 One logical run date

Every pipeline run has one logical date: the DAG's `run_date` param when given, else the
UTC date of the run (Airflow's `run_after`). It is passed to ingestion as `partition_date` and to every Glue run as
`--partition_date`. Bronze writes under that date and silver reads exactly that date, so
any run can be reasoned about, and re-run, by its date.

More: [orchestration/airflow.md](orchestration/airflow.md#params), [orchestration/design.md O4](orchestration/design.md#o4-the-run-date-partition_date-on-every-mode).

### 5.2 Re-runs: ingest only for the run's own date

Idempotent, date-partitioned tasks are the core of "functional data engineering". This
repo follows it for silver, with one deliberate exception for ingestion: an incremental
ingest reads what changed *since the last cursor*, not what belongs to a date, and bronze
is appended to, not overwritten. Re-ingesting for a past date would land today's changes
under the old date.

So every DAG starts with `ingest_needed`, which skips ingestion when `run_date` is
earlier than the run's own date (the date of `dag_run.run_after`, not the clock, so a run
retried past midnight still ingests), and the silver tasks run anyway
(`trigger_rule: none_failed`). Asking for a past date re-runs silver only. The DAG has a `force_ingest` param for the rare deliberate case.

More: [orchestration/design.md O5](orchestration/design.md#o5-re-runs-ingestion-only-for-the-runs-own-date).

### 5.3 Single writer

- **One concurrent run per pipeline name.** Two runs would read the same state and the
  last writer would win. Each pipeline's main DAG has `max_active_runs = 1` (an extra schedule's
  trigger queues behind an active run); paged snapshots and parallel backfill windows use a separate
  function with their own `pipeline_name` (`<source_id>__<name>_parallel`).
- **A budget per data source.** Every ingestion of every pipeline of a data source takes a slot in its
  Airflow pool (`max_concurrency`, default 1), and the shared function's reserved concurrency backs
  it up, so the source system is never hit by more ingestions than that.
- **One silver writer per table.** A silver table belongs to one pipeline, whose main DAG runs one at
  a time; Iceberg commit retries cover what is left.

More: [deployment.md](deployment.md#orchestration).

### 5.4 Orchestration split: Airflow and Step Functions

- **Airflow** (3.x, DAGs generated as dag-factory YAML by Terraform) decides when runs
  happen and owns the run date, silver, and failure notification.
- **Step Functions** wrap ingestion only, and only the shapes that need more than one
  invocation: the drain loop, paged snapshots and windowed backfills. They can run
  without Airflow.
- **Airflow is the only scheduler** (no EventBridge schedules), so two schedulers never
  both run a pipeline. The drain loop exists for every data source; a schedule's `loop` flag only
  chooses whether the pipeline's DAG starts it or invokes the Lambda once.
- **Data-aware scheduling:** each silver Glue task emits an Airflow Asset for its table,
  so downstream DAGs trigger on data rather than on a clock.

More: [orchestration/design.md O6–O8](orchestration/design.md#o6-step-functions-only-for-multi-invocation-ingestion).

### 5.5 Observability

- Lambda `Errors`, a failure alarm per state machine, a log metric filter on
  `BrokenPageError`, and database EMF metrics per failure kind (`PreflightFailed`,
  `ConnectorXFailed`, `BackendChanged`) plus `NullCursorRows`; API runs emit
  `FutureCursorRows`.
- A quiet run leaves no trace in bronze (no rows, no load marker), so monitor runs
  through Lambda and Airflow, not by looking for files.

More: [deployment.md](deployment.md#alarms), [db/errors.md](db/errors.md).

## 6. Patterns deliberately not used

| Pattern | Why not here |
|---|---|
| Log-based CDC (Debezium, DMS) | Out of scope: extraction is query-based (dlt over SQLAlchemy or ConnectorX on Lambda). Hard deletes are covered by snapshots, keys pipelines and `soft_delete` instead |
| Streaming ingestion | Out of scope: everything runs in batches (ingestion schedules down to minutes, silver per run) |
| Deduplicating in bronze (exactly-once) | With `lag`, dlt state would grow with the lag window; silver's idempotent merge removes repeats anyway |
| Overwriting bronze partitions (`replace`) | Deletes other modes' partitions and loses the replayable history |
| Normalising API payloads on ingest | Loses data silently (renamed keys, coerced types, rewritten offsets, dropped nulls) |
| Automatic backend fallback in database bronze | Would change column types from one run to the next |
| Dead-lettering broken pages and carrying on | Would advance the cursor past records never seen |
| A ledger of processed loads, or a lookback in silver | The fixed run date and an idempotent merge make it unnecessary |
| A stored `_is_current` flag | `_valid_to IS NULL` says the same thing and partitions better |
| VARIANT columns in silver | Needs Iceberg v3, which Athena cannot read; VARIANT is used only in memory to parse |
| A plug-in hook in the shared silver job | Custom jobs stay fully separate and reuse the library instead |
| Iceberg v3, managed table optimizers | v3: Athena cannot read it. Optimizers: not available in the target region (af-south-1) |
