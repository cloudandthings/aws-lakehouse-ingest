# Silver (Spark 4.1 / Glue 6.0): `silver_glue`

`src/silver_glue/` is the shared, config-driven silver job
([silver/design.md](silver/design.md)). One run turns one bronze table's
`{partition_date, mode}` folder into one Iceberg v2 table, `silver.<source_id>__<table>`.

**Built so far:** the api and db readers, the `scd2` (default), `scd1` and `append` write
modes, `derived` and `filter`, schema evolution, the quarantine table, and deletes for `scd2`
(tombstones from `full` snapshots, `soft_delete`, the snapshot guard).

## Job arguments

```
--pipeline_config   base64 of the table's silver config JSON
--mode              incremental | full | backfill: the bronze mode folder to read
--partition_date    YYYY-MM-DD: the pipeline run date (the bronze date folder); not in the future
--bronze_root       bronze root, e.g. s3://lake/bronze
--warehouse         Iceberg warehouse, e.g. s3://lake/silver
```

Glue's own arguments (`--JOB_NAME`, ...) are ignored. A bad argument or config fails with
`silver_glue.config.ConfigError`. The entry point is `silver_glue.job.main(argv)`; it returns
`{table, mode, partition_date, rows, rejects}` (`rows`: rows changed or added; for `scd2`,
versions inserted, changed or removed), plus `current_view` for `scd2` (see below).

The job reads exactly `<bronze_root>/<source_id>/<table>/year=/month=/day=/mode=<mode>/`, so a
pipeline's bronze `dataset_name` must be its `source_id`. A missing folder is nothing to do (no
table is created). Only complete loads are read ([bronze-contract.md](bronze-contract.md#completeness)):
files whose load id has a `status = 0` row in `_dlt_loads`; for a db `full` run, only loads listed
in a snapshot manifest `<bronze_root>/<source_id>/_manifests/<table>/*.json` (a single full run
writes its own; a paged snapshot gets one from `finalize`, listing every page's load). A `full`
load with no manifest is ignored, so an unfinished snapshot never reaches silver.

The session runs with `spark.sql.session.timeZone=UTC` and the Iceberg SQL extensions. The
table lives in catalog `glue_catalog`, database `silver`: the Glue Data Catalog
(`type=glue`, `S3FileIO`) unless the session already defines `glue_catalog`. The job does not
create the `silver` database.

## Config

One JSON document per silver table, validated by `silver_glue/config.py` (authoritative) and
mirrored by `schemas/silver.config.schema.json` (`mise run config:validate` picks it by the
`kind` key). Example: [examples/silver_vendor_orders.json](../examples/silver_vendor_orders.json).
The keys are the table in [silver/design.md S3](silver/design.md#s3-the-config); unknown keys
are rejected.

- `source_id` and `table` match `^[a-z][a-z0-9_]*$` with no `__`.
- api `columns`: `{name, path, type}`; `path` starts with `$.`, `type` is a Spark SQL type.
  db `columns`: `{name, source, type?}`. Column and `derived` names are lower case, start with
  a letter (a leading `_` is for metadata columns) and are unique.
- `key`, `cursor` and `hash_exclude` name configured columns. `append` needs a `cursor`.
  `key` and `cursor` cannot name a `derived` column (rows are checked for a null key or cursor
  while reading, before `derived` is computed).
- `glue`: `worker_type` (`G.1X`, `G.2X`, `R.1X`, ...), `workers` (at least 2), `timeout_min`.

## Expressions: `derived` and `filter`

Both are Spark SQL expressions over the silver columns (the configured `columns`, plus
earlier `derived` entries). The job runs with **ANSI mode on**, so a bad cast, overflow or
divide by zero in an expression **fails the run** and nothing is written. Use `try_cast` and
the other `try_*` functions where dirty data is expected.

1. Each `derived` entry (`{name, expr}`) adds a column, in list order; a later entry may use an
   earlier one. Derived columns are written to the table and, for `scd2`, are part of
   `_row_hash` unless listed in `hash_exclude`.
2. `filter` then keeps only the rows for which it is true (a null result drops the row). Dropped
   rows are not quarantined and not counted; they never reach silver.

## Quarantine

Rows that cannot reach silver (a bronze `error`, an api payload Spark cannot parse, a null
`key`, a null `cursor` for `append`/`scd2`) are written to `silver.<source_id>__<table>__quarantine`.
The table is **created only by a run that has such a row**; a table with clean data never gets
one. Columns: `reason`, `record_id` (api), `payload` (the api payload text, or for db the
bronze row as JSON), `payload_raw` (api, undecodable bodies), `_bronze_load_id`, `_landed_at`,
`mode`, `partition_date` (the run's bronze folder), `_reject_id` (hash that makes a re-run not
duplicate a row) and `_quarantined_at`. The job summary has `quarantined`, the rows added this
run, next to `rejects`. Rows are kept indefinitely (`quarantine_retention_days` is applied by
the maintenance job, not built yet). `_rescued_data` and `_unknown_keys` stay columns of the
silver table; they are not quarantine.

## Schema evolution

The job creates the table on its first run and afterwards compares the table with the config
on every run:

- A newly configured column (a `columns` or `derived` entry) is added with
  `ALTER TABLE ADD COLUMN`. Existing rows read null (and, for `scd2`, keep their `_row_hash`,
  because nulls are not hashed). The `<table>_current` view is replaced each run so it gains
  the column too.
- A column whose type changed, or a column removed from the config, **fails the run**
  (`SchemaChangeError`), as bronze does. Start a new `table` name to change either.

## What a run writes (db)

`kind: db` reads typed db bronze. `table` is the db_bronze table `name` (the folder name).
Every silver column is the bronze column `source` renamed to `name` (source names may contain
spaces or capitals); with `type` it is cast with `try_cast`. Bronze columns not listed (including
`_extracted_at` and the `_dlt_*` columns) do not reach silver. A value whose cast fails becomes
null and is kept in `_rescued_data` (`{"<name>": "<source value>"}`); `_unknown_keys` is always null
(it exists so api and db tables share one layout). A row with a null `key`, or (for `append` and
`scd2` with a `cursor`) a null cursor, is a reject. The landing time used for tie-breaks (and
scd2's `_valid_from` when there is no `cursor`) is `_extracted_at`. Write modes behave as for api.

## What a run writes (api)

- `payload` is parsed with `try_parse_json` and each column extracted with `try_variant_get`.
  VARIANT exists only in memory; Iceberg gets typed columns (v2).
- Rows with a bronze `error`, a payload Spark cannot parse (e.g. `NaN`), a null key, or (for
  `append` and `scd2` with a `cursor`) a null cursor do not reach silver.
- `_rescued_data` is a JSON object of fields present but failing their cast.
  `_unknown_keys` lists top-level payload keys no column covers. `_bronze_load_id` is the
  bronze load the row came from.
- The table is created on the first run that has rows: format v2, partitioned as below,
  `commit.retry.num-retries` = 20 (concurrent runs on one table conflict at commit; the write
  is idempotent, so a retried commit is safe).

| `write_mode` | Behaviour |
|---|---|
| `scd2` (default) | Full history, one row per version (below). Partitioned by `years(_valid_to)` (`history_partition: months`: `months(_valid_to)`), then `partition_by`. |
| `scd1` | One row per `key`. Within a run the highest `cursor` wins (ties: latest landing). Across runs a row is replaced only by a strictly newer `cursor`; without a `cursor`, by a row whose values differ. |
| `append` | One row per `key` + `cursor`, inserted once, never updated. Partitioned by `partition_by`. |

All three write nothing when nothing would change: re-running the same `{table,
partition_date, mode}` adds no Iceberg snapshot.

## `scd2`

Columns written after the configured ones and `_rescued_data`, `_unknown_keys`:

| Column | Meaning |
|---|---|
| `_valid_from` | The row's `cursor` (cast to `timestamp`); without a `cursor`, its landing time (api `fetched_at`, db `_extracted_at`) |
| `_valid_to` | `_valid_from` of the key's next version; **null for the current version** |
| `_is_deleted` | `true` for a tombstone or a version matching `soft_delete` (see [Deletes](#deletes)) |
| `_row_hash` | sha256 of the configured columns minus `hash_exclude`, as JSON with sorted names. Metadata columns are never hashed. |
| `_bronze_load_id` | The bronze load the version came from |

- A key gets a new version only when `_row_hash` (or `_is_deleted`) changes. The `cursor`
  is a configured column like any other: a record whose only change is a newer cursor opens
  a version unless the cursor column is in `hash_exclude`. A version keeps the values of the
  record that opened it, including columns in `hash_exclude`.
- Every run rebuilds the whole timeline of each key in its batch (the key's versions in the
  table plus the batch) and MERGEs the difference on (key, `_valid_from`). So late and
  out-of-order records land in history with their neighbours' `_valid_to` corrected, and a
  late record with the same values as the next version replaces it as the start of that
  state. Cost: every touched key's full history is read.
- Several records of one key with the same `_valid_from`: the one from the latest bronze
  load wins; a re-landed copy of a version already in the table (a `lag` window, a re-run)
  changes nothing, not even `_bronze_load_id`.
- Current rows: `WHERE _valid_to IS NULL` (they all sit in the null partition of the
  `_valid_to` transform). The job also creates the view `<table>_current`
  (`WHERE _valid_to IS NULL AND NOT _is_deleted`, one row per live key; replaced every run),
  **but only on a catalog that supports Iceberg views**. Iceberg 1.11's Glue catalog (and the
  Hadoop catalog the tests use) has none: there the view is skipped with a warning and
  `current_view` is null ([open-items.md](open-items.md)).

## Deletes

Only `scd2` has `_is_deleted`; `soft_delete` with another `write_mode` fails with `ConfigError`, and
`scd1`/`append` never tombstone.

- **`soft_delete`**: a Spark SQL boolean over the configured column names (`status = 'deleted'`),
  in any mode. A matching record becomes a version with `_is_deleted = true`; a null result is
  false. Deleted-ness is part of a version's state, so flipping it opens a version.
- **Tombstones**: in a run with `--mode full`, every key whose current version is live
  (`_valid_to IS NULL AND NOT _is_deleted`) but that is absent from the snapshot gets a new
  current version: a copy of its last version with `_is_deleted = true` and `_valid_from` = the
  snapshot's landing time (the latest `fetched_at` / `_extracted_at` of its rows). A key that
  reappears in a later snapshot gets a live version dated by that snapshot's landing time, after
  the tombstone. Everything in the `full` partition of the run date counts as the snapshot (a
  paged snapshot's pages, or two snapshots landed the same day, are one union).
- **Never from `incremental` or `backfill`**: hard deletes are not detectable there. Use
  `soft_delete`, or a periodic `full` run.
- **Snapshot guard**: a `full` run fails with `SnapshotGuardError` and writes nothing when the
  snapshot has no rows (a missing bronze partition counts as empty), or fewer distinct keys than
  `snapshot_guard` (default 0.5) times the table's live keys. Exactly at the limit passes. A table
  with no live keys has nothing to protect, so an empty snapshot there does nothing.
- `filter` runs before the snapshot is compared: a key whose record the filter drops is absent
  from the snapshot and is tombstoned. Quarantine rows of a failed guard run are still written.
- Known limits: a key whose only record in the snapshot is a reject (bronze error, bad payload)
  is absent and so tombstoned until a good snapshot brings it back. Tombstones are dated by
  landing time and versions by source time; clock skew between vendor and AWS can misorder the
  two within seconds.

Bronze rules a silver job must follow (completeness, manifests, deduplication, backend
changes) are in [bronze-contract.md](bronze-contract.md). Why silver parses into typed
Iceberg v2 columns rather than VARIANT is in
[api/design.md](api/design.md#510-silver).
