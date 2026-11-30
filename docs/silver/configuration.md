# Silver configuration and job (Spark 4.1 / Glue 6.0): `silver_glue`

`src/silver/` is the shared, config-driven silver job
([silver/design.md](design.md)). One run turns one bronze table's
`{partition_date, mode}` folder into one Iceberg v2 table, `silver.<source_id>__<table>`.

History modes, columns and deletes are in [scd2.md](scd2.md).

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
`silver.config.ConfigError` before Spark starts (a missing argument exits with argparse's usage
error). The entry point is `silver.job.main(argv)`; it returns
`{table, mode, partition_date, rows, rejects}` (`rows`: rows changed or added; for `scd2`,
versions inserted, changed or removed), plus `current_view` for `scd2`
([scd2.md](scd2.md#scd2)).

`mise run silver:args <config>` prints the arguments for a manual run (`--mode`, default
`incremental`; `--partition-date`, default today UTC; `--bronze-root` and `--warehouse`, default
`s3://lake/bronze` and `s3://lake/silver`). `mise run silver:package` builds what Terraform
uploads: `build/silver/silver_glue.zip` (`silver` and `bronze.common`, no dlt) and the entry
script `silver_job.py`.

The job reads exactly `<bronze_root>/<source_id>/<table>/year=/month=/day=/mode=<mode>/`, so a
pipeline's bronze `dataset_name` must be its `source_id`. A missing folder is nothing to do (no
table is created), except in a `full` `scd2` run, where it is an empty snapshot: the
[snapshot guard](scd2.md#deletes) fails the run when the table has live keys. Only complete
loads are read ([bronze-contract.md](../bronze-contract.md#completeness)):
files whose load id has a `status = 0` row in `_dlt_loads`; for a db `full` run, only loads listed
in a snapshot manifest `<bronze_root>/<source_id>/_manifests/<table>/*.json` (a single full run
writes its own; a paged snapshot gets one from `finalize`, listing every page's load). A `full`
load with no manifest is ignored, so an unfinished snapshot never reaches silver.

The session runs with `spark.sql.session.timeZone=UTC` and the Iceberg SQL extensions. The
table lives in catalog `glue_catalog`, database `silver`: the Glue Data Catalog
(`type=glue`, `S3FileIO`) unless the session already defines `glue_catalog`. The job does not
create the `silver` database.

## Config

One JSON document per silver table, validated by `src/silver/config.py` (authoritative) and
mirrored by `config/schemas/silver.config.schema.json` (`mise run config:validate` picks it by the
`kind` key). Example: [config/examples/silver/silver_vendor_orders.json](../../config/examples/silver/silver_vendor_orders.json).
The keys are the table in [silver/design.md S3](design.md#s3-the-config); unknown keys
are rejected.

- `source_id` and `table` match `^[a-z][a-z0-9_]*$` with no `__`.
- api `columns`: `{name, path, type}`; `path` starts with `$.`, `type` is a Spark SQL type.
  db `columns`: `{name, source, type?}`. Column and `derived` names are lower case, start with
  a letter (a leading `_` is for metadata columns) and are unique.
- `key` (at least one), `cursor` and `hash_exclude` name configured columns. `append` needs a `cursor`.
  `key` and `cursor` cannot name a `derived` column (rows are checked for a null key or cursor
  while reading, before `derived` is computed).
- `soft_delete` needs `write_mode` `scd2`. `snapshot_guard` is a number from 0 to 1;
  `quarantine_retention_days` an integer of at least 1.
- `glue`: `worker_type` (`G.1X`, `G.2X`, `R.1X`, ...), `workers` (at least 2), `timeout_min`
  (at least 1).

### Every key

| Key | Meaning |
|---|---|
| `source_id`, `table` | Bronze source and table; the silver table is `silver.<source_id>__<table>` |
| `kind` | `api` or `db`: which bronze reader |
| `columns` | Required. api: `[{name, path, type}]`; db: `[{name, source, type?}]`. Only listed columns reach silver. Per column: `name`, `path`, `type`, `source` |
| `key` | Silver column names forming the business key |
| `cursor` | Column holding the source change time (`_valid_from` for `scd2`) |
| `hash_exclude` | Columns left out of `_row_hash` (`scd2`) |
| `soft_delete` | Spark SQL boolean marking a row deleted (`scd2` only) |
| `filter` | Spark SQL boolean; rows failing it are dropped |
| `derived` | `[{name, expr}]` of Spark SQL expressions (`name`, `expr`) |
| `write_mode` | `scd2` (default), `scd1` or `append` |
| `partition_by` | Extra Iceberg partition columns or transforms (`days(updated_at)`, `bucket(16, id)`) |
| `history_partition` | `years` (default) or `months`: the transform on `_valid_to` |
| `snapshot_guard` | Minimum fraction of live keys a `full` snapshot must hold (default 0.5; `scd2`) |
| `glue` | Sizing: `worker_type`, `workers`, `timeout_min` (default `G.1X`, 2, 60). The job does not read it: Terraform passes it to each run as `run_job_kwargs` (`WorkerType`, `NumberOfWorkers`, `Timeout`) |
| `quarantine_retention_days` | Optional; recorded on the quarantine table and applied by the [maintenance job](maintenance.md) |

**Name rules.** `source_id` and `table` match `^[a-z][a-z0-9_]*$` with no `__`. Column and
`derived` names are lower case, start with a letter and are unique.

**Hard deletes are undetectable in `incremental` and `backfill` runs**: a record that simply
stops appearing looks the same as one that did not change. Use `soft_delete` or a periodic
`full` run ([scd2.md](scd2.md#deletes)).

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
A null key cannot be merged, and a null cursor cannot date an `append` row or an `scd2` version,
so those are quarantined too. In a `full` run, a quarantined record whose key can be read still
counts as in the snapshot: its key is not tombstoned ([scd2.md](scd2.md#deletes)).
The table is **created only by a run that has such a row**; a table with clean data never gets
one. Columns: `reason`, `record_id` (api), `payload` (the api payload text, or for db the
bronze row as JSON), `payload_raw` (api, undecodable bodies), `_bronze_load_id`, `_landed_at`
(api `fetched_at`, db `_extracted_at`), `mode`, `partition_date` (the run's bronze folder),
`_reject_id` (hash that makes a re-run not duplicate a row) and `_quarantined_at`. The job
summary has `quarantined`, the rows added this run, next to `rejects`. Rows are quarantined after the silver table is written, so a run that
fails (the snapshot guard, a failing expression, a schema change) quarantines nothing. Rows are kept indefinitely unless `quarantine_retention_days` is set (applied by
the [maintenance job](maintenance.md)). `_rescued_data` and `_unknown_keys` stay columns of the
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
- `partition_by` and `history_partition` apply when the table is created; changing them later
  does not repartition it.
