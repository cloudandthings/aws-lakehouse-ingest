# Silver (Spark 4.1 / Glue 6.0): `silver_glue`

`src/silver_glue/` is the shared, config-driven silver job
([silver/design.md](silver/design.md)). One run turns one bronze table's
`{partition_date, mode}` folder into one Iceberg v2 table, `silver.<source_id>__<table>`.

**Built so far:** the api and db readers and the `scd1` and `append` write modes. Not built yet,
and rejected with `NotImplementedError` before any Spark work: `write_mode: scd2` (the default,
so set `write_mode` explicitly), `derived`, `filter` and `soft_delete`. Rejected rows
are counted and logged but not yet written to a quarantine table.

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
`{table, mode, partition_date, rows, rejects}` (`rows`: rows changed or added).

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
- `glue`: `worker_type` (`G.1X`, `G.2X`, `R.1X`, ...), `workers` (at least 2), `timeout_min`.

## What a run writes (db)

`kind: db` reads typed db bronze. `table` is the db_bronze table `name` (the folder name).
Every silver column is the bronze column `source` renamed to `name` (source names may contain
spaces or capitals); with `type` it is cast with `try_cast`. Bronze columns not listed (including
`_extracted_at` and the `_dlt_*` columns) do not reach silver. A value whose cast fails becomes
null and is kept in `_rescued_data` (`{"<name>": "<source value>"}`); `_unknown_keys` is always null
(it exists so api and db tables share one layout). A row with a null `key` is a reject. The
landing time used for tie-breaks (and, for scd2 later, `_valid_from` when there is no `cursor`) is
`_extracted_at`. Write modes behave as for api.

## What a run writes (api)

- `payload` is parsed with `try_parse_json` and each column extracted with `try_variant_get`.
  VARIANT exists only in memory; Iceberg gets typed columns (v2).
- Rows with a bronze `error`, a payload Spark cannot parse (e.g. `NaN`), a null key, or (for
  `append`) a null cursor do not reach silver.
- `_rescued_data` is a JSON object of fields present but failing their cast.
  `_unknown_keys` lists top-level payload keys no column covers. `_bronze_load_id` is the
  bronze load the row came from.
- The table is created on the first run that has rows: format v2, the config's
  `partition_by` transforms, `commit.retry.num-retries` = 20 (concurrent runs on one table
  conflict at commit; the write is idempotent, so a retried commit is safe).

| `write_mode` | Behaviour |
|---|---|
| `scd1` | One row per `key`. Within a run the highest `cursor` wins (ties: latest landing). Across runs a row is replaced only by a strictly newer `cursor`; without a `cursor`, by a row whose values differ. |
| `append` | One row per `key` + `cursor`, inserted once, never updated. |

Both write nothing when nothing would change: re-running the same `{table, partition_date,
mode}` adds no Iceberg snapshot.

Bronze rules a silver job must follow (completeness, manifests, deduplication, backend
changes) are in [bronze-contract.md](bronze-contract.md). Why silver parses into typed
Iceberg v2 columns rather than VARIANT is in
[api/design.md](api/design.md#510-silver).
