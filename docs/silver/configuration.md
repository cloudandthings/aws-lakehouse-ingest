# Silver configuration and job (Spark 4.1 / Glue 6.0): `silver_glue`

`src/silver/` is the shared, config-driven silver job
([silver/design.md](design.md)). One run turns one bronze table's
`{partition_date, mode}` folder into one Iceberg v2 table, `silver.<source_id>__<table>`.

History modes, columns and deletes are in [scd2.md](scd2.md).

**Built so far:** the api and db readers, the `scd2` (default), `scd1` and `append` write
modes, `derived` and `filter`, schema evolution, the quarantine table, and deletes for `scd2`
(tombstones from `full` snapshots, `soft_delete`, the snapshot guard, and the
[keys form](#the-keys-form-deletes_of) that tombstones another table's keys missing from a keys
snapshot), and column
[cleaning](#column-cleaning) with `trim`, `case`, `null_if`, `map`, `expr`, `format`, `source_timezone`
and `ignore_stated_offset` on api and db columns.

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
([scd2.md](scd2.md#scd2)). A [keys form](#the-keys-form-deletes_of) run returns
`{table, mode, partition_date, rows, rejects, null_keys}` instead, with `table` the target's and
`rejects` 0 (it quarantines nothing).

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

One JSON document per silver table, validated by `src/silver/config.py`. In a deployment it is
the table's `silver` entry in the source's `pipeline` module block, written in HCL; Terraform
fills in `source_id`, `table` and `kind` and renders the JSON
([terraform/examples/api/shopfront.tf](../../terraform/examples/api/shopfront.tf),
[terraform/examples/db/inventory.tf](../../terraform/examples/db/inventory.tf)). Test samples
(test data, not deployment config):
[tests/fixtures/configs/silver/](../../tests/fixtures/configs/silver/silver_vendor_orders.json).
The keys are the table in [silver/design.md S3](design.md#s3-the-config); unknown keys
are rejected.

- `source_id` and `table` match `^[a-z][a-z0-9_]*$` with no `__`.
- api `columns`: `{name, path, type, trim?, case?, null_if?, map?, expr?, format?, source_timezone?,
  ignore_stated_offset?}`; `path` starts with `$.`, `type` is a Spark SQL type, `trim` is `true` or
  `false` and `case` is `lower` or `upper`. db `columns`: `{name, source, type?}` plus the same
  cleaning keys. The [date and time keys](#dates-and-times-format-source_timezone-ignore_stated_offset)
  pair only with certain types. Column and `derived` names are lower case, start with
  a letter (a leading `_` is for metadata columns) and are unique.
- `key` (at least one), `cursor` and `hash_exclude` name configured columns. `append` needs a `cursor`.
  `key` and `cursor` cannot name a `derived` column (rows are checked for a null key or cursor
  while reading, before `derived` is computed).
- `soft_delete` needs `write_mode` `scd2`. `snapshot_guard` is a number from 0 to 1;
  `quarantine_retention_days` an integer of at least 1.
- `glue`: `worker_type` (`G.1X`, `G.2X`, `R.1X`, ...), `workers` (at least 2), `timeout_min`
  (1 to 2880, Glue's 48-hour maximum; the silver task waits that long plus 15 minutes).

### Every key

| Key | Meaning |
|---|---|
| `source_id`, `table` | Bronze source and table; the silver table is `silver.<source_id>__<table>` |
| `kind` | `api` or `db`: which bronze reader |
| `columns` | Required. api: `[{name, path, type, ...}]`; db: `[{name, source, type?, ...}]`. Only listed columns reach silver. Per column: `name`, `path`, `type`, `source`, and the [cleaning](#column-cleaning) keys `trim`, `case`, `null_if`, `map`, `expr`, `format`, `source_timezone` and `ignore_stated_offset` (api and db) |
| `string_cleaning` | Optional `{trim?, case?, null_if?, map?}`: [column cleaning](#table-level-string_cleaning) for every string column |
| `key` | Silver column names forming the business key. Its column's cleaning applies first: `" abc"` and `"ABC"` under `trim` and `case: upper` are one entity, and a key that `null_if` nulls is [quarantined](#quarantine). **Changing a key column's cleaning on an existing table splits entities** and every key seen again opens a version ([risks](#column-cleaning)); use a new `table` name and a backfill instead |
| `cursor` | Column holding the source change time (`_valid_from` for `scd2`, the newer-wins rule for `scd1`). It is read cleaned, so `format` and `source_timezone` on it apply. **Changing its cleaning on an existing table can reorder timelines** and rule changes open versions ([risks](#column-cleaning)); use a new `table` name and a backfill instead |
| `hash_exclude` | Columns left out of `_row_hash` (`scd2`) |
| `soft_delete` | Spark SQL boolean marking a row deleted (`scd2` only) |
| `filter` | Spark SQL boolean; rows failing it are dropped |
| `derived` | `[{name, expr}]` of Spark SQL expressions (`name`, `expr`); conforming only, see [`derived` is for conforming](#expressions-derived-and-filter) |
| `write_mode` | `scd2` (default), `scd1` or `append` |
| `partition_by` | Extra Iceberg partition columns or transforms (`days(updated_at)`, `bucket(16, id)`) |
| `history_partition` | `years` (default) or `months`: the transform on `_valid_to` |
| `snapshot_guard` | Minimum fraction of live keys a `full` snapshot must hold (default 0.5; `scd2`) |
| `glue` | Sizing: `worker_type`, `workers`, `timeout_min` (default `G.1X`, 2, 60). The job does not read it: Terraform passes it to each run as `run_job_kwargs` (`WorkerType`, `NumberOfWorkers`, `Timeout`) |
| `quarantine_retention_days` | Optional; recorded on the quarantine table and applied by the [maintenance job](maintenance.md) |
| `deletes_of` | The [keys form](#the-keys-form-deletes_of): the table, in the same `source_id`, whose keys missing from this config's bronze get tombstones. The run writes to `silver.<source_id>__<deletes_of>` and creates no table of its own |
| `deletes_from` | With `deletes_of`: what the bronze holds. Only `keys` (the default), a keys snapshot |

### The keys form (`deletes_of`)

A keys pipeline's silver config ([silver/design.md S13](design.md#s13-hard-deletes-from-a-keys-snapshot-through-a-keys-pipeline)):
it tombstones the keys of another `scd2` table, its target, that are missing from a keys
snapshot (a `full` landing of only the target's key columns). In a deployment Terraform derives
it from the target's config; nothing in it is written by hand.

```json
{
  "source_id": "core_banking",
  "table": "accounts_keys",
  "kind": "db",
  "deletes_of": "accounts",
  "columns": [{"name": "account_no", "source": "AccountNo", "trim": true, "case": "upper"}],
  "key": ["account_no"],
  "snapshot_guard": 0.5
}
```

- `table` is the keys pipeline's own bronze table (the folder it reads); `deletes_of` names the
  target, whose table `silver.<source_id>__<deletes_of>` it writes to. It differs from `table`.
- `kind` is `db`, and `write_mode`, if set, is `scd2`.
- `columns` holds the target's key columns only, with their `source` and cleaning, so keys
  compare equal with the target's; `key` names them all. `string_cleaning` is allowed, as on the
  target. `snapshot_guard` is the target's.
- `cursor`, `hash_exclude`, `soft_delete`, `filter`, `derived`, `partition_by`,
  `history_partition` and `quarantine_retention_days` are rejected.
- `--mode` must be `full`; any other mode fails with `ConfigError`.

What the run does is in [scd2.md](scd2.md#tombstones-from-a-keys-snapshot).

**Name rules.** `source_id` and `table` match `^[a-z][a-z0-9_]*$` with no `__`. Column and
`derived` names are lower case, start with a letter and are unique.

**Hard deletes are undetectable in `incremental` and `backfill` runs**: a record that simply
stops appearing looks the same as one that did not change. Use `soft_delete` or a periodic
`full` run ([scd2.md](scd2.md#deletes)).

## Column cleaning

Cleaning changes one column's source value into its silver value
([glossary](../glossary.md)). An api or db column may set:

| Key | Meaning |
|---|---|
| `trim` | `true`: remove the BOM (`U+FEFF`), zero-width characters (`U+200B` to `U+200D`) and control characters other than tab, LF and CR; turn every Unicode space (NBSP, `U+3000`, line and paragraph separators...), tab, LF and CR into a space; collapse each run of spaces to one; trim both ends. Default `false`. Spark's own `trim` removes only the ASCII space; this one does all of the above |
| `case` | `lower` or `upper`: the case of the text. Default: unchanged |
| `null_if` | A list of strings, the **sentinels**: a value equal to one becomes null. Default: none |
| `map` | An object `{from: to}` of exact replacements; targets are strings. An unmapped value passes through. Default: none |
| `expr` | Spark SQL giving the column's pre-cast value, e.g. `regexp_replace(price, '[^0-9.]', '')` to turn `"R 1,234.50"` into `1234.50` before a `decimal` cast. See [`expr`](#expr) |
| `format` | `type` `date` or `timestamp` only: how the text is parsed. One Spark datetime pattern (`dd/MM/yyyy`, `dd/MM/yyyy HH:mm`), or `epoch_s` / `epoch_ms` (seconds or milliseconds since 1970-01-01 UTC). Default: Spark's own cast. See [dates and times](#dates-and-times-format-source_timezone-ignore_stated_offset) |
| `source_timezone` | `type` `timestamp` only: an IANA time zone (`Africa/Johannesburg`, `Europe/London`). A value without an offset is wall-clock time in that zone and is stored in UTC; a value with an offset keeps it. Default: none (a value without an offset is UTC) |
| `ignore_stated_offset` | With `source_timezone` only: `true` strips a stated `Z` or `±hh:mm` first, so every value is read as wall-clock time in `source_timezone`. For sources that label local time as UTC. Default `false` |

### Table-level `string_cleaning`

`string_cleaning` sets `trim`, `case`, `null_if` and `map` once for the table (any other key is
rejected; the values follow the rules above). It applies to every column whose silver value is a
string:

- api: a column with `type: string`.
- db: a column with `type: string` or no `type`, **whose bronze column is a string**. A db column
  over an integer or timestamp bronze column is left alone, so a table setting never fails a run
  the way a column's own `trim` does on a non-string column.

A column of any other type is untouched. A column's own keys override the table's **key by key**:
`"trim": false` turns trim off for that column, `"null_if": []` removes the sentinels, and
`"case": null` keeps its case; keys the column does not set come from the table. `map` and
`null_if` replace the table's whole value, they do not merge. `expr`, `format` and the time zone
keys are column-only.

The steps run in a **fixed order**, whatever the order of the keys: `trim`, `case`, `null_if`, `map`, then `expr`,
then the cast to `type` (parsed with `format` when set), then `source_timezone`. All of it happens
while bronze is read, so the null key and cursor checks,
deduplication, `_row_hash`, `derived` and `filter` see the cleaned value. A text that is empty
after `trim` stays `""`; it is not null (list `""` in `null_if` to null it).

`null_if` and `map` compare **exactly** (case-sensitive, no trimming of their own) against the
text **after `trim` and `case`**, before the cast: with `case: lower`, write sentinels in lower
case. `null_if` runs first, so a sentinel is never mapped. Mapping then casting standardises
values: `map: {"Y": "true", "N": "false"}` on a `boolean` column turns `Y`/`N` into booleans.
They work on any column, api or db, whatever its type.

### `expr`

`expr` is Spark SQL over the column's text. It refers to the column **by its own silver name**
(`name`), which means the value after the steps before it (`trim`, `case`, `null_if` and
`map`). Its result is then cast to `type` like any cleaned value, and rescued (with the raw
source value) when it is not null and the cast fails.

- **Own column only.** An `expr` may not name another column. Config rejects an identifier equal
  to another configured column's name (or, for db, its `source`); this check is best effort: names
  inside string literals and function calls are ignored, and a bronze column that is not
  configured is not seen. Naming one anyway is **unsupported**: on a db column it would read the bronze
  value, on an api column the run fails. Cross-column work is [`derived`](#expressions-derived-and-filter)
  (conforming) or a custom job.
- **ANSI.** `expr` runs under ANSI mode like `derived`: a bad cast, overflow or divide by zero
  inside it **fails the run** and nothing is written. Use `try_cast` and the other `try_*`
  functions where dirty data is expected. (The built-in steps never fail the run.)
- **db non-string columns.** `expr` alone reads any bronze type through its string form
  (`cast(source as string)`); `trim` and `case` still need a bronze string column.

**db columns.** The source column's text is cleaned and then cast to `type` (if set), so
`CHAR(n)` padding (`'JHB       '`) is removed by `trim: true`. `trim` and `case` need a bronze
**string** column: on any other bronze type (integer, decimal, timestamp...) the run fails while
bronze is read with `CleaningTypeError`, naming the silver column, its source column and the bronze type
(`silver column 'amount' sets trim or case, which need a string column: bronze column
'amountCents' is bigint`). The config cannot catch this because it does not know source types.
On a db column that is not a string, the text that `null_if` and `map` compare against is the
column's **string form** (`cast(source as string)`), so an integer sentinel is `"-1"` and a
timestamp sentinel is `"9999-12-31 00:00:00"`. An untyped db column of a non-string bronze type
with `null_if`, `map` or `expr` is cast back to its bronze type after cleaning.
A db column without cleaning keys reads exactly as before. A cleaned db column with a `type`
is rescued when the cleaned text is not null and the cast fails; `_rescued_data` holds the raw
source value.

An api column with cleaning is extracted as **text** (`try_variant_get(payload, path, 'string')`),
cleaned, then cast with `try_cast`; a column without cleaning is extracted directly as its
`type`, exactly as before. If the cleaned value is not null and the cast fails, the column is
null and `_rescued_data` holds the raw source value, as for an uncleaned column.

**Rescue rule for cleaned columns** (api and db). A cleaned column gets a `_rescued_data` entry
only when its **cleaned value before the cast is not null and the cast fails**, and the entry
holds the **raw source value** (before any cleaning; for an api column its JSON text, so a string is quoted). A sentinel nulled by `null_if` is never
rescued. A table without cleaning keys keeps its rescue behaviour and `_row_hash`. For a JSON
number cast to `double`, `float` or `decimal`, both extractions give the same value. They differ
where Spark's variant cast is looser than its text cast; with cleaning, these values are null and
rescued:

- a JSON number with a fraction or an exponent (`10.5`, `1e2`) cast to an integer type (the
  direct extraction truncates it);
- a JSON number cast to `boolean` or `timestamp` (the direct extraction reads a timestamp as
  epoch seconds), and a JSON boolean cast to a number.

Cleaning is meant for text. On a number, it only matters for the above.

**Risks the developer owns.** Nothing guards or warns about these:

1. **A rule change opens versions.** Changing cleaning changes the silver value and so
   `_row_hash`: in `scd2`, every key seen again opens a version that reflects only the rule
   change. For history without such versions, use a new `table` name and a backfill.
2. **Cleaning a `key` or `cursor` differently splits entities.** `" abc"` and `"ABC"` under
   `trim` and `case: upper` are one entity, but versions stored under the old form of a key stay
   open until a `full` run tombstones them, and a cursor change can reorder a timeline.
3. **`trim` collapses multi-line text.** It joins the lines of addresses and notes; leave it off
   free-text columns.

### Dates and times: `format`, `source_timezone`, `ignore_stated_offset`

**Pairings** (the config rejects anything else):

- `format` only with `type` `date` or `timestamp` (a db column needs its `type` set).
- `source_timezone` only with `type` `timestamp`, and only a valid IANA zone name (`+02:00` or
  `SAST` is not one).
- `ignore_stated_offset: true` only with `source_timezone`.
- Neither `source_timezone` nor `ignore_stated_offset` with `format` `epoch_s` / `epoch_ms`:
  an epoch is UTC by definition.

**`format`.** A pattern is a [Spark datetime pattern](https://spark.apache.org/docs/latest/sql-ref-datetime-pattern.html),
matched strictly: `dd/MM/yyyy` reads `02/12/2026` as 2 December 2026 but not `2/12/2026` or
`2026-12-02`. A value that does not match is null and rescued with its raw source value. A
pattern Spark rejects (`qqqq`) fails the run when bronze is read; the config cannot check
patterns. A column takes one pattern: mixed formats use the column's `expr` with
`coalesce(try_to_timestamp(...), ...)` ([design.md S12](design.md#s12-column-cleaning)).
`epoch_s` and `epoch_ms` take a number or numeric text, fractions allowed (`1764576000.25` is
2025-12-01 08:00:00.25 UTC); a value outside Spark's timestamp range (years 1 to 9999) is null
and rescued. On a `date` column an epoch gives its UTC date.

**`source_timezone`.** A timestamp value **states an offset** when it ends, right after its
time, in `Z`, `±hh`, `±hhmm` or `±hh:mm` (`2026-11-20T10:00:00+02:00`, `2026-11-20 10:00Z`). A
value that states one is converted with that offset and not shifted again. Any other value
(`2026-11-20T10:00:00`, `20/11/2026 10:00` under a pattern, a bare date, which is midnight) is
wall-clock time in `source_timezone` and converted to UTC with that zone's offset **on that
date**, so a daylight-saving zone uses its summer offset in summer: under `Europe/London`,
`15/01/2026 09:30` is 09:30 UTC and `15/07/2026 09:30` is 08:30 UTC. Zone names in the value
(`10:00 UTC`) are not recognised as offsets. Without `source_timezone`, a value without an offset
is UTC (the session time zone).

**`ignore_stated_offset`.** For sources that write local time with a `Z` or `+00:00` label:
under `Africa/Johannesburg`, `2026-11-20T10:00:00Z` is then 08:00 UTC instead of 10:00 UTC. The
stated offset is stripped from the text before `format` parses it, so a `format` pattern for
such a column describes the value **without** its offset (`yyyy-MM-dd'T'HH:mm:ss`, not
`...XXX`).

**db columns.** The text of a non-string bronze column is `cast(source as string)`, so
`format: epoch_s` works on an integer column. A naive bronze timestamp (`timestamp_ntz`, what
bronze_db lands for a column without a time zone) never states an offset: `source_timezone`
converts it. A time-zone-aware bronze timestamp (`timestamp`) always states one, so
`source_timezone` leaves it alone unless `ignore_stated_offset` is set, which reads its UTC
wall-clock time as `source_timezone` time.
A bronze `date` or `timestamp` column needs no `format`: Spark's own cast reads it. With a
`format`, the pattern parses the column's **string form**, `yyyy-MM-dd` for a date and
`yyyy-MM-dd HH:mm:ss` for a timestamp, followed by `.` and up to six fraction digits only when
the value has a fraction (trailing zeros dropped). A pattern that does not match that form
nulls and rescues every row.

## Expressions: `derived` and `filter`

Both are Spark SQL expressions over the silver columns (the configured `columns`, plus
earlier `derived` entries). The job runs with **ANSI mode on**, so a bad cast, overflow or
divide by zero in an expression **fails the run** and nothing is written. Use `try_cast` and
the other `try_*` functions where dirty data is expected.

**`derived` is for conforming only** ([glossary](../glossary.md)): a new column built from fields of
the same row to put source data into a standard shape (a date and a time field joined, an amount split
from its currency, a name split). It holds no business rule (`is_overdue`, `margin`) and reads no other
row; those belong in gold. The config cannot check this, so it is on you.

**Where config stops** (a custom job starts, [design S1](design.md#s1-one-shared-job-one-custom-job-per-exception)):

| Need | Where |
|---|---|
| One column's value, cleaned | The [cleaning keys](#column-cleaning), or the column's `expr` |
| A new column from fields of the same row, not `key` or `cursor` | `derived` |
| A `key` or `cursor` value that needs another column, a lookup, other rows, a change of row grain, or a business rule | A custom job |

Multi-line text (addresses, notes) needs `"trim": false` under `string_cleaning` (or on the column),
because `trim` collapses line breaks into spaces ([risk 3](#column-cleaning)).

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
- `smallint` and `tinyint` columns (a configured `type`, a `derived` cast, or an untyped db
  column) are stored as `int`, the narrowest integer Iceberg has. Later runs compare them
  as `int`, so they do not count as a type change.
- `partition_by` and `history_partition` apply when the table is created; changing them later
  does not repartition it.
