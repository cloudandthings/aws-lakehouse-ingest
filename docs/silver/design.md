# Design: config-driven silver on Glue (`silver_glue`)

**Status:** built, tested locally only; real Glue 6.0 is spike SP1
([../open-items.md](../open-items.md)). The operator docs for the built
package are [configuration.md](configuration.md) and [scd2.md](scd2.md).

How bronze and silver runs are scheduled, how the run date travels, and the Terraform
that deploys all of it are in [../orchestration/design.md](../orchestration/design.md).
That document also records the bronze contract changes silver depends on (O3).

## Evidence labels

As in [../db/design.md](../db/design.md#evidence-labels): *researched* (read from vendor
documentation or library source at the versions named), *prototyped*, *integration*.
Everything below is *researched* or a decision until the spike (SP1) and the tests run.

## Requirement

In almost every case one bronze table becomes exactly one silver table. Silver must be
produced by **one shared, config-driven Glue job**, with a **custom Glue job per pipeline**
as the fallback for cases config cannot express. Every silver table keeps **history**
(SCD2) by default. Silver is orchestrated by Airflow, one Glue run per table per pipeline
run, and must be safe to re-run for any past date.

## Facts that constrain the design

| Fact | Evidence |
|---|---|
| Glue 6.0 is GA (21 Aug 2026): Spark 4.1.1, Python 3.13, Iceberg 1.11.0, Java 17. ANSI SQL mode on by default. EMRFS removed (S3A only). | *researched*: AWS Glue 6.0 migration guide and release notes |
| Glue 6.0 is announced for "all AWS Commercial regions"; no page names af-south-1 specifically. | *researched*; confirmed in SP1 |
| Glue 5.x (Spark 3.5) has no VARIANT functions; `try_parse_json`/`try_variant_get` exist from Spark 4.0. | *researched*: Spark 4.1.1 SQL reference |
| Athena cannot read Iceberg format v3 tables; Glue creates v2 by default. | *researched*; existing decision in [../api/design.md](../api/design.md#510-silver) |
| Glue job arguments are limited to 260 KB; AWS recommends base64 for nested JSON; arguments may be logged. | *researched*: Glue job arguments docs |
| Glue Data Catalog managed Iceberg table optimizers are **not available in af-south-1**. | *researched*: Glue optimizer regions page |
| Iceberg's MERGE INTO needs the Iceberg Spark extensions; an AWS page says "Update is not supported for Iceberg tables" without context. | *researched*; settled in SP1 |
| Iceberg stores a null partition value as its own partition, and keeps per-file null counts. | *researched*; IS NULL pruning through a transform confirmed in SP1 |

## Decisions

### S1. One shared job, one custom job per exception

The config-driven pipelines share **one Glue job definition**; each run receives its
table's config as an argument. A pipeline (one table) whose silver needs more than config can express
gets **its own Glue job** with its own script (`silver.custom` on the `pipeline` module: one job
`silver-<source_id>-<name>` per pipeline, so unrelated tables never share a script). A custom job receives the **same
arguments** as the shared job (S9) and gets the shared library (`silver_glue.zip`) through
`--extra-py-files`, so it can reuse the completeness-aware reader, the SCD2 merge and the
quarantine writer rather than reimplement them. Its Glue settings (`glue_version`, `worker_type`, `number_of_workers`,
`timeout_min`, `connections`, `max_concurrency`) are optional on `silver.custom` and default to the
shared job's (timeout 60 minutes), since a custom job's config is its script's own and cannot
carry `glue.timeout_min` as the shared job's runs do (S9); the DAG's wait follows `timeout_min`
(O17). The exception is `max_concurrency`, which defaults to **2**, not the shared job's
`silver_job_max_concurrent_runs` (20): that value sizes a job every config-driven table runs
through at once, while a custom job serves one table, whose writes the 1-slot silver pool
already serialises. 2 allows a run plus one straggler (a Glue run still going after the DAG's
wait gave up and its retry started); more would only let a stuck table pile up runs. *Considered:*
carrying the shared value on the `lake` object as the default. Rejected: it couples a one-table
job's cap to the shared job's fan-out, so raising one would silently raise the other. A custom `--extra-py-files` is appended after `silver_glue.zip`, never replacing it.

Where config stops and a custom job starts is set out in S12.

*Considered:* a transform hook inside the shared job (`module:function` named in config).
Rejected by decision: custom jobs stay fully separate; the shared library gives them the
same guarantees.

### S2. Glue 6.0, Python 3.13

The api parsing depends on VARIANT functions (Spark 4.x only). The repo moves to Python
3.13 as a whole so the library and its tests match the Glue runtime. Local tests run
pyspark 4.1.1, the same Spark as Glue 6.0. If SP1 finds Glue 6.0 unavailable in
af-south-1, the fallback is Glue 5.1 (Spark 3.5) and the api reader must parse with
`from_json` against a schema built from the config instead of VARIANT.

### S3. The config

Terraform is the single source of truth ([orchestration O1](../orchestration/design.md#o1-terraform-is-the-source-of-truth)).
The silver config is validated by strict dataclasses in `src/silver/config.py`
(authoritative), as the bronze packages do. One config describes **one silver table**:

| Key | Meaning |
|---|---|
| `source_id`, `table` | Bronze source and table (api resource `name` / db table `name`); the silver table is `silver.<source_id>__<table>` |
| `kind` | `api` or `db`: which bronze reader |
| `columns` | **Required for both kinds.** api: `[{name, path, type}]` (JSON path into `payload`, Spark SQL type). db: `[{name, source, type?}]` (source column, optional cast). Only listed columns reach silver. |
| `key` | One or more silver column names: the business key |
| `cursor` | The silver column holding the source change time, used for `_valid_from`. Absent for snapshot-only sources. |
| `hash_exclude` | Columns left out of `_row_hash` (noisy fields such as `last_seen_at`) |
| `soft_delete` | Optional Spark SQL boolean expression marking a row deleted (`deleted_at IS NOT NULL`) |
| `filter` | Optional Spark SQL boolean expression; rows failing it are dropped |
| `derived` | Optional `[{name, expr}]` of Spark SQL expressions; conforming only (S12) |
| `write_mode` | `scd2` (default), `scd1` or `append` |
| `partition_by` | Iceberg partition transforms in addition to the default (S6) |
| `history_partition` | `years` (default) or `months`: the transform on `_valid_to` (S6) |
| `snapshot_guard` | Minimum fraction of live keys a full snapshot must hold before it may tombstone (S8); default 0.5 |
| `glue` | Optional sizing override: `worker_type`, `workers`, `timeout_min` (default G.1X, 2, 60) |
| `quarantine_retention_days` | Optional; applied by the maintenance job (S11) |
| `deletes_of`, `deletes_from` | The keys form (S13): the target table whose missing keys are tombstoned, and what the bronze holds (`keys`) |

db silver is explicit like api: a new source column does not reach silver until the
config lists it. Names (`source_id`, `table`) must match `^[a-z][a-z0-9_]*$` with no `__`,
so `<source>__<table>` splits unambiguously and is a valid Glue name. Terraform
`validation` blocks and the schema both enforce it.

Expressions run with **ANSI mode on** (the Glue 6.0 default): a bad cast in `derived` or
`filter` fails the run. Config authors use `try_cast`/`try_*` where dirty data is
expected. Typed field extraction is unaffected: it uses `try_variant_get`, and failures go
to `_rescued_data`.

### S4. What a run reads: `{table, mode, partition_date}`

A silver run reads **exactly** the bronze partition
`<table>/year=/month=/day=/mode=<mode>/` for its run's `partition_date` and the mode of the
run that triggered it (the layout and run date are decided in
[orchestration O3–O4](../orchestration/design.md#o3-bronze-layout-yearmonthdaymode)).
No ledger of processed loads, no lookback:

- The run date is fixed per pipeline run and passed to bronze and silver alike, so every
  load of the run lands under that date, including loads that cross midnight.
- Silver runs after its own ingestion in the same DAG run. A load of another run that is
  still in flight is skipped by the completeness filter and picked up by that run's own
  silver step.
- Completeness is unchanged from [../bronze-contract.md](../bronze-contract.md#completeness):
  `_dlt_loads` `status = 0`, or a db manifest for `full`.
- Re-reading a partition is harmless: the merge is idempotent (S5).

*Considered:* a ledger table of processed load ids, and load ids passed through XCom.
Rejected: the fixed run date plus an idempotent merge makes both unnecessary.

### S5. SCD2 by default, idempotent by construction

Every silver table is SCD2 unless its config says otherwise. Columns:

| Column | Meaning |
|---|---|
| `_valid_from` | Source change time (`cursor`) when the source has one; landing time (`fetched_at` / `_extracted_at`) for snapshot-only sources |
| `_valid_to` | Start of the next version; **null for the current version** |
| `_is_deleted` | The version is a tombstone or matched `soft_delete` |
| `_row_hash` | Hash of the configured columns minus `hash_exclude`, excluding every metadata column |
| `_bronze_load_id` | The bronze load the version came from |

- A new version opens **only when `_row_hash` (or `_is_deleted`, S8) changes**. Bronze is
  at-least-once and `lag` re-lands whole windows; re-arrivals with an unchanged hash change
  nothing.
- **Late and out-of-order arrivals** are handled by rebuilding the timeline of every key
  the batch touches: union the key's existing versions with the new rows, deduplicate on
  hash, order by `_valid_from`, recompute `_valid_to` with `lead()`, and MERGE the rebuilt
  timeline back on (key, `_valid_from`). One code path; reprocessing and backfills are
  idempotent. Cost: the full history of every touched key is read, acceptable at
  daily-batch scale.
- `_is_current` is **not** stored: `_valid_to IS NULL` says the same thing. The partition
  layout (S6) gives current-row pruning without the flag. If SP1 shows that Iceberg does
  not prune `IS NULL` through the transform, `_is_current` comes back and becomes the
  partition column instead.
- Each SCD2 table gets a view `silver.<source>__<table>_current`
  (`WHERE _valid_to IS NULL AND NOT _is_deleted`), so consumers need not know the
  convention. Only on a catalog with Iceberg views: Iceberg 1.11.0's `GlueCatalog` has none,
  so on Glue the job skips the view ([../open-items.md](../open-items.md) item 5).

Other write modes: `scd1` (current state only, MERGE by key, newer cursor wins: the
existing `merge_into_iceberg` behaviour) and `append` (immutable events: deduplicated on
key + cursor, never updated).

### S6. Iceberg v2, one database, one bucket

- Tables are Iceberg **format v2** (Athena cannot read v3).
- One Glue database `silver`; tables are named `<source_id>__<table>`.
- Data lives under the lake bucket's `silver/` prefix (see
  [orchestration O11](../orchestration/design.md#o11-lakehouse_platform-every-component-optional)).
- SCD2 tables are partitioned by **`years(_valid_to)`** (or `months`, `history_partition`),
  followed by the config's `partition_by`. Every current row has a null `_valid_to` and so
  sits in the null partition; `WHERE _valid_to IS NULL` reads that partition only, and
  history queries prune by the year a version closed. Closing a version already rewrites
  its row in the MERGE, so moving it between partitions costs nothing extra.
- The **job creates** each table on its first run from the config and adds new columns
  with `ALTER TABLE ADD COLUMN`. A type change or a removed column fails the run (the same
  freeze rule as bronze). Terraform owns the database only.
- `smallint` and `tinyint` columns are **widened to `int` in the batch** before the table
  is created or compared. Iceberg has no narrower integer type, so it stores both as `int`;
  a batch that kept `smallint` would differ from its own table on every run after the
  first, and the strict comparison would fail it with `SchemaChangeError` (reproduced by
  `test_smallint_and_tinyint_columns_are_int_and_survive_the_second_run`). Widening the
  batch keeps that comparison strict instead of teaching it which type pairs are equal.
- Iceberg commit retries are set high (`commit.retry.num-retries`): concurrent silver runs
  on one table (a scheduled run and a manual one) conflict at commit, and the idempotent
  merge makes a retried commit safe. Airflow adds a per-source pool
  ([orchestration O8](../orchestration/design.md#o8-dags)).

### S7. Quarantine, only when needed

Rows with a bronze `error`, api payloads Spark cannot parse, and rows with a null key or
(for `append` and `scd2`) a null cursor go to
`silver.<source_id>__<table>__quarantine`, with a `reason` and the bronze reference. The
quarantine table is **created only when a run has a quarantined row**; most tables never
get one. Rows are kept indefinitely unless `quarantine_retention_days` is set (S11).

`_rescued_data` (present-but-failed casts) and `_unknown_keys` (api top-level keys no
column covers) stay **columns of the silver table**, as in the reference transform. They
are not quarantine.

### S8. Deletes

| Bronze | How a delete is seen |
|---|---|
| `full` snapshot (api `full`; db `full`, single or paged with a manifest) | A key absent from the complete snapshot gets a **tombstone** version (`_is_deleted = true`, `_valid_from` = landing time) |
| `incremental` / `backfill` | Only through the configured `soft_delete` expression. **Hard deletes are not detectable** and the operator docs must say so. |

The snapshot is compared with the table **as it was when the snapshot landed**: each key's
latest version (by `_valid_from`) among the versions whose `_bronze_load_id` is no later than
the snapshot's last load, live or not; not the keys live now. Comparing with now broke
"safe to re-run for any past date": re-running an old `full` date tombstoned every key
created since (dated before its creation), because those keys were live now and absent from
the old snapshot. As of its landing the old snapshot sees the table as it was when it was
taken, so a re-run changes nothing. The as-of is by landing, not by `_valid_from`: with a
`cursor`, `_valid_from` is source time, so a key landed after the snapshot with a cursor
before it would count as live then and be tombstoned on re-run. A dlt load id is the load's
start time in epoch seconds (the bronze layout admits only numeric ids), so it orders loads
by landing on the one clock that writes bronze; a version keeps the load id that first landed
its state (S5), so its load id is when it entered the table. A tombstone is a copy
of the key's version at that time; when the key has later versions, the rebuilt timeline
(S5) orders the tombstone among them and closes it at the next one. The "back from a
tombstone" check (a key in the snapshot whose version at that time is a tombstone gets its
live version dated by landing time) is as of the same time. Tombstones are dated by the
snapshot's landing time (the latest landing time of its rows) and carry its last load id.

Guard: a snapshot with zero rows, or fewer distinct keys than `snapshot_guard` × the
table's keys live when it landed, fails the run instead of tombstoning (a snapshot
whose every record was rejected has no landing time and is held against the current live
keys). An empty or truncated vendor response must not wipe
a table. Sources with any other delete mechanism are custom jobs.

Because silver reads only the triggering mode (S4), tombstoning happens only in runs
triggered by a `full` ingestion. Tombstones are dated by landing time and incremental
versions by source time; the rebuilt timeline orders both, so a key deleted in a snapshot
and recreated later reappears correctly. Clock skew between vendor and AWS can misorder
the two within seconds; accepted and documented.

### S9. Job arguments

| Argument | Value |
|---|---|
| `--pipeline_config` | base64 of the table's silver config JSON, rendered by Terraform into the DAG YAML |
| `--mode` | `incremental`, `full` or `backfill` |
| `--partition_date` | `YYYY-MM-DD`, the pipeline run date |
| `--bronze_root`, `--warehouse` | From `lakehouse_platform` outputs |

A Terraform `validation` on the `silver` variable of the `pipeline` module keeps
each rendered config well under the 260 KB argument limit (at most 100,000 bytes of base64).
A mise task (`silver:args <config>`) prints the arguments for a manual
run. Worker type, count and timeout go into the run as `run_job_kwargs`, not arguments.

### S10. Package layout and tests

- `src/silver/`: `config.py`, readers (`read_api`, `read_db`), `scd2.py`, `write.py`
  (`scd1`, `append`), `quarantine.py`, `maintenance.py` (S11), `job.py` (thin Glue entry
  point), packaged as a zip by a mise task and uploaded by Terraform under `artifacts/`.
- It may use `bronze.common` only (`config.strict_builder`, `config.partition_date`,
  `layout.partition_folder`, and `completeness`: the data-file name pattern, the
  `_dlt_loads` and `_manifests` folders and which loads need a manifest); `bronze.common`
  stays free of dlt, so the Glue zip does not pull dlt in. The completeness rules live there
  rather than in the readers so the landing writer and `bronze:check`
  ([../bronze-contract.md](../bronze-contract.md#landing-writer-and-bronzecheck)) apply the
  same ones without Spark. Only the listing differs: the readers filter with Spark, the
  checker with fsspec, and `tests/silver/test_silver_landing.py` asserts they agree.
- Tests: pyspark 4.1.1 with a **local Iceberg Hadoop catalog** (the
  `iceberg-spark-runtime` jar matching Iceberg 1.11.0) covering every write mode, late
  arrivals, tombstones, the snapshot guard, schema evolution and lazy quarantine.
  `tests/silver/test_silver_docs.py` checks every config key is in the operator docs.

### S11. Maintenance

Managed optimizers are unavailable in af-south-1, so one **`iceberg_maintenance`** Glue
job runs weekly (Airflow) with `--database` and an optional `--table` (default: every
Iceberg table in the database, discovered from the catalog). For each table:

1. `rewrite_data_files` (bin-pack, `partial-progress.enabled`, so a conflict with a
   concurrent write loses one file group, not the run)
2. `rewrite_manifests`
3. `expire_snapshots`: keep 7 days and at least 5 snapshots (history lives in the SCD2
   rows; snapshots are only for recovery)
4. `remove_orphan_files` older than 3 days
5. If `quarantine_retention_days` is set for a quarantine table, delete older rows

Retention is configurable per run and overridable per table through Iceberg table
properties. A failing table does not stop the run; the job fails at the end with the list.
It is not serialised against silver writes: Iceberg's conflict handling (partial progress,
commit retries) covers the overlap.

This repo schedules it for `silver` only. Gold lives in another repo, which can run the
same job with `--database gold` (the job name and role are `lakehouse_platform` outputs).

### S12. Column cleaning

**Status: built.** [configuration.md](configuration.md) documents the keys.

Silver is "cleaned, typed, deduplicated, conformed", but before this decision the config
could only clean through `derived`. That had three limits:

- A column could not be cleaned in place: `email_raw` plus a derived `email` both reached silver.
- `key` and `cursor` could not be cleaned, because null checks run before `derived`.
  `" abc"` and `"ABC"` became two entities.
- Formats could not be parsed, because the cast to `type` ran first. `"02/12/2026"` was
  already null and in `_rescued_data`.

Terms (**cleaning**, **sentinel**, **rescued data**, **conforming**, **source time zone**)
are defined in [../glossary.md](../glossary.md).

**Decision.** Each entry in `columns` (api and db) gets optional cleaning keys. They run in
a **fixed order**, while bronze is read and before the null key and cursor checks:

```
raw value
  → trim → case → null_if → map → expr       on the text, before the cast
  → cast to `type`, using `format` if set     failure: null, raw value in _rescued_data
  → source_timezone                           on the typed value
  → null key / cursor check → quarantine      unchanged, but sees cleaned values
  → derived → filter                          unchanged
```

| Key | Applies to | Meaning |
|---|---|---|
| `trim` | text | `true`: remove BOM (`U+FEFF`), zero-width characters (`U+200B`–`U+200D`) and control characters (`\p{Cc}` except tab, LF, CR); turn every Unicode space (`\p{Z}`, NBSP, tab, LF, CR) into a space; collapse runs to one space; trim both ends |
| `case` | text | `"lower"` or `"upper"` |
| `null_if` | any | Sentinels: values that become null, compared exactly against the text after `trim` and `case` |
| `map` | any | Exact replacements `{from: to}`, compared like `null_if`; targets are strings; unmapped values pass through |
| `expr` | any | Spark SQL producing the column's pre-cast value. It names only its own column, which means the value after the steps before it |
| `format` | `date`, `timestamp` | One Spark datetime pattern, or `epoch_s` / `epoch_ms` |
| `source_timezone` | `timestamp` | IANA zone name. Values without an offset are wall-clock time in that zone and are converted to UTC. Values with an offset keep it |
| `ignore_stated_offset` | `timestamp` | With `source_timezone`: strip a stated `Z` / `±hh:mm` first, for sources that label local time as UTC |

At table level, **`string_cleaning`** holds `trim`, `case`, `null_if` and `map` for every
column whose silver value is a string: api `type: string`, and a db column that is `type:
string` or untyped **and** whose bronze type is string. A column overrides it key by key
(`"trim": false`, `"null_if": []`).

The db rule is narrower than first proposed, which also took in a db `type: string` column
over a non-string bronze column. On such a column `trim` and `case` fail the run
(`CleaningTypeError`, below), so a table-wide default would turn every `string` cast of a
number or timestamp into a failed run. Only the reader knows the bronze type, so the config
keeps the merged column aside and the reader uses it only for a bronze string column
(`SilverConfig.db_column`). A db column over a non-string column sets its own keys.

**Behaviour.**

- Columns without cleaning keys, and tables without `string_cleaning`, read exactly as
  before: api through a direct `try_variant_get` to `type`, db through `try_cast`. Their
  `_row_hash` values do not change.
- An api column with cleaning is extracted as text (`try_variant_get(..., 'string')`),
  cleaned, then cast.
- For db, the text of a non-string bronze column is `cast(source as string)`, so a
  sentinel on a db timestamp column is written `"9999-12-31 00:00:00"`. `trim` or `case`
  on a non-string bronze column fails the run at read time with `CleaningTypeError`, naming
  the column and its bronze type. The reader has `bronze.schema`, even though the config does not.
- `format` on a db column whose bronze type is `date` or `timestamp` parses that string
  form (`yyyy-MM-dd`, `yyyy-MM-dd HH:mm:ss` with a fraction only when there is one), so a
  pattern that does not match it rescues every row. Documented rather than rejected: the
  string form is what lets `format: epoch_*` read an integer column, and a date or timestamp
  column needs no `format` at all.
- **Session time zone.** The cast reads offset-less text and the text of a naive timestamp in
  the session time zone, and `to_utc_timestamp` then takes the result's UTC wall clock as
  `source_timezone` time. That is right only under `spark.sql.session.timeZone = UTC`, which
  `job.session` sets; a Spark test starts the job under another zone and fails if it stops
  doing so. A value that states its offset keeps its instant in any zone. A time-zone-aware db
  bronze timestamp (`timestamp`, stored UTC) counts as stating one: `source_timezone` keeps
  its instant, and `ignore_stated_offset` reads its UTC wall clock as `source_timezone` time.
- The built-in steps use `try_*` functions and never fail the run. `expr` runs under ANSI
  mode like `derived` (S3): a bad cast fails the run.
- **Rescue rule**: a column gets a `_rescued_data` entry only when its cleaned pre-cast
  value is non-null and the cast fails. The entry holds the **raw source value**. A
  sentinel nulled by `null_if` is not rescued.
- Key and cursor checks and deduplication see cleaned values. A key that `null_if` nulls
  is quarantined. `" abc"` and `"ABC"` under `trim` and `case: upper` are one entity.
  `_valid_from` comes from the cleaned cursor, so `format` and `source_timezone` on the
  cursor also apply to `_valid_from`.

**`derived` is for conforming only.** Now that columns clean in place, `derived` builds a
new column from fields of the same row to put source data into a standard shape: a date
and a time field joined, an amount split from its currency, a name split. It holds no
business rule (`is_overdue`, `margin`) and nothing that reads other rows; those belong in
gold. The validator cannot check this, so it is guidance in
[configuration.md](configuration.md).

**Where config stops (the S1 line).**

| Need | Where |
|---|---|
| One column's value, cleaned | Cleaning keys, or the column's `expr` |
| A new column from fields of the same row, not `key` or `cursor` | `derived` |
| A `key` or `cursor` value that needs another column, a lookup, reading other rows, a change of row grain, or a business rule | Custom job (S1) |

**Accepted risks.**

1. **A rule change opens versions.** Changing cleaning changes the silver value and so
   `_row_hash`. In `scd2`, every key seen again opens a version that reflects only the
   rule change. This is documented. An operator who wants history without such versions
   uses a new `table` name and a backfill.
2. **A key or cursor cleaning change splits entities.** Versions under the old key form
   stay open until a `full` run tombstones them, and a cursor change can reorder
   timelines. Nothing guards or warns: the config cannot see the existing table, and a log
   warning would go unread. The responsibility is the developer's, and
   [configuration.md](configuration.md) must say so next to the keys.
3. **Collapsing whitespace changes multi-line text.** Free-text columns (addresses, notes)
   set `"trim": false` under `string_cleaning`, or use `expr`.

**Validation (`config.py`, mirrored in the schema with `PYTHON_ONLY` where needed).**
`trim` is boolean; `case` is `lower` or `upper`; `null_if` is a list; `map` is an object
with string values; `format` only with `type` `date` or `timestamp`; `source_timezone` only
with `timestamp`, and a valid IANA name; `ignore_stated_offset` only with
`source_timezone`; neither with `format: epoch_*` (epochs are UTC); `string_cleaning`
accepts only `trim`, `case`, `null_if`, `map`.

**Implementation notes.**

- New `src/silver/clean.py` turns a column's cleaning into one Spark `Column`; `config.py`
  stays free of Spark. `read_api` and `read_db` call it before `_null_reason`.
- Spark's `trim` removes only the ASCII space, so `trim: true` is built from
  `regexp_replace` (*researched*: Spark SQL function reference).
- Test that text-first extraction of an api number (`try_variant_get` to `string`, then
  cast) gives the same value as the direct `try_variant_get` to `type`. A number VARIANT
  stores as a double may not round-trip through its string form.
- Spark tests per operation, for key and cursor cleaning, and for the rescue rule. Docs:
  [configuration.md](configuration.md), [../data-engineering-concepts.md](../data-engineering-concepts.md),
  and a cleaned example in `config/examples/silver/` (since moved: the test sample is
  `tests/fixtures/configs/silver/`, the deployable example `terraform/examples/db/inventory.tf`).

*Considered and rejected:*

- `expr` only: fixes all three limits, but "trim every string" stays one expression per column.
- Built-in keys only: every gap the keys leave would need a custom job.
- Steps in an order the author chooses: no real case was found that the fixed order plus
  `expr` cannot express.
- A `default` key that fills nulls: silver does not invent values, and it would hide failed
  casts. Filling belongs in gold.
- Hashing raw values so rule changes open no versions: unchanged rows would keep the old
  cleaned form, so the table would mix rule versions.
- A table property fingerprinting key and cursor cleaning, either failing the run or
  logging a warning on a change: left to developers (risk 2).
- Cleaning in bronze (for example `CHAR(n)` padding in bronze_db): bronze stays as-sent.
- Several `format` patterns per column: they invite guessing ambiguous dates. Mixed
  formats use `expr` with `coalesce(try_to_timestamp(...), ...)`.
- A fixed offset (`add_timezone_offset`) instead of an IANA zone: wrong for half the year
  in zones with daylight saving.
- Out of scope: validation checks that quarantine failing rows (a later proposal; `filter`
  keeps its silent drop), and hashing or masking personal data.

### S13. Hard deletes from a keys snapshot, through a keys pipeline

*Built (decided 2026-12-08): the silver keys form and the pipeline module's `keys_of`.* A source that hard-deletes rows and records nothing about it
gets its deletes from a **keys pipeline**: its own `pipeline` block that names only its target
(`keys_of = module.<pipeline>`) and a schedule (typically weekly). Its bronze is a `full` landing
of the target's table restricted to the source columns behind the target's silver `key`, with the
target's `where`, on the same data source. Its silver applies S8's snapshot comparison to the
**target's** table using only keys: a key live in the target as of the snapshot's landing and
absent from the snapshot gets a tombstone dated by the snapshot's landing time. It writes no
table of its own. Everything is derived from the target (table, `where`, key columns with their
cleaning, `snapshot_guard`), so the operator cannot make the two disagree.

- **`scd2` targets only.** A target with an integer cursor is rejected until the 1970-dating open
  item is fixed: a tombstone dated by real time would sort after every such version, and a
  recreated key would stay deleted.
- **Tombstones only.** A keys snapshot holds no column values, so it never revives a tombstoned
  key; a recreated key comes back through the target's own incremental run. A key the target
  never held is ignored; a null key is ignored and counted in the job summary. If the source
  keeps a recreated key's old cursor value, the key stays deleted (documented).
- **One writer at a time.** Every pipeline's silver task runs in a size-1 Airflow pool
  `silver__<source_id>__<name>` that counts deferred tasks (the Glue wait is deferred); a keys pipeline's silver task takes its target's pool. Two MERGE
  commits on one Iceberg table can fail with a `ValidationException` that commit retries
  (S6) do not cover.
- The load-id comparison of S8 holds across the two pipelines: both pipelines' load ids are
  epoch seconds from the same clock.

- **The keys form of the silver config.** `deletes_of` names the target table in the same
  `source_id` (the run writes `silver.<source_id>__<deletes_of>`); `table` stays the keys
  pipeline's own bronze folder. `columns` holds the target's key columns only, with their `source`
  and cleaning, so the keys compare equal; `snapshot_guard` is the target's; `scd2` is implied;
  `cursor`, `hash_exclude`, `soft_delete`, `filter`, `derived`, `partition_by`,
  `history_partition` and `quarantine_retention_days` are rejected, and `--mode` must be `full`.
  The run reuses S8's comparison (`scd2.snapshot_deletes`, in a keys-only path that copies the
  target's versions by the target table's own columns and skips the revival) and the S5 rebuild
  and MERGE over the tombstones alone. Null keys are counted (`null_keys`), not quarantined. A
  config key, not a job argument, because Terraform renders one silver config per pipeline and
  the shared job takes nothing else (S9).
- **`deletes_from`** says what the bronze holds: only `keys` (the default) is built. A **deletes
  feed** (a source that records its deletions as rows with a deleted-at time) is the planned
  second variant of the same block, `deletes_from: feed`; it is deferred until a source has one.
  The name is `deletes_from`, not `from`, because `from` cannot be a dataclass field.

*Considered:*

- **A custom silver job** writing tombstones into the target. Rejected: it reimplements the SCD2
  rebuild against another pipeline's table and must still be serialised; the escape hatch
  should not be the only way to handle a common source behaviour.
- **A `keys` mode on the target's own pipeline**, run from `extra_schedules`. No filter drift and
  no concurrency, since it runs in the target's DAG. Rejected: a new bronze mode in both
  packages, the custom-ingestion contract, the DAG params and silver, where deriving the keys
  pipeline from its target removes the drift risk at a fraction of the change.
- **A weekly `full` extra schedule on the target.** Works today, but reads every column of every
  row, and a keys-only partition cannot feed the target's own `full` silver run (it reads every
  configured column).
- **Serialising through the target's DAG** (the keys pipeline triggering it). Rejected for the
  pool: no reference back from the target is needed.

*Evidence:* *decision* (the client's source hard-deletes, 2026-12-08 grilling); the
comparison, the guard and the as-of-landing rule are S8's, pinned by the silver Spark tests;
the `ValidationException` on concurrent MERGEs is *researched*.

## Spikes

| # | Question | Settles |
|---|---|---|
| SP1 | On Glue 6.0 **in af-south-1**: CreateJob with `GlueVersion 6.0` succeeds; Iceberg `MERGE INTO` works on v2 tables with the extensions configured; `WHERE _valid_to IS NULL` prunes to the null partition of `years(_valid_to)` in Spark **and Athena**; the job zip imports under Python 3.13 | S2, S5, S6. Runbook: [open-items.md](../open-items.md#sp1-glue-60-in-af-south-1) |

## Alternatives kept for later

- `_is_current` as a stored, partitioned flag (if SP1's pruning check fails).
- Glue Data Catalog managed optimizers instead of S11, once available in af-south-1.
