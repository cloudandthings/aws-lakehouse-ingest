# Silver write modes, `scd2` history and deletes

What a run writes. Arguments and config keys are in [configuration.md](configuration.md).

## What a run writes (db)

`kind: db` reads typed db bronze. `table` is the bronze_db table `name` (the folder name).
Every silver column is the bronze column `source` renamed to `name` (source names may contain
spaces or capitals); with `type` it is cast with `try_cast`. Bronze columns not listed (including
`_extracted_at`) do not reach silver. A value whose cast fails becomes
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
- The table is created by the first run whose bronze folder exists (even if no row reaches
  silver): format v2, partitioned as below,
  `commit.retry.num-retries` = 20 (concurrent runs on one table conflict at commit; the write
  is idempotent, so a retried commit is safe).

| `write_mode` | Behaviour |
|---|---|
| `scd2` (default) | Full history, one row per version (below). Partitioned by `years(_valid_to)` (`history_partition: months`: `months(_valid_to)`), then `partition_by`. |
| `scd1` | One row per `key`. Within a run the highest `cursor` wins (ties: latest landing). Across runs a row is replaced only by a strictly newer `cursor`; without a `cursor`, by a row whose values differ. Partitioned by `partition_by`. |
| `append` | One row per `key` + `cursor`, inserted once, never updated. Partitioned by `partition_by`. |

`scd1` and `append` tables have the configured columns, then `_rescued_data`, `_unknown_keys`
and `_bronze_load_id`. All three write nothing when nothing would change: re-running the same
`{table, partition_date, mode}` adds no Iceberg snapshot.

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
- Querying history: `SELECT * FROM silver.<source_id>__<table> WHERE key = ... ORDER BY _valid_from`;
  the state at time `t` is `_valid_from <= t AND (_valid_to IS NULL OR t < _valid_to)`.
- Current rows: `WHERE _valid_to IS NULL` (they all sit in the null partition of the
  `_valid_to` transform). The job also creates the view `<table>_current`
  (`WHERE _valid_to IS NULL AND NOT _is_deleted`, one row per live key; replaced every run),
  **but only on a catalog that supports Iceberg views**. Iceberg 1.11's Glue catalog (and the
  Hadoop catalog the tests use) has none: there the view is skipped with a warning and
  `current_view` is null ([open-items.md](../open-items.md)).

## Deletes

Only `scd2` has `_is_deleted`; `soft_delete` with another `write_mode` fails with `ConfigError`, and
`scd1`/`append` never tombstone.

- **`soft_delete`**: a Spark SQL boolean over the configured column names (`status = 'deleted'`),
  in any mode. A matching record becomes a version with `_is_deleted = true`; a null result is
  false. Deleted-ness is part of a version's state, so flipping it opens a version.
- **Tombstones**: in a run with `--mode full`, the snapshot is compared with the table as it
  was when the snapshot landed: each key's latest version (by `_valid_from`) among the versions
  whose `_bronze_load_id` is no later than the snapshot's last load (a dlt load id is the load's
  start time, so it orders loads by landing). Every key whose version at that time is live (not
  `_is_deleted`) but that is absent from the snapshot gets a tombstone: a copy of that version
  with `_is_deleted = true` and `_valid_from` = the snapshot's landing time (the latest
  `fetched_at` / `_extracted_at` of its rows), placed in the key's history at that time (closed
  by the key's next version, if it has one). A key that reappears in a later snapshot gets a live version dated by that snapshot's
  landing time, after the tombstone. Everything in the `full` partition of the run date counts
  as the snapshot (a paged snapshot's pages, or two snapshots landed the same day, are one
  union).
- **Re-running an old `full` date** is safe: keys landed after that snapshot were not in the
  table then, so they are not tombstoned (even one whose `cursor` is earlier than the
  snapshot), and a re-run that changes nothing commits nothing.
- **Never from `incremental` or `backfill`**: hard deletes are not detectable there. Use
  `soft_delete`, or a periodic `full` run.
- **Snapshot guard**: a `full` run fails with `SnapshotGuardError` and writes nothing when the
  snapshot has no rows (a missing bronze partition counts as empty), or fewer distinct keys than
  `snapshot_guard` (default 0.5) times the table's keys live when the snapshot landed
  (when no row of the snapshot reaches silver, the keys live now). Exactly at the limit passes. A
  table with no live keys has nothing to protect, so an empty snapshot there does nothing.
- `filter` runs before the snapshot is compared: a key whose record the filter drops is absent
  from the snapshot and is tombstoned. A run the guard fails quarantines nothing either.
- A key whose record in the snapshot is quarantined (a bronze error, a null cursor) is **present**:
  it is not tombstoned and its versions stay as they are. Its key counts towards the guard.
- Known limits: a reject whose key cannot be read (a payload Spark cannot parse, a null key)
  names no key, so if it was a key's only record that key is tombstoned until a good snapshot
  brings it back. Tombstones are dated by
  landing time and versions by source time; clock skew between vendor and AWS can misorder the
  two within seconds.

## Tombstones from a keys snapshot

A source that hard-deletes rows and records nothing about it gets its tombstones from a **keys
pipeline** ([design.md S13](design.md#s13-hard-deletes-from-a-keys-snapshot-through-a-keys-pipeline)):
a `full` landing of only its target's key columns, run through a
[keys form](configuration.md#the-keys-form-deletes_of) silver config (`deletes_of`). The run:

- reads the keys pipeline's own bronze `full` folder for the date (complete loads listed in a
  manifest), with the target's key cleaning, so a key written differently at the source
  (`" a1 "` against `A1` under `trim` and `case: upper`) compares equal;
- ignores a key that is null once cleaned, and counts it in the summary as `null_keys`; nothing
  is quarantined;
- compares the snapshot with the **target** as it was when the snapshot landed, exactly as a
  `full` run does ([Deletes](#deletes)): a key live in the target then and absent from the
  snapshot gets a tombstone, a copy of its version then, dated by the snapshot's landing time and
  carrying the snapshot's last load id. The two pipelines' load ids come from one clock, so the
  comparison holds across them;
- writes **tombstones only**. A key the target never held is ignored. A tombstoned key that is
  back in the snapshot is **not revived**: the snapshot has no values to give it, so the key
  comes back only through the target's own ingestion, with its real values;
- applies the target's `snapshot_guard`: an empty or truncated snapshot fails with
  `SnapshotGuardError` and writes nothing. Re-running an old date changes nothing;
- runs only with `--mode full` (any other mode is a `ConfigError`), writes no table of its own,
  creates no quarantine table and leaves the target's `_current` view alone. A target that does
  not exist yet has nothing to tombstone.

**Edge case: a recreated key whose source keeps its old cursor value stays deleted.** The
target's incremental run reads rows past its cursor, so a row deleted and then recreated with
the cursor value it had before is never landed again, and the keys snapshot never revives it.
It comes back only when its cursor moves (any update at the source) or through a `full` run of
the target.

Bronze rules a silver job must follow (completeness, manifests, deduplication, backend
changes) are in [bronze-contract.md](../bronze-contract.md). Why silver parses into typed
Iceberg v2 columns rather than VARIANT is in
[api/design.md](../api/design.md#510-silver).

## Tombstones and clock skew

A tombstone is an ordinary version with `_is_deleted = true`; current live rows are
`_valid_to IS NULL AND NOT _is_deleted`. Tombstones are dated by bronze landing time, versions
by source time, so clock skew between vendor and AWS can misorder the two within seconds.
