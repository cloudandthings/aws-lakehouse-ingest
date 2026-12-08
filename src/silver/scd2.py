"""`write_mode: scd2`: full history, one version per change of `_row_hash` (docs/silver/design.md S5, S6).

Every run rebuilds the timeline of each key the batch touches: the key's versions already in the table
plus the batch's rows, one row per (key, `_valid_from`), runs of an unchanged state collapsed into their
first version, `_valid_to` recomputed with lead(). The difference to the table is MERGEd back on
(key, `_valid_from`). Late and out-of-order rows take the same path, and a batch that changes no
version commits nothing, so re-running a partition is a no-op.

Deletes (S8): `soft_delete` marks a version `_is_deleted`; in a `full` run, keys of the table's live
versions as of the snapshot's landing (by bronze load id) that the complete snapshot lacks get a
tombstone version (a copy of that version, `_is_deleted`, dated by landing time), unless the snapshot
guard fails the run first; an old date re-run compares with the table as it was then, not now. A key whose
snapshot record was quarantined is in the snapshot.

The keys form (S13, `deletes_of`): a keys snapshot, only the target's key columns, takes the same comparison
against the target table and writes its tombstones only (`write_tombstones`).
"""

from __future__ import annotations

import logging

from pyspark.errors import UnsupportedOperationException
from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from .config import SilverConfig
from .readers import BRONZE_LOAD_ID, LANDED_AT
from .write import ensure_table, quote

log = logging.getLogger("silver_glue")

VALID_FROM = "_valid_from"
VALID_TO = "_valid_to"  # null for the current version
IS_DELETED = "_is_deleted"
ROW_HASH = "_row_hash"
TRACKED = ("_rescued_data", "_unknown_keys")  # written with the version, not part of its hash
_STATE = "_state"  # (_row_hash, _is_deleted): a new version opens only when it changes
_OP = "_op"


class SnapshotGuardError(RuntimeError):
    """A `full` snapshot is empty or smaller than `snapshot_guard` x the table's live keys: nothing is written."""


def row_hash(columns: list[str]) -> Column:
    """sha256 of the columns as JSON. Sorted by name, so config order does not matter; to_json drops
    nulls, so adding a column that is null for existing rows keeps their hashes."""
    return F.sha2(F.to_json(F.struct(*[F.col(c) for c in sorted(columns)])), 256)


def load_order(column: str) -> Column:
    """A bronze load id as a number: dlt's load id is the load's start time in epoch seconds, so it
    orders loads by when they landed."""
    return F.col(column).try_cast("decimal(38,9)")


def table_columns(cfg: SilverConfig) -> list[str]:
    return [*cfg.column_names, *TRACKED, VALID_FROM, VALID_TO, IS_DELETED, ROW_HASH, BRONZE_LOAD_ID]


def partitioning(cfg: SilverConfig) -> list[str]:
    return [f"{cfg.history_partition}({VALID_TO})", *cfg.partition_by]


def candidates(cfg: SilverConfig, rows: DataFrame) -> DataFrame:
    """The batch as versions: `_valid_from` from `cursor` (landing time without one), hash, no `_valid_to`."""
    columns = cfg.column_names
    valid_from = F.col(cfg.cursor).cast("timestamp") if cfg.cursor else F.col(LANDED_AT)
    hashed = [c for c in columns if c not in cfg.hash_exclude]
    deleted = F.coalesce(F.expr(cfg.soft_delete).cast("boolean"), F.lit(False)) if cfg.soft_delete else F.lit(False)
    return rows.select(
        *columns,
        *TRACKED,
        valid_from.alias(VALID_FROM),
        F.lit(None).cast("timestamp").alias(VALID_TO),
        deleted.alias(IS_DELETED),
        row_hash(hashed).alias(ROW_HASH),
        BRONZE_LOAD_ID,
        LANDED_AT,
    )


def rebuild(cfg: SilverConfig, new: DataFrame, existing: DataFrame, columns: list[str] | None = None) -> DataFrame:
    """The rebuilt timeline of every key in `new`, from `new` and the keys' `existing` versions.

    One row per (key, `_valid_from`): the state of the latest bronze load wins; among rows with that
    state the earliest is kept (an existing version before a re-landed copy), so re-arrivals change
    nothing. Consecutive versions with the same state collapse into the first. `columns`: the table's
    columns (default `table_columns(cfg)`).
    """
    key = list(cfg.key)
    load = load_order(BRONZE_LOAD_ID)
    rows = new.withColumn("_existing", F.lit(False)).unionByName(
        existing.withColumn(LANDED_AT, F.lit(None).cast("timestamp")).withColumn("_existing", F.lit(True))
    )
    rows = rows.withColumn(_STATE, F.struct(ROW_HASH, IS_DELETED))
    at = Window.partitionBy(*key, VALID_FROM)
    latest = at.orderBy(load.desc_nulls_last(), F.col(LANDED_AT).desc_nulls_last(), F.col(ROW_HASH).desc())
    earliest = at.orderBy(F.col("_existing").desc(), load.asc_nulls_last(), F.col(LANDED_AT).asc_nulls_last())
    one = (
        rows.withColumn("_winner", F.first(_STATE).over(latest))
        .where(F.col(_STATE) == F.col("_winner"))
        .withColumn("_rn", F.row_number().over(earliest))
        .where("_rn = 1")
    )
    timeline = Window.partitionBy(*key).orderBy(VALID_FROM)
    changed = one.withColumn("_prev", F.lag(_STATE).over(timeline)).where(
        F.col("_prev").isNull() | (F.col("_prev") != F.col(_STATE))
    )
    return changed.withColumn(VALID_TO, F.lead(VALID_FROM).over(timeline)).select(*(columns or table_columns(cfg)))


def changes(cfg: SilverConfig, rebuilt: DataFrame, existing: DataFrame, columns: list[str] | None = None) -> DataFrame:
    """Rows to MERGE with `_op`: `upsert` for new or different versions, `delete` for versions the
    rebuilt timeline no longer has (a late row with the same state as a later version absorbs it)."""
    on = [*cfg.key, VALID_FROM]
    columns = columns or table_columns(cfg)
    matched = [F.col(f"s.{c}") == F.col(f"t.{c}") for c in on]
    joined = rebuilt.alias("s").join(existing.alias("t"), on=matched, how="full")
    in_s, in_t = F.col(f"s.{VALID_FROM}").isNotNull(), F.col(f"t.{VALID_FROM}").isNotNull()
    differs = F.lit(False)
    for c in columns:
        differs = differs | ~F.col(f"s.{c}").eqNullSafe(F.col(f"t.{c}"))
    upserts = joined.where(in_s & (~in_t | differs)).select("s.*").withColumn(_OP, F.lit("upsert"))
    deletes = joined.where(~in_s).select("t.*").withColumn(_OP, F.lit("delete"))
    return upserts.unionByName(deletes)


def guard(cfg: SilverConfig, name: str, n_keys: int, n_rows: int, n_live: int) -> None:
    if n_live and (n_rows == 0 or n_keys < cfg.snapshot_guard * n_live):
        raise SnapshotGuardError(
            f"{name}: the full snapshot has {n_keys} keys ({n_rows} rows) against {n_live} live keys; "
            f"snapshot_guard {cfg.snapshot_guard} fails the run instead of tombstoning. Nothing was written"
        )


def guard_missing_snapshot(spark: SparkSession, cfg: SilverConfig, name: str) -> None:
    """A `full` run whose bronze partition does not exist is an empty snapshot (bronze writes no file for
    zero records): it fails when the table has live keys, and is nothing to do otherwise."""
    if spark.catalog.tableExists(name):
        live = spark.table(name).where(F.col(VALID_TO).isNull() & ~F.col(IS_DELETED)).count()
        guard(cfg, name, 0, 0, live)


def snapshot_deletes(
    spark: SparkSession,
    cfg: SilverConfig,
    new: DataFrame,
    name: str,
    rejected_keys: DataFrame | None = None,
    keys_only: bool = False,
) -> DataFrame:
    """Apply a complete `full` snapshot (`new`) to the live keys of table `name`; returns `new` plus tombstones.

    The snapshot is compared with the table as of its landing (each key's latest version by `_valid_from`
    among those its bronze loads or earlier ones landed: `_bronze_load_id` orders loads by landing time),
    not now, so re-running an old date creates no false deletes, even for a key landed later with a cursor
    earlier than the snapshot: a key live at that time and absent from the snapshot gets a tombstone (a
    copy of its version at that time) dated by the snapshot's landing time (the latest landing time of
    its rows), which `rebuild` orders among the key's later versions. `rejected_keys` are keys the
    snapshot has whose records were quarantined: present, so not tombstoned (their versions stay as
    they are). Fails with SnapshotGuardError, before anything is written, when the snapshot has no rows
    or fewer distinct keys than `snapshot_guard` x the keys live at that time. A key in the snapshot
    whose version at that time is a tombstone is dated by landing time, so its live version follows
    the tombstone.

    `keys_only` (the keys form, S13): `new` is a keys snapshot (key columns, `_bronze_load_id`, `_landed_at`)
    of the existing table `name`, whose columns the tombstones copy. Returns the tombstones alone: a keys
    snapshot holds no values, so it never brings a tombstoned key back.
    """
    key = list(cfg.key)
    cols = spark.table(name).columns if keys_only else table_columns(cfg)
    present = new.select(*key)
    if rejected_keys is not None:
        present = present.unionByName(rejected_keys.select(*key))
    present = present.distinct()
    stats = new.agg(
        F.count(F.lit(1)).alias("n"),
        F.max(LANDED_AT).alias("landed"),
        F.max_by(BRONZE_LOAD_ID, load_order(BRONZE_LOAD_ID)).alias("load"),
        F.max(load_order(BRONZE_LOAD_ID)).alias("load_order"),
    ).first()
    n_new, landed, load = stats["n"], stats["landed"], stats["load"]
    if not spark.catalog.tableExists(name):
        return new
    table = spark.table(name).select(*cols)
    if landed is None:  # no rows (every record rejected): the current versions, for the guard
        as_of = table.where(F.col(VALID_TO).isNull())
    else:  # each key's latest version among those landed by the snapshot's last load or before it
        # a load id that is not a number (none the bronze layout lets through) counts as landed before
        landed_by = F.coalesce(load_order(BRONZE_LOAD_ID) <= F.lit(stats["load_order"]), F.lit(True))
        latest = Window.partitionBy(*key).orderBy(F.col(VALID_FROM).desc())
        as_of = (
            table.where(landed_by).withColumn("_rn", F.row_number().over(latest)).where("_rn = 1").drop("_rn")
        )
    live = as_of.where(~F.col(IS_DELETED))
    guard(cfg, name, present.count(), n_new, live.count())
    gone = live.join(present, key, "left_anti")
    tombstones = gone.select(
        *[c for c in cols if c not in (VALID_FROM, IS_DELETED, BRONZE_LOAD_ID)],
        F.lit(landed).cast("timestamp").alias(VALID_FROM),
        F.lit(True).alias(IS_DELETED),
        F.lit(load).alias(BRONZE_LOAD_ID),
        F.lit(landed).cast("timestamp").alias(LANDED_AT),
    )
    if keys_only:
        return tombstones.select(*cols, LANDED_AT)
    tombstoned = as_of.where(F.col(IS_DELETED)).select(*key).distinct()
    back = tombstoned.join(present, key, "left_semi").withColumn("_back", F.lit(True))
    new = new.join(back, key, "left").withColumn(
        VALID_FROM, F.when(F.col("_back"), F.lit(landed)).otherwise(F.col(VALID_FROM))
    )
    new = new.drop("_back")
    return new.unionByName(tombstones.select(*new.columns))


def write_scd2(
    spark: SparkSession,
    cfg: SilverConfig,
    rows: DataFrame,
    name: str,
    mode: str = "incremental",
    rejected_keys: DataFrame | None = None,
) -> int:
    """MERGE the batch's versions into `name`; returns the number of versions inserted, changed or removed.

    In `mode == "full"` the batch is a complete snapshot and absent keys are tombstoned (snapshot_deletes);
    `rejected_keys`, the keys of its quarantined records, are not absent.
    """
    new = candidates(cfg, rows)
    if mode == "full":
        new = snapshot_deletes(spark, cfg, new, name, rejected_keys)
    ensure_table(spark, cfg, name, new.select(*table_columns(cfg)), partitioning(cfg))
    return merge(spark, cfg, new, name, table_columns(cfg))


def write_tombstones(
    spark: SparkSession, cfg: SilverConfig, rows: DataFrame, name: str, rejected_keys: DataFrame | None = None
) -> int:
    """The keys form (S13): tombstone the live keys of the target table `name` missing from the keys snapshot
    `rows`, as a `full` run would (snapshot_deletes, guard included). Writes tombstones only; returns the
    versions inserted, changed or removed. A target that does not exist yet holds no key: nothing to do.
    """
    if not spark.catalog.tableExists(name):
        return 0
    keys = rows.select(*cfg.key, BRONZE_LOAD_ID, LANDED_AT)
    tombstones = snapshot_deletes(spark, cfg, keys, name, rejected_keys, keys_only=True)
    return merge(spark, cfg, tombstones, name, spark.table(name).columns)


def merge(spark: SparkSession, cfg: SilverConfig, new: DataFrame, name: str, columns: list[str]) -> int:
    """MERGE the rebuilt timelines of `new`'s keys into the existing table `name` (whose columns are `columns`);
    returns the number of versions inserted, changed or removed."""
    key = list(cfg.key)
    existing = spark.table(name).select(*columns).join(new.select(*key).distinct(), key, "left_semi")
    # checkpointed: the MERGE changes the table the diff is computed from
    diff = changes(cfg, rebuild(cfg, new, existing, columns), existing, columns).localCheckpoint()
    n = diff.count()
    if n == 0:
        return 0  # nothing would change: commit nothing
    diff.createOrReplaceTempView("_silver_scd2_changes")
    on = " AND ".join(f"t.{quote(c)} <=> s.{quote(c)}" for c in [*key, VALID_FROM])
    update = ", ".join(f"{quote(c)} = s.{quote(c)}" for c in columns)
    insert = ", ".join(quote(c) for c in columns)
    values = ", ".join(f"s.{quote(c)}" for c in columns)
    spark.sql(
        f"MERGE INTO {name} t USING _silver_scd2_changes s ON {on} "
        f"WHEN MATCHED AND s.{_OP} = 'delete' THEN DELETE "
        f"WHEN MATCHED THEN UPDATE SET {update} "
        f"WHEN NOT MATCHED AND s.{_OP} = 'upsert' THEN INSERT ({insert}) VALUES ({values})"
    )
    log.info("%s: %d versions merged", name, n)
    return n


def current_view(spark: SparkSession, name: str) -> str | None:
    """Create or replace `<name>_current` (live versions: `_valid_to IS NULL AND NOT _is_deleted`).

    Replaced every run, so a column added to the table reaches the view.

    Returns the view's name, or None when the catalog cannot hold views: Iceberg 1.11's GlueCatalog
    and Hadoop catalog implement no views (docs/open-items.md). The table is written either way.
    """
    view = f"{name}_current"
    try:
        spark.sql(
            f"CREATE OR REPLACE VIEW {view} AS SELECT * FROM {name} "
            f"WHERE {VALID_TO} IS NULL AND NOT {IS_DELETED}"
        )
    except UnsupportedOperationException as e:
        log.warning("%s: not created, the catalog has no views (%s)", view, e)
        return None
    return view
