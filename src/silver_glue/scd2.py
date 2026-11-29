"""`write_mode: scd2`: full history, one version per change of `_row_hash` (docs/silver/design.md S5, S6).

Every run rebuilds the timeline of each key the batch touches: the key's versions already in the table
plus the batch's rows, one row per (key, `_valid_from`), runs of an unchanged state collapsed into their
first version, `_valid_to` recomputed with lead(). The difference to the table is MERGEd back on
(key, `_valid_from`). Late and out-of-order rows take the same path, and a batch that changes no
version commits nothing, so re-running a partition is a no-op.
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


def row_hash(columns: list[str]) -> Column:
    """sha256 of the columns as JSON. Sorted by name, so config order does not matter; to_json drops
    nulls, so adding a column that is null for existing rows keeps their hashes."""
    return F.sha2(F.to_json(F.struct(*[F.col(c) for c in sorted(columns)])), 256)


def table_columns(cfg: SilverConfig) -> list[str]:
    return [*cfg.column_names, *TRACKED, VALID_FROM, VALID_TO, IS_DELETED, ROW_HASH, BRONZE_LOAD_ID]


def partitioning(cfg: SilverConfig) -> list[str]:
    return [f"{cfg.history_partition}({VALID_TO})", *cfg.partition_by]


def candidates(cfg: SilverConfig, rows: DataFrame) -> DataFrame:
    """The batch as versions: `_valid_from` from `cursor` (landing time without one), hash, no `_valid_to`."""
    columns = cfg.column_names
    valid_from = F.col(cfg.cursor).cast("timestamp") if cfg.cursor else F.col(LANDED_AT)
    hashed = [c for c in columns if c not in cfg.hash_exclude]
    return rows.select(
        *columns,
        *TRACKED,
        valid_from.alias(VALID_FROM),
        F.lit(None).cast("timestamp").alias(VALID_TO),
        F.lit(False).alias(IS_DELETED),
        row_hash(hashed).alias(ROW_HASH),
        BRONZE_LOAD_ID,
        LANDED_AT,
    )


def rebuild(cfg: SilverConfig, new: DataFrame, existing: DataFrame) -> DataFrame:
    """The rebuilt timeline of every key in `new`, from `new` and the keys' `existing` versions.

    One row per (key, `_valid_from`): the state of the latest bronze load wins; among rows with that
    state the earliest is kept (an existing version before a re-landed copy), so re-arrivals change
    nothing. Consecutive versions with the same state collapse into the first.
    """
    key = list(cfg.key)
    load = F.col(BRONZE_LOAD_ID).try_cast("decimal(38,9)")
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
    return changed.withColumn(VALID_TO, F.lead(VALID_FROM).over(timeline)).select(*table_columns(cfg))


def changes(cfg: SilverConfig, rebuilt: DataFrame, existing: DataFrame) -> DataFrame:
    """Rows to MERGE with `_op`: `upsert` for new or different versions, `delete` for versions the
    rebuilt timeline no longer has (a late row with the same state as a later version absorbs it)."""
    on = [*cfg.key, VALID_FROM]
    columns = table_columns(cfg)
    matched = [F.col(f"s.{c}") == F.col(f"t.{c}") for c in on]
    joined = rebuilt.alias("s").join(existing.alias("t"), on=matched, how="full")
    in_s, in_t = F.col(f"s.{VALID_FROM}").isNotNull(), F.col(f"t.{VALID_FROM}").isNotNull()
    differs = F.lit(False)
    for c in columns:
        differs = differs | ~F.col(f"s.{c}").eqNullSafe(F.col(f"t.{c}"))
    upserts = joined.where(in_s & (~in_t | differs)).select("s.*").withColumn(_OP, F.lit("upsert"))
    deletes = joined.where(~in_s).select("t.*").withColumn(_OP, F.lit("delete"))
    return upserts.unionByName(deletes)


def write_scd2(spark: SparkSession, cfg: SilverConfig, rows: DataFrame, name: str) -> int:
    """MERGE the batch's versions into `name`; returns the number of versions inserted, changed or removed."""
    new = candidates(cfg, rows)
    ensure_table(spark, cfg, name, new.select(*table_columns(cfg)), partitioning(cfg))
    key = list(cfg.key)
    existing = spark.table(name).select(*table_columns(cfg)).join(new.select(*key).distinct(), key, "left_semi")
    diff = changes(cfg, rebuild(cfg, new, existing), existing).localCheckpoint()  # before the MERGE changes it
    n = diff.count()
    if n == 0:
        return 0  # nothing would change: commit nothing
    diff.createOrReplaceTempView("_silver_scd2_changes")
    columns = table_columns(cfg)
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
