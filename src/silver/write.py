"""Write a batch into its Iceberg v2 table: `scd1` (current state) and `append` (immutable events).
`scd2` (history) is in scd2.py.

Both are idempotent: the batch is first reduced to the rows that would change the table, and when none
would, nothing is committed (re-running a partition leaves the table and its snapshots alone).
"""

from __future__ import annotations

import logging
from collections.abc import Sequence

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import ByteType, ShortType

from .config import SilverConfig
from .readers import BRONZE_LOAD_ID, LANDED_AT

log = logging.getLogger("silver_glue")

METADATA = ("_rescued_data", "_unknown_keys", BRONZE_LOAD_ID)
# Concurrent runs on one table (a scheduled and a manual one) conflict at commit; the merge is idempotent,
# so retrying a commit is safe.
TABLE_PROPERTIES = {"format-version": "2", "commit.retry.num-retries": "20"}


def quote(name: str) -> str:
    return f"`{name}`"


def widen(rows: DataFrame) -> DataFrame:
    """`smallint` and `tinyint` columns as `int`: Iceberg has no narrower integer and stores them as `int`, so
    the batch must carry `int` too or the strict `evolve` sees a type change on every run after the first."""
    narrow = [f.name for f in rows.schema.fields if isinstance(f.dataType, ShortType | ByteType)]
    return rows.withColumns({c: F.col(quote(c)).cast("int") for c in narrow}) if narrow else rows


def ensure_table(
    spark: SparkSession, cfg: SilverConfig, name: str, df: DataFrame, partitions: Sequence[str] | None = None
) -> None:
    """Create the table from the batch's columns on its first run, partitioned by `partitions`
    (default: the config's `partition_by`)."""
    if spark.catalog.tableExists(name):
        evolve(spark, name, df)
        return
    columns = ", ".join(f"{quote(f.name)} {f.dataType.simpleString()}" for f in df.schema.fields)
    partitions = cfg.partition_by if partitions is None else partitions
    partitioned = f" PARTITIONED BY ({', '.join(partitions)})" if partitions else ""
    props = ", ".join(f"'{k}'='{v}'" for k, v in TABLE_PROPERTIES.items())
    spark.sql(f"CREATE TABLE IF NOT EXISTS {name} ({columns}) USING iceberg{partitioned} TBLPROPERTIES ({props})")
    log.info("created %s", name)


class SchemaChangeError(RuntimeError):
    """The configured columns no longer match the table in a way that cannot be applied in place."""


def evolve(spark: SparkSession, name: str, df: DataFrame) -> list[str]:
    """Bring the table to the batch's columns (S6): a new column is added with ALTER TABLE ADD COLUMN;
    a changed type or a removed column fails the run (the same freeze rule as bronze). Returns the added names."""
    table = {f.name: f.dataType.simpleString() for f in spark.table(name).schema.fields}
    batch = {f.name: f.dataType.simpleString() for f in df.schema.fields}
    changed = [f"{c}: {table[c]} -> {batch[c]}" for c in batch if c in table and table[c] != batch[c]]
    removed = [c for c in table if c not in batch]
    if changed or removed:
        raise SchemaChangeError(
            f"{name}: a column type changed {changed} or columns were removed {removed}; "
            "silver evolves only by adding columns (a new table name starts over)"
        )
    added = [c for c in batch if c not in table]
    if added:
        columns = ", ".join(f"{quote(c)} {batch[c]}" for c in added)
        spark.sql(f"ALTER TABLE {name} ADD COLUMNS ({columns})")
        log.info("%s: added columns %s", name, added)
    return added


def write(spark: SparkSession, cfg: SilverConfig, rows: DataFrame, name: str) -> int:
    """MERGE the batch into `name` per `cfg.write_mode`; returns the number of rows changed or added."""
    columns = cfg.column_names
    batch = rows.select(*columns, *METADATA, LANDED_AT)
    if cfg.write_mode == "scd1":
        return _scd1(spark, cfg, batch, name, columns)
    if cfg.write_mode == "append":
        return _append(spark, cfg, batch, name, columns)
    raise ValueError(f"write_mode {cfg.write_mode} is written by scd2.write_scd2")


def _latest(batch: DataFrame, partition: list[str], cfg: SilverConfig) -> DataFrame:
    """One row per `partition`: the highest cursor, ties to the latest landing (bronze is at least once)."""
    order = [F.col(cfg.cursor).desc_nulls_last()] if cfg.cursor else []
    w = Window.partitionBy(*partition).orderBy(*order, F.col(LANDED_AT).desc(), F.col(BRONZE_LOAD_ID).desc())
    return batch.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn", LANDED_AT)


def _matches(columns: list[str]) -> str:
    return " AND ".join(f"t.{quote(c)} <=> s.{quote(c)}" for c in columns)


def _merge(spark: SparkSession, changes: DataFrame, name: str, on: list[str], update: bool) -> int:
    changes = changes.localCheckpoint()  # computed against the table before the MERGE changes it
    n = changes.count()
    if n == 0:
        return 0  # nothing would change: commit nothing
    changes.createOrReplaceTempView("_silver_changes")
    matched = "WHEN MATCHED THEN UPDATE SET * " if update else ""
    spark.sql(
        f"MERGE INTO {name} t USING _silver_changes s ON {_matches(on)} {matched}WHEN NOT MATCHED THEN INSERT *"
    )
    return n


def _scd1(spark: SparkSession, cfg: SilverConfig, batch: DataFrame, name: str, columns: list[str]) -> int:
    """Current state by key. With a cursor, a strictly newer cursor wins; without one, a changed row wins."""
    key = list(cfg.key)
    latest = _latest(batch, key, cfg)
    ensure_table(spark, cfg, name, latest)
    target = spark.table(name).alias("t")
    joined = latest.alias("s").join(target, on=[F.col(f"s.{k}") == F.col(f"t.{k}") for k in key], how="left")
    is_new = F.col(f"t.{key[0]}").isNull()
    if cfg.cursor:
        s_cur, t_cur = F.col(f"s.{cfg.cursor}"), F.col(f"t.{cfg.cursor}")
        newer = s_cur.isNotNull() & (t_cur.isNull() | (s_cur > t_cur))
    else:
        newer = F.lit(False)
        for c in [*columns, "_rescued_data", "_unknown_keys"]:
            newer = newer | ~F.col(f"s.{c}").eqNullSafe(F.col(f"t.{c}"))
    changes = joined.where(is_new | newer).select("s.*")
    return _merge(spark, changes, name, key, update=True)


def _append(spark: SparkSession, cfg: SilverConfig, batch: DataFrame, name: str, columns: list[str]) -> int:
    """Immutable events: one row per key + cursor, inserted once, never updated."""
    on = [*cfg.key, cfg.cursor]
    latest = _latest(batch, on, cfg)
    ensure_table(spark, cfg, name, latest)
    changes = latest.join(spark.table(name).select(*on), on=on, how="left_anti")
    return _merge(spark, changes, name, on, update=False)
