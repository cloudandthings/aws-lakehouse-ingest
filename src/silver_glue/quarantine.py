"""Lazy quarantine (docs/silver/design.md S7): rows that cannot reach silver go to
`<silver table>__quarantine`, a table created only by a run that has such a row.

A row is identified by a hash of its reason, bronze reference and content, and inserted only when that id
is absent, so re-running a partition (or re-landed bronze copies) never duplicates it.
"""

from __future__ import annotations

import logging

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from .readers import BRONZE_LOAD_ID
from .write import TABLE_PROPERTIES, quote

log = logging.getLogger("silver_glue")

REJECT_ID = "_reject_id"
QUARANTINED_AT = "_quarantined_at"
SUFFIX = "__quarantine"
# Set from the config's quarantine_retention_days; the maintenance job deletes older rows (S11)
RETENTION_PROPERTY = "silver.quarantine-retention-days"


def quarantine_table(name: str) -> str:
    return f"{name}{SUFFIX}"


def set_retention(spark: SparkSession, name: str, days: int) -> None:
    """Record `quarantine_retention_days` on the quarantine table of `name`, for the maintenance job."""
    spark.sql(f"ALTER TABLE {quarantine_table(name)} SET TBLPROPERTIES ('{RETENTION_PROPERTY}'='{days}')")


def quarantine(spark: SparkSession, rejects: DataFrame, name: str, mode: str, partition_date: str) -> int:
    """Insert the batch's rejects into `<name>__quarantine`, creating it on first use. Returns rows added."""
    table = quarantine_table(name)
    parts = [F.col(c).cast("string") for c in ("reason", "record_id", "payload", BRONZE_LOAD_ID)]
    parts.append(F.base64("payload_raw"))
    rows = (
        rejects
        .withColumn("mode", F.lit(mode))
        .withColumn("partition_date", F.lit(partition_date).cast("date"))
        .withColumn(REJECT_ID, F.sha2(F.to_json(F.struct(*parts, "mode")), 256))
        .withColumn(QUARANTINED_AT, F.current_timestamp())
        .dropDuplicates([REJECT_ID])
    )
    if not spark.catalog.tableExists(table):
        columns = ", ".join(f"{quote(f.name)} {f.dataType.simpleString()}" for f in rows.schema.fields)
        props = ", ".join(f"'{k}'='{v}'" for k, v in TABLE_PROPERTIES.items())
        spark.sql(f"CREATE TABLE IF NOT EXISTS {table} ({columns}) USING iceberg TBLPROPERTIES ({props})")
        log.info("created %s", table)
    new = rows.join(spark.table(table).select(REJECT_ID), REJECT_ID, "left_anti").localCheckpoint()
    n = new.count()
    if n:
        new.createOrReplaceTempView("_silver_quarantine")
        spark.sql(f"MERGE INTO {table} t USING _silver_quarantine s ON t.{REJECT_ID} = s.{REJECT_ID} "
                  "WHEN NOT MATCHED THEN INSERT *")
    return n
