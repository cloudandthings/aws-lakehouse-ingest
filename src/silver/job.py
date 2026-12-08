"""Glue 6.0 entry point of the shared silver job: one run = one silver table for one `{partition_date, mode}`.

Arguments (docs/silver/design.md S9):
    --pipeline_config   base64 of the table's silver config JSON
    --mode              incremental | full | backfill: the bronze mode folder to read
    --partition_date    YYYY-MM-DD: the pipeline run date, the bronze date folder to read
    --bronze_root       bronze root, e.g. s3://lake/bronze (a source's bronze is <bronze_root>/<source_id>)
    --warehouse         Iceberg warehouse, e.g. s3://lake/silver
Glue adds its own arguments (--JOB_NAME, ...); they are ignored.

The table is `glue_catalog.silver.<source_id>__<table>`. Unless the session already defines
`glue_catalog` (a test's Hadoop catalog), it is the Glue Data Catalog.
"""

from __future__ import annotations

import argparse
import base64
import binascii
import logging
from collections.abc import Sequence

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from bronze.common.config import partition_date

from .config import MODES, ConfigError, SilverConfig
from .quarantine import quarantine, set_retention
from .readers import read_api, read_db
from .scd2 import current_view, guard_missing_snapshot, write_scd2, write_tombstones
from .write import widen, write

CATALOG = "glue_catalog"
DATABASE = "silver"
ICEBERG_EXTENSIONS = "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
GLUE_CATALOG = {
    f"spark.sql.catalog.{CATALOG}": "org.apache.iceberg.spark.SparkCatalog",
    f"spark.sql.catalog.{CATALOG}.type": "glue",
    f"spark.sql.catalog.{CATALOG}.io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
}

log = logging.getLogger("silver_glue")


def parse_args(argv: Sequence[str] | None) -> argparse.Namespace:
    ap = argparse.ArgumentParser(prog="silver_glue")
    for name in ("pipeline_config", "mode", "partition_date", "bronze_root", "warehouse"):
        ap.add_argument(f"--{name}", required=True)
    args, _ = ap.parse_known_args(argv)
    try:
        text = base64.b64decode(args.pipeline_config, validate=True)
    except (binascii.Error, ValueError) as e:
        raise ConfigError(f"--pipeline_config is not base64: {e}") from e
    args.config = SilverConfig.from_json(text)
    if args.mode not in MODES:
        raise ConfigError(f"--mode must be one of {MODES}, got {args.mode!r}")
    if args.config.deletes_of is not None and args.mode != "full":
        raise ConfigError(f"--mode must be full for a keys snapshot (deletes_of), got {args.mode!r}")
    args.day = partition_date(args.partition_date, ConfigError)
    return args


def session(warehouse: str) -> SparkSession:
    spark = (
        SparkSession.builder.appName("silver_glue")
        .config("spark.sql.extensions", ICEBERG_EXTENSIONS)  # takes effect only when this creates the session
        .getOrCreate()
    )
    # S12: cleaning casts offset-less text and naive timestamps in this zone, then moves them with
    # to_utc_timestamp, which reads them as UTC wall clock; any other zone shifts them (a test guards it)
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.ansi.enabled", "true")  # S3: a bad cast in `derived` or `filter` fails the run
    if spark.conf.get(f"spark.sql.catalog.{CATALOG}", None) is None:
        for k, v in GLUE_CATALOG.items():
            spark.conf.set(k, v)
    spark.conf.set(f"spark.sql.catalog.{CATALOG}.warehouse", warehouse)
    return spark


def apply_expressions(cfg: SilverConfig, rows: DataFrame) -> DataFrame:
    """`derived` columns in order (each may use the ones before it), then `filter` over all silver columns.
    ANSI mode is on: a failing expression fails the run (use try_* in the expression to tolerate bad data)."""
    for d in cfg.derived:
        rows = rows.withColumn(d.name, F.expr(d.expr))
    if cfg.filter:
        rows = rows.where(F.expr(cfg.filter))
    return rows


def main(argv: Sequence[str] | None = None) -> dict:
    """Run one silver table for one bronze partition. Returns a summary; raises on any failure."""
    args = parse_args(argv)
    cfg: SilverConfig = args.config
    spark = session(args.warehouse)
    name = f"{CATALOG}.{DATABASE}.{cfg.silver_table}"
    summary = {"table": name, "mode": args.mode, "partition_date": args.day.isoformat(), "rows": 0, "rejects": 0}
    batch = (read_db if cfg.kind == "db" else read_api)(spark, args.bronze_root, cfg, args.mode, args.day)
    if batch is None:
        if args.mode == "full" and cfg.write_mode == "scd2":
            guard_missing_snapshot(spark, cfg, name)  # no bronze file = an empty snapshot
        log.info("no bronze for %s: nothing to do", summary)
        return summary
    rows = widen(apply_expressions(cfg, batch.rows))  # the batch carries the types the table stores
    if cfg.deletes_of is not None:  # a keys snapshot (S13): tombstones in the target, no quarantine
        summary["rows"] = write_tombstones(spark, cfg, rows, name, batch.rejected_keys)
        summary["null_keys"] = batch.rejects.count()  # a keys snapshot's only rejects
        log.info("silver done %s", summary)
        return summary
    if cfg.write_mode == "scd2":
        summary["rows"] = write_scd2(spark, cfg, rows, name, args.mode, batch.rejected_keys)
        summary["current_view"] = current_view(spark, name)
    else:
        summary["rows"] = write(spark, cfg, rows, name)
    # After the table: a run that fails (snapshot guard, an expression, a schema change) quarantines nothing.
    # Quarantining is idempotent, so a failure here is retried by re-running the partition.
    summary["rejects"] = batch.rejects.count()
    if summary["rejects"]:
        log.warning("%s: %d rows cannot reach silver (bronze error, bad payload, null key)", name, summary["rejects"])
        summary["quarantined"] = quarantine(spark, batch.rejects, name, args.mode, args.day.isoformat())
        if cfg.quarantine_retention_days:
            set_retention(spark, name, cfg.quarantine_retention_days)
    log.info("silver done %s", summary)
    return summary


if __name__ == "__main__":  # pragma: no cover
    import sys

    logging.basicConfig(level=logging.INFO)
    main(sys.argv[1:])
