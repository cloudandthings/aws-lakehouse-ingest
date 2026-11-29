"""Bronze readers: exactly one `{table, partition_date, mode}` folder, complete loads only.

The bronze dataset of a silver config is `<bronze_root>/<source_id>`: a pipeline's bronze `dataset_name`
is its `source_id`. Layout and completeness: docs/bronze-contract.md.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from .config import SilverConfig

LOAD_ID_FROM_FILE = r"/([0-9]+\.[0-9]+)\.[^/]+\.parquet$"  # {load_id}.{file_id}.parquet
# Metadata columns every reader adds; `_landed_at` orders re-landed copies and is not written by scd1/append
BRONZE_LOAD_ID = "_bronze_load_id"
LANDED_AT = "_landed_at"


@dataclass(frozen=True)
class Batch:
    rows: DataFrame  # the configured columns plus metadata, one row per bronze record
    rejects: DataFrame  # `reason` plus the bronze reference: rows that cannot reach silver


def dataset_root(bronze_root: str, cfg: SilverConfig) -> str:
    return f"{bronze_root.rstrip('/')}/{cfg.source_id}"


def partition_path(bronze_root: str, cfg: SilverConfig, mode: str, day: date) -> str:
    return f"{dataset_root(bronze_root, cfg)}/{cfg.table}/year={day:%Y}/month={day:%m}/day={day:%d}/mode={mode}"


def exists(spark: SparkSession, path: str) -> bool:
    jvm = spark._jvm
    p = jvm.org.apache.hadoop.fs.Path(path)
    return p.getFileSystem(spark._jsc.hadoopConfiguration()).exists(p)


def completed_load_ids(spark: SparkSession, root: str) -> DataFrame:
    """Load ids dlt marked complete (`_dlt_loads`, status 0). dlt writes the entry only when a load finishes."""
    path = f"{root}/_dlt_loads"
    if not exists(spark, path):
        return spark.createDataFrame([], "load_id string")
    return spark.read.json(path).where(F.col("status") == 0).select("load_id").distinct()


def read_bronze(spark: SparkSession, bronze_root: str, cfg: SilverConfig, mode: str, day: date) -> DataFrame | None:
    """The partition's rows from complete loads, with `_bronze_load_id`. None when the folder does not exist."""
    path = partition_path(bronze_root, cfg, mode, day)
    if not exists(spark, path):
        return None  # a day with no data has no folder: nothing to do, not an error
    df = (
        spark.read.option("pathGlobFilter", "*.parquet")
        .parquet(path)
        .withColumn(BRONZE_LOAD_ID, F.regexp_extract(F.col("_metadata.file_path"), LOAD_ID_FROM_FILE, 1))
    )
    done = completed_load_ids(spark, dataset_root(bronze_root, cfg)).withColumnRenamed("load_id", BRONZE_LOAD_ID)
    return df.join(F.broadcast(done), BRONZE_LOAD_ID, "left_semi")


def read_api(spark: SparkSession, bronze_root: str, cfg: SilverConfig, mode: str, day: date) -> Batch | None:
    """api bronze parsed into the configured typed columns.

    `payload` is parsed with try_parse_json (VARIANT, in memory only) and each column extracted with
    try_variant_get. `_rescued_data`: JSON object of configured fields present but failing their cast.
    `_unknown_keys`: top-level payload keys no column covers. Rows with a bronze `error`, a payload Spark
    cannot parse (NaN tokens), a null key (or, for append and scd2, a null cursor) are rejects.
    """
    bronze = read_bronze(spark, bronze_root, cfg, mode, day)
    if bronze is None:
        return None
    df = bronze.withColumn("_v", F.try_parse_json("payload"))
    typed = [F.try_variant_get("_v", c.path, c.type).alias(c.name) for c in cfg.columns]
    raw = [F.variant_get("_v", c.path, "variant") for c in cfg.columns]
    failed = [
        F.when(
            r.isNotNull() & ~F.is_variant_null(r) & F.try_variant_get("_v", c.path, c.type).isNull(),
            F.struct(F.lit(c.name).alias("k"), F.to_json(r).alias("v")),
        )
        for c, r in zip(cfg.columns, raw, strict=True)
    ]
    rescued = F.filter(F.array(*failed), lambda x: x.isNotNull())
    known = sorted({c.top_key for c in cfg.columns})
    unknown = F.array_except(
        F.coalesce(F.json_object_keys("payload"), F.array().cast("array<string>")), F.array(*[F.lit(k) for k in known])
    )
    parsed = df.select(
        *typed,
        F.when(F.size(rescued) > 0, F.to_json(F.map_from_entries(rescued))).alias("_rescued_data"),
        F.when(F.size(unknown) > 0, unknown).alias("_unknown_keys"),
        BRONZE_LOAD_ID,
        F.col("fetched_at").alias(LANDED_AT),
        F.col("error").alias("_error"),
        F.col("_v").isNull().alias("_unparsed"),
        "payload",
        "payload_raw",
        "record_id",
    )
    reason = _reject_reason(cfg)
    flagged = parsed.withColumn("reason", reason)
    rows = flagged.where(F.col("reason").isNull()).drop(
        "reason", "_error", "_unparsed", "payload", "payload_raw", "record_id"
    )
    rejects = flagged.where(F.col("reason").isNotNull()).select(
        "reason", "record_id", "payload", "payload_raw", BRONZE_LOAD_ID, LANDED_AT
    )
    return Batch(rows, rejects)


def _reject_reason(cfg: SilverConfig) -> Column:
    key_null = F.lit(False)
    for k in cfg.key:
        key_null = key_null | F.col(k).isNull()
    reason = (
        F.when(F.col("_error").isNotNull(), F.col("_error"))
        .when(F.col("_unparsed"), F.lit("silver: payload is not valid JSON for Spark"))
        .when(key_null, F.lit(f"silver: key {list(cfg.key)} has a null"))
    )
    if cfg.cursor is not None and cfg.write_mode in ("append", "scd2"):  # the cursor dates the row
        reason = reason.when(F.col(cfg.cursor).isNull(), F.lit(f"silver: cursor {cfg.cursor!r} is null"))
    return reason
