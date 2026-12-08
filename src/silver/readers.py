"""Bronze readers: exactly one `{table, partition_date, mode}` folder, complete loads only.

The bronze dataset of a silver config is `<bronze_root>/<source_id>` (SilverConfig.bronze_dataset).
Layout and completeness: docs/bronze-contract.md. The completeness rules (file name, marker folders, which
loads need a manifest) are `bronze.common.completeness`, shared with the landing writer and `bronze:check`.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DataType, StringType, TimestampNTZType, TimestampType

from bronze.common.completeness import LOAD_ID_FROM_FILE, loads_folder, manifests_folder, needs_manifest

from .clean import before_expr, cast, clean, expr_input
from .config import ApiColumn, DbColumn, SilverConfig

# Metadata columns every reader adds; `_landed_at` orders re-landed copies and is not written by scd1/append
BRONZE_LOAD_ID = "_bronze_load_id"
LANDED_AT = "_landed_at"


class CleaningTypeError(RuntimeError):
    """A db column sets `trim` or `case` but its bronze column is not a string (S12): the config cannot see
    bronze types, so the run fails while bronze is read."""


@dataclass(frozen=True)
class Batch:
    rows: DataFrame  # the configured columns plus metadata, one row per bronze record
    rejects: DataFrame  # `reason` plus the bronze reference: rows that cannot reach silver
    # The key of every reject whose key could be read: present in a `full` snapshot, so never tombstoned
    rejected_keys: DataFrame


@dataclass(frozen=True)
class ColumnRead:
    """One configured column as a reader extracts it: the step that holds cleaning (S12).

    `typed` is the silver value (aliased to the column name), and `rescued` the column's `_rescued_data` entry
    (`struct<k, v>`), null when there is none; None when the column can never be rescued (a db column without
    `type`).
    """

    typed: Column
    rescued: Column | None


def _rescue_entry(name: str, value: Column) -> Column:
    return F.struct(F.lit(name).alias("k"), value.alias("v"))


def _rescued_data(reads: list[ColumnRead]) -> Column:
    """`_rescued_data`: a JSON object of the columns whose value failed its cast, null when none did."""
    entries = [r.rescued for r in reads if r.rescued is not None]
    if not entries:
        return F.lit(None).cast("string")
    rescued = F.filter(F.array(*entries), lambda x: x.isNotNull())
    return F.when(F.size(rescued) > 0, F.to_json(F.map_from_entries(rescued)))


def _rejected_keys(cfg: SilverConfig, flagged: DataFrame) -> DataFrame:
    readable = F.lit(True)
    for k in cfg.key:
        readable = readable & F.col(k).isNotNull()
    return flagged.where(F.col("reason").isNotNull() & readable).select(*cfg.key).distinct()


def exists(spark: SparkSession, path: str) -> bool:
    jvm = spark._jvm
    p = jvm.org.apache.hadoop.fs.Path(path)
    return p.getFileSystem(spark._jsc.hadoopConfiguration()).exists(p)


def completed_load_ids(spark: SparkSession, root: str) -> DataFrame:
    """Load ids dlt marked complete (`_dlt_loads`, status 0). dlt writes the entry only when a load finishes."""
    path = loads_folder(root)
    if not exists(spark, path):
        return spark.createDataFrame([], "load_id string")
    return spark.read.json(path).where(F.col("status") == 0).select("load_id").distinct()


def manifest_load_ids(spark: SparkSession, root: str, table: str) -> DataFrame:
    """Load ids listed by any `_manifests/<table>/*.json`: the loads of complete `full` snapshots."""
    path = manifests_folder(root, table)
    if not exists(spark, path):
        return spark.createDataFrame([], "load_id string")
    manifests = spark.read.option("multiLine", True).json(f"{path}/*.json")
    return manifests.select(F.explode("load_ids").alias("load_id")).distinct()


def read_bronze(spark: SparkSession, bronze_root: str, cfg: SilverConfig, mode: str, day: date) -> DataFrame | None:
    """The partition's rows from complete loads, with `_bronze_load_id`. None when the folder does not exist.

    Complete: `_dlt_loads` status 0; for a db `full`, only loads a snapshot manifest lists.
    """
    path = cfg.bronze_partition(bronze_root, mode, day)
    if not exists(spark, path):
        return None  # a day with no data has no folder: nothing to do, not an error
    df = (
        spark.read.option("pathGlobFilter", "*.parquet")
        .parquet(path)
        .withColumn(BRONZE_LOAD_ID, F.regexp_extract(F.col("_metadata.file_path"), LOAD_ID_FROM_FILE, 1))
    )
    root = cfg.bronze_dataset(bronze_root)
    if needs_manifest(cfg.kind, mode):
        done = manifest_load_ids(spark, root, cfg.table)
    else:
        done = completed_load_ids(spark, root)
    done = done.withColumnRenamed("load_id", BRONZE_LOAD_ID)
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
    df = df.withColumns(
        {expr_input(c): before_expr(c, F.try_variant_get("_v", c.path, "string")) for c in cfg.columns if c.expr}
    )
    reads = [_read_api_column(c) for c in cfg.columns]
    known = sorted({c.top_key for c in cfg.columns})
    unknown = F.array_except(
        F.coalesce(F.json_object_keys("payload"), F.array().cast("array<string>")), F.array(*[F.lit(k) for k in known])
    )
    parsed = df.select(
        *[r.typed for r in reads],
        _rescued_data(reads).alias("_rescued_data"),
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
    return Batch(rows, rejects, _rejected_keys(cfg, flagged))


def _read_api_column(c: ApiColumn) -> ColumnRead:
    """An api column from the parsed payload `_v`: rescued when present, not JSON null, and failing its cast.

    Without cleaning, the value is extracted directly as `type`. With cleaning, it is extracted as text, cleaned
    and then cast, and rescued when the cleaned text is not null and the cast fails (S12).
    """
    raw = F.variant_get("_v", c.path, "variant")
    if c.cleans:
        cleaned = clean(c, F.try_variant_get("_v", c.path, "string"))
        typed = cast(c, cleaned)
        failed = cleaned.isNotNull() & typed.isNull()
    else:
        typed = F.try_variant_get("_v", c.path, c.type)
        failed = raw.isNotNull() & ~F.is_variant_null(raw) & typed.isNull()
    return ColumnRead(typed.alias(c.name), F.when(failed, _rescue_entry(c.name, F.to_json(raw))))


def _reject_reason(cfg: SilverConfig) -> Column:
    reason = F.when(F.col("_error").isNotNull(), F.col("_error")).when(
        F.col("_unparsed"), F.lit("silver: payload is not valid JSON for Spark")
    )
    return _null_reason(cfg, reason)


def _null_reason(cfg: SilverConfig, reason: Column | None = None) -> Column:
    """Both kinds: a null key is a reject, and so is a null cursor where it dates the row (append, scd2)."""
    key_null = F.lit(False)
    for k in cfg.key:
        key_null = key_null | F.col(k).isNull()
    message = F.lit(f"silver: key {list(cfg.key)} has a null")
    reason = F.when(key_null, message) if reason is None else reason.when(key_null, message)
    if cfg.cursor is not None and cfg.write_mode in ("append", "scd2"):
        reason = reason.when(F.col(cfg.cursor).isNull(), F.lit(f"silver: cursor {cfg.cursor!r} is null"))
    return reason


def read_db(spark: SparkSession, bronze_root: str, cfg: SilverConfig, mode: str, day: date) -> Batch | None:
    """db bronze (typed, source column names) reduced to the configured columns.

    Each column is `source` renamed to `name` and, when `type` is set, try_cast (a value that fails its cast
    becomes null and its source value is kept in `_rescued_data`). Unlisted bronze columns do not reach silver.
    A null key (or, for append and scd2, a null cursor) is a reject. The landing time (`_extracted_at`) is
    `_landed_at`: scd2's `_valid_from` when the table has no cursor.
    """
    bronze = read_bronze(spark, bronze_root, cfg, mode, day)
    if bronze is None:
        return None
    types = {f.name: f.dataType for f in bronze.schema.fields}
    columns = [cfg.db_column(c, isinstance(types.get(c.source), StringType)) for c in cfg.columns]
    bronze = bronze.withColumns(
        {expr_input(c): before_expr(c, _text_of(c, types)) for c in columns if c.expr is not None}
    )
    reads = [_read_db_column(c, types) for c in columns]
    everything = F.to_json(F.struct(*[F.col(f"`{f}`") for f in bronze.columns if f != BRONZE_LOAD_ID]))
    parsed = bronze.select(
        *[r.typed for r in reads],
        _rescued_data(reads).alias("_rescued_data"),
        F.lit(None).cast("array<string>").alias("_unknown_keys"),
        BRONZE_LOAD_ID,
        F.col("_extracted_at").alias(LANDED_AT),
        everything.alias("_payload"),
    )
    flagged = parsed.withColumn("reason", _null_reason(cfg))
    rows = flagged.where(F.col("reason").isNull()).drop("reason", "_payload")
    rejects = flagged.where(F.col("reason").isNotNull()).select(
        "reason",
        F.lit(None).cast("string").alias("record_id"),
        F.col("_payload").alias("payload"),
        F.lit(None).cast("binary").alias("payload_raw"),
        BRONZE_LOAD_ID,
        LANDED_AT,
    )
    return Batch(rows, rejects, _rejected_keys(cfg, flagged))


def _text_of(c: DbColumn, types: dict[str, DataType]) -> Column:
    """A db column's text: `trim` and `case` need a bronze string column (a failure naming the column and its
    bronze type); `expr` alone reads any bronze type through its string form."""
    raw = F.col(f"`{c.source}`")
    bronze_type = types.get(c.source)
    if isinstance(bronze_type, StringType):
        return raw
    if c.trim or c.case is not None:
        raise CleaningTypeError(
            f"silver column {c.name!r} sets trim or case, which need a string column: "
            f"bronze column {c.source!r} is {bronze_type.simpleString() if bronze_type else 'missing'}"
        )
    return raw.cast("string")


def _read_db_column(c: DbColumn, types: dict[str, DataType]) -> ColumnRead:
    """A db column from its bronze `source`: try_cast to `type` when set, rescued (as text) when the cast fails.

    With cleaning, the source text (the string form of a non-string column) is cleaned and then cast, and
    rescued when the cleaned text is not null and the cast fails, holding the raw source value (S12).
    `trim` and `case` need a string source (the run fails naming the column and its bronze type otherwise);
    an untyped column with `null_if`, `map` or `expr` is cast back to its bronze type. A bronze timestamp states its
    offset when it is time-zone aware (`timestamp`), not when naive (`timestamp_ntz`); `source_timezone` moves
    only the naive ones.
    """
    raw = F.col(f"`{c.source}`")
    if c.cleans:
        bronze_type = types.get(c.source)
        is_text = isinstance(bronze_type, StringType)
        cleaned = clean(c, _text_of(c, types))
        if c.type:
            # an aware timestamp's text is rendered, and parsed back, in the session zone (UTC, job.session); a
            # naive one's text is its wall clock, which `cast` reads correctly only under a UTC session
            stated_offset = {TimestampType: F.lit(True), TimestampNTZType: F.lit(False)}.get(type(bronze_type))
            typed = cast(c, cleaned, stated_offset)
        elif is_text or bronze_type is None:
            return ColumnRead(cleaned.alias(c.name), None)
        else:
            typed = cleaned.try_cast(bronze_type.simpleString())
        failed = cleaned.isNotNull() & typed.isNull()
        return ColumnRead(typed.alias(c.name), F.when(failed, _rescue_entry(c.name, raw.cast("string"))))
    if not c.type:
        return ColumnRead(raw.alias(c.name), None)
    typed = raw.try_cast(c.type)
    failed = raw.isNotNull() & typed.isNull()
    return ColumnRead(typed.alias(c.name), F.when(failed, _rescue_entry(c.name, raw.cast("string"))))
