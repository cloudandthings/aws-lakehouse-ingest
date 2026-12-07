"""silver_glue end to end: bronze from the real api handler -> `job.main(argv)` -> Iceberg tables.

Needs pyspark 4.1.1, Java 17+ and the Iceberg runtime jar: `mise run test:spark`.
"""

from __future__ import annotations

import base64
import json
from decimal import Decimal

import pyarrow.parquet as pq
import pytest
from conftest import make_config

from bronze.api.handler import handler

pytestmark = pytest.mark.spark
DAY = "2026-11-20"


def rec(i, ts, amount='"10.00"', extra=""):
    return (
        f'{{"id": "EV-{i}", "updatedAt": "{ts}", "status": "open", '
        f'"detail": {{"amount": {{"value": {amount}, "currency": "ZAR"}}}}{extra}}}'
    ).encode()


def body(*records: bytes) -> bytes:
    return b'{"data": [' + b", ".join(records) + b'], "pagination": {"next": null}}'


def silver_config(source_id: str, **overrides) -> dict:
    cfg = {
        "source_id": source_id,
        "table": "events_raw",
        "kind": "api",
        "columns": [
            {"name": "id", "path": "$.id", "type": "string"},
            {"name": "status", "path": "$.status", "type": "string"},
            {"name": "amount", "path": "$.detail.amount.value", "type": "decimal(18,2)"},
            {"name": "currency", "path": "$.detail.amount.currency", "type": "string"},
            {"name": "updated_at", "path": "$.updatedAt", "type": "timestamp"},
        ],
        "key": ["id"],
        "cursor": "updated_at",
        "write_mode": "scd1",
    }
    return cfg | overrides


class Lake:
    """A bronze bucket fed by the api handler, and the silver job run against it."""

    def __init__(self, spark, bucket, warehouse, api, tmp_path, monkeypatch, source_id):
        self.spark, self.bucket, self.warehouse, self.api = spark, bucket, warehouse, api
        self.source_id = source_id
        monkeypatch.setenv("DLT_DATA_DIR", str(tmp_path / "dlt"))

    def land(self, *records: bytes, partition_date: str = DAY, **event) -> dict:
        self.api.override[1] = body(*records)
        cfg = make_config(self.bucket, self.api.base_url, dataset_name=self.source_id)
        return handler({"config": cfg, "partition_date": partition_date, **event}, None)

    def silver(self, cfg: dict, mode: str = "incremental", partition_date: str = DAY) -> dict:
        from silver import job

        return job.main(
            [
                "--JOB_NAME", "silver",  # Glue adds its own arguments; they are ignored
                "--pipeline_config", base64.b64encode(json.dumps(cfg).encode()).decode(),
                "--mode", mode,
                "--partition_date", partition_date,
                "--bronze_root", self.bucket.as_uri(),
                "--warehouse", self.warehouse.as_uri(),
            ]
        )  # fmt: skip

    @property
    def name(self) -> str:
        return f"glue_catalog.silver.{self.source_id}__events_raw"

    def rows(self) -> dict[str, dict]:
        from pyspark.sql import functions as F

        # collect() renders timestamps in the host timezone; compare in UTC inside Spark
        utc = F.date_format("updated_at", "yyyy-MM-dd'T'HH:mm:ssXXX").alias("updated_at")
        df = self.spark.table(self.name)
        return {r["id"]: r.asDict() for r in df.select(*[c for c in df.columns if c != "updated_at"], utc).collect()}

    def snapshots(self) -> int:
        return self.spark.table(f"{self.name}.snapshots").count()

    def exists(self) -> bool:
        return self.spark.catalog.tableExists(self.name)


@pytest.fixture
def lake(request, spark, iceberg_warehouse, bucket, api, tmp_path, monkeypatch):
    source_id = request.node.name.removeprefix("test_")[:40].lower()
    return Lake(spark, bucket, iceberg_warehouse, api, tmp_path, monkeypatch, source_id)


def test_scd1_bronze_api_to_typed_iceberg_and_rerun_changes_nothing(lake):
    lake.land(
        rec(1, "2026-11-20T10:00:00+02:00"),  # good, offset
        rec(2, "2026-11-20T09:00:00Z", amount='"not money"'),  # cast fails -> rescued
        rec(3, "2026-11-20T11:30:00+02:00", extra=', "newField": {"x": 1}'),  # unknown key
        rec(4, "2026-11-20T09:45:00Z", amount="NaN"),  # Spark can't parse NaN: not in silver
        b'{"id": "EV-5"}',  # bronze error (no cursor): not in silver
    )
    lake.land(rec(1, "2026-11-21T10:00:00Z", amount='"20.00"'))  # newer version of EV-1, same run date
    cfg = silver_config(lake.source_id)

    summary = lake.silver(cfg)

    assert summary["rejects"] == 2  # EV-4 (NaN) and EV-5 (bronze error) cannot reach silver
    types = dict(lake.spark.table(lake.name).dtypes)
    assert {k: types[k] for k in ("id", "status", "amount", "currency", "updated_at")} == {
        "id": "string",
        "status": "string",
        "amount": "decimal(18,2)",
        "currency": "string",
        "updated_at": "timestamp",
    }
    props = {r["key"]: r["value"] for r in lake.spark.sql(f"SHOW TBLPROPERTIES {lake.name}").collect()}
    assert props["format-version"] == "2" and int(props["commit.retry.num-retries"]) >= 10

    rows = lake.rows()
    assert set(rows) == {"EV-1", "EV-2", "EV-3"}
    assert rows["EV-1"]["amount"] == Decimal("20.00") and rows["EV-1"]["updated_at"] == "2026-11-21T10:00:00Z"
    assert rows["EV-1"]["_rescued_data"] is None and rows["EV-1"]["_unknown_keys"] is None
    assert rows["EV-1"]["_bronze_load_id"]
    assert rows["EV-2"]["amount"] is None and rows["EV-2"]["_rescued_data"] == '{"amount":"\\"not money\\""}'
    assert rows["EV-3"]["_unknown_keys"] == ["newField"] and rows["EV-3"]["updated_at"] == "2026-11-20T09:30:00Z"

    snapshots = lake.snapshots()
    lake.silver(cfg)  # the same {table, partition_date, mode} again
    assert lake.snapshots() == snapshots and lake.rows() == rows


def test_quarantine_retention_is_recorded_for_the_maintenance_job(lake):
    lake.land(rec(1, "2026-11-20T08:00:00Z"), b'{"id": "EV-5"}')
    lake.silver(silver_config(lake.source_id, quarantine_retention_days=30))
    props = {r["key"]: r["value"] for r in lake.spark.sql(f"SHOW TBLPROPERTIES {lake.name}__quarantine").collect()}
    assert props["silver.quarantine-retention-days"] == "30"


def test_incomplete_loads_are_not_read(lake):
    lake.land(rec(1, "2026-11-20T08:00:00Z"))
    # a file of a load that never completed (in flight or failed): same folder, load id absent from _dlt_loads
    [src] = _files(lake)
    table = pq.read_table(src)
    payload = table.column("payload").to_pylist()[0].replace("EV-1", "EV-9")
    table = table.set_column(table.schema.get_field_index("payload"), "payload", [[payload]])
    pq.write_table(table, src.with_name("1999999999.123.deadbeef00.parquet"))

    lake.silver(silver_config(lake.source_id))

    assert set(lake.rows()) == {"EV-1"}


def test_missing_partition_is_nothing_to_do(lake):
    lake.land(rec(1, "2026-11-20T08:00:00Z"))
    lake.silver(silver_config(lake.source_id), partition_date="2026-11-19")
    lake.silver(silver_config(lake.source_id), mode="full")
    assert not lake.exists()


def _files(lake):
    return sorted((lake.bucket / lake.source_id / "events_raw").rglob("*.parquet"))


def test_scd1_newer_cursor_wins_across_runs(lake):
    cfg = silver_config(lake.source_id)
    day = "2026-11-21"
    lake.land(rec(1, "2026-11-21T10:00:00Z", amount='"20.00"'), rec(2, "2026-11-21T10:00:00Z"), partition_date=day)
    lake.silver(cfg, partition_date="2026-11-21")
    # a later backfill re-lands an older EV-1 and a newer EV-2
    window = {"window_start": "2026-11-01T00:00:00Z", "window_end": "2026-11-30T00:00:00Z"}
    lake.land(
        rec(1, "2026-11-20T08:00:00Z", amount='"10.00"'),
        rec(2, "2026-11-22T08:00:00Z", amount='"30.00"'),
        partition_date="2026-11-22",
        mode="backfill",
        **window,
    )
    lake.silver(cfg, mode="backfill", partition_date="2026-11-22")

    rows = lake.rows()
    assert (rows["EV-1"]["amount"], rows["EV-1"]["updated_at"]) == (Decimal("20.00"), "2026-11-21T10:00:00Z")
    assert (rows["EV-2"]["amount"], rows["EV-2"]["updated_at"]) == (Decimal("30.00"), "2026-11-22T08:00:00Z")
    assert len(rows) == 2


@pytest.mark.parametrize("write_mode", ["scd1", "scd2", "append"])
def test_smallint_and_tinyint_columns_are_int_and_survive_the_second_run(lake, write_mode):
    # Iceberg has no smallint/tinyint: the table stores int, so a strict evolve against a smallint batch
    # would fail every run after the first
    lake.source_id = f"narrow_ints_{write_mode}"  # one table per case (the default id truncates the parameter)
    columns = silver_config(lake.source_id)["columns"] + [
        {"name": "qty", "path": "$.qty", "type": "smallint"},
        {"name": "flag", "path": "$.flag", "type": "tinyint"},
    ]
    cfg = silver_config(lake.source_id, columns=columns, write_mode=write_mode)
    lake.land(rec(1, "2026-11-20T08:00:00Z", extra=', "qty": 7, "flag": 1'))
    lake.silver(cfg)
    lake.land(rec(1, "2026-11-20T09:00:00Z", extra=', "qty": 300, "flag": 0'))

    lake.silver(cfg)

    types = dict(lake.spark.table(lake.name).dtypes)
    assert (types["qty"], types["flag"]) == ("int", "int")
    latest = lake.spark.table(lake.name).orderBy("updated_at").collect()[-1]
    assert (latest["qty"], latest["flag"]) == (300, 0)


def test_append_keeps_every_version_once_and_rerun_changes_nothing(lake):
    cfg = silver_config(lake.source_id, write_mode="append")
    lake.land(rec(1, "2026-11-20T08:00:00Z"), rec(2, "2026-11-20T08:00:00Z"))
    lake.land(rec(1, "2026-11-20T09:00:00Z", amount='"20.00"'))
    lake.silver(cfg)
    # backfill overlap: re-lands EV-1@08:00 (already in silver) and brings an older EV-1@07:00
    window = {"window_start": "2026-11-01T00:00:00Z", "window_end": "2026-11-30T00:00:00Z"}
    older = rec(1, "2026-11-20T07:00:00Z", amount='"5.00"')
    lake.land(rec(1, "2026-11-20T08:00:00Z"), older, mode="backfill", **window)
    lake.silver(cfg, mode="backfill")

    df = lake.spark.table(lake.name)
    versions = sorted((r["id"], str(r["amount"])) for r in df.collect())
    assert versions == [("EV-1", "10.00"), ("EV-1", "20.00"), ("EV-1", "5.00"), ("EV-2", "10.00")]

    snapshots = lake.snapshots()
    lake.silver(cfg)
    lake.silver(cfg, mode="backfill")
    assert lake.snapshots() == snapshots and df.count() == 4


def args(cfg: dict | str, mode: str = "incremental", day: str = DAY) -> list[str]:
    config = cfg if isinstance(cfg, str) else base64.b64encode(json.dumps(cfg).encode()).decode()
    return [
        "--pipeline_config", config, "--mode", mode, "--partition_date", day,
        "--bronze_root", "file:///nowhere", "--warehouse", "file:///nowhere",
    ]  # fmt: skip


@pytest.mark.parametrize(
    ("argv", "message"),
    [
        (args("not base64!"), "not base64"),
        (args(base64.b64encode(b"{").decode()), "not valid JSON"),
        (args(silver_config("vendor", kind="file")), "kind must be one of"),
        (args(silver_config("vendor"), mode="drain"), "--mode must be one of"),
        (args(silver_config("vendor"), day="20-11-2026"), "partition_date"),
    ],
)
def test_bad_arguments_fail_before_spark(argv, message):
    pytest.importorskip("pyspark", reason="uv sync --group silver")
    from silver.config import ConfigError
    from silver.job import main

    with pytest.raises(ConfigError, match=message):
        main(argv)
