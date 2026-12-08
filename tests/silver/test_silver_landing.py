"""The landing writer (`bronze.common.landing`) and `bronze:check`: land without dlt, read with silver.

Bronze landed by the writer is read by `silver.job.main` like the standard functions' bronze, and the
checker reports the loads and ignored files silver actually read or skipped (docs/bronze-contract.md).
The Spark tests need pyspark 4.1.1, Java 17+ and the Iceberg runtime jar: `mise run test:spark`.
"""

from __future__ import annotations

import base64
import json
from datetime import UTC, datetime

import pyarrow as pa
import pytest

from bronze.api.envelope import RECORD_SCHEMA
from bronze.common import landing

DAY = "2026-11-20"
SPARK = pytest.mark.spark


def api_rows(*ids: str, updated: str = "2026-11-20T08:00:00Z") -> pa.Table:
    """api bronze rows: one per record, the record's JSON text verbatim in `payload`."""
    fetched = datetime(2026, 11, 20, 9, tzinfo=UTC)
    rows = [
        {
            "endpoint": "/events",
            "url": "https://api.example.com/events",
            "status": 200,
            "content_type": "application/json",
            "fetched_at": fetched,
            "page_seq": 1,
            "record_index": i,
            "record_id": rid,
            "payload": f'{{"id": "{rid}", "updatedAt": "{updated}"}}',
            "payload_raw": None,
            "error": None,
            "updated_at_utc": datetime.fromisoformat(updated),
        }
        for i, rid in enumerate(ids)
    ]
    return pa.Table.from_pylist(rows, schema=RECORD_SCHEMA)


API_SILVER = {
    "table": "events",
    "kind": "api",
    "columns": [
        {"name": "id", "path": "$.id", "type": "string"},
        {"name": "updated_at", "path": "$.updatedAt", "type": "timestamp"},
    ],
    "key": ["id"],
    "cursor": "updated_at",
    "write_mode": "scd1",
}


class Silver:
    def __init__(self, spark, bucket, warehouse, source_id):
        self.spark, self.bucket, self.warehouse, self.source_id = spark, bucket, warehouse, source_id

    @property
    def root(self) -> str:
        return self.bucket.as_uri()

    def run(self, cfg: dict, mode: str = "incremental") -> dict:
        from silver import job

        cfg = {"source_id": self.source_id, **cfg}
        return job.main(
            [
                "--pipeline_config", base64.b64encode(json.dumps(cfg).encode()).decode(),
                "--mode", mode,
                "--partition_date", DAY,
                "--bronze_root", self.root,
                "--warehouse", self.warehouse.as_uri(),
            ]
        )  # fmt: skip

    def ids(self, table: str) -> list:
        return sorted(r["id"] for r in self.spark.table(f"glue_catalog.silver.{self.source_id}__{table}").collect())


@pytest.fixture
def silver(request, spark, iceberg_warehouse, bucket):
    return Silver(spark, bucket, iceberg_warehouse, request.node.name.removeprefix("test_")[:40].lower())


@SPARK
def test_api_rows_landed_by_the_writer_are_read_by_silver(silver):
    landing.land(silver.root, silver.source_id, "events", api_rows("EV-1", "EV-2"), kind="api", mode="incremental",
                 partition_date=DAY)  # fmt: skip
    landing.land(silver.root, silver.source_id, "events", [api_rows("EV-3"), api_rows("EV-4")], kind="api",
                 mode="incremental", partition_date=DAY)  # fmt: skip

    summary = silver.run(API_SILVER)

    assert summary["rows"] == 4
    assert silver.ids("events") == ["EV-1", "EV-2", "EV-3", "EV-4"]


def db_rows(*ids: int) -> pa.Table:
    """db bronze rows: source column names and types, plus `_extracted_at`; naive timestamps stay naive."""
    extracted = datetime(2026, 11, 20, 9, tzinfo=UTC)
    return pa.table(
        {
            "TransactionId": pa.array(ids, pa.int64()),
            "UpdatedAt": pa.array([datetime(2026, 11, 20, 8, 0, i) for i in ids], pa.timestamp("us")),
            "_extracted_at": pa.array([extracted] * len(ids), pa.timestamp("us", tz="UTC")),
        }
    )


DB_SILVER = {
    "table": "transactions",
    "kind": "db",
    "columns": [{"name": "id", "source": "TransactionId"}, {"name": "updated_at", "source": "UpdatedAt"}],
    "key": ["id"],
    "cursor": "updated_at",
    "write_mode": "scd1",
}


def failing(*tables: pa.Table):
    """The rows of a load whose source fails after its first file: the load never completes."""
    yield from tables
    raise ConnectionError("source went away")


def land_db(silver: Silver, data, mode: str = "incremental") -> landing.Landed:
    return landing.land(silver.root, silver.source_id, "transactions", data, kind="db", mode=mode, partition_date=DAY)


@SPARK
def test_db_incremental_rows_are_read_and_a_failed_load_is_skipped(silver, bucket):
    land_db(silver, db_rows(1, 2))
    with pytest.raises(ConnectionError):
        land_db(silver, failing(db_rows(3)))  # its file lands, its _dlt_loads entry never does
    assert len(list((bucket / silver.source_id / "transactions").rglob("*.parquet"))) == 2

    assert silver.run(DB_SILVER)["rows"] == 2
    assert silver.ids("transactions") == [1, 2]


@SPARK
def test_db_full_load_is_read_through_its_manifest_and_skipped_without_one(silver, bucket):
    landed = land_db(silver, [db_rows(1, 2), db_rows(3)], mode="full")
    assert landed.manifest is not None
    manifests = bucket / silver.source_id / "_manifests"
    stash = bucket / "stash"
    manifests.rename(stash)  # completed by _dlt_loads, but no manifest lists it: an incomplete snapshot

    assert silver.run(DB_SILVER, mode="full")["rows"] == 0

    stash.rename(manifests)
    assert silver.run(DB_SILVER, mode="full")["rows"] == 3
    assert silver.ids("transactions") == [1, 2, 3]
