"""The landing writer (`bronze.common.landing`) and `bronze:check`: land without dlt, read with silver.

Bronze landed by the writer is read by `silver.job.main` like the standard functions' bronze, and the
checker reports the loads and ignored files silver actually read or skipped (docs/bronze-contract.md).
The Spark tests need pyspark 4.1.1, Java 17+ and the Iceberg runtime jar: `mise run test:spark`.
"""

from __future__ import annotations

import base64
import json
import os
import subprocess
from datetime import UTC, datetime
from pathlib import Path

import pyarrow as pa
import pytest

from bronze.api.envelope import RECORD_SCHEMA
from bronze.common import check, landing

ROOT = Path(__file__).resolve().parents[2]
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

    def check(self, table: str, mode: str = "incremental") -> check.Report:
        kind = "db" if table == "transactions" else "api"
        return check.check(self.root, self.source_id, table, DAY, mode, kind=kind)

    def agrees(self, table: str, mode: str, summary: dict) -> check.Report:
        """bronze:check reports what silver read: the same row count and the loads silver's rows came from."""
        report = self.check(table, mode)
        assert report.rows == summary["rows"]
        name = f"glue_catalog.silver.{self.source_id}__{table}"
        read = {r[0] for r in self.spark.table(name).select("_bronze_load_id").distinct().collect()}
        assert set(report.loads) == read
        return report

    def ids(self, table: str) -> list:
        return sorted(r["id"] for r in self.spark.table(f"glue_catalog.silver.{self.source_id}__{table}").collect())


@pytest.fixture
def silver(request, spark, iceberg_warehouse, bucket):
    return Silver(spark, bucket, iceberg_warehouse, request.node.name.removeprefix("test_")[:40].lower())


@SPARK
def test_api_rows_landed_by_the_writer_are_read_by_silver(silver, bucket):
    landing.land(silver.root, silver.source_id, "events", api_rows("EV-1", "EV-2"), kind="api", mode="incremental",
                 partition_date=DAY)  # fmt: skip
    landing.land(silver.root, silver.source_id, "events", [api_rows("EV-3"), api_rows("EV-4")], kind="api",
                 mode="incremental", partition_date=DAY)  # fmt: skip
    folder = next((bucket / silver.source_id / "events").rglob("mode=incremental"))
    (folder / "notes.parquet").write_bytes((next(folder.glob("*.parquet"))).read_bytes())  # not a data file name

    summary = silver.run(API_SILVER)

    assert summary["rows"] == 4
    assert silver.ids("events") == ["EV-1", "EV-2", "EV-3", "EV-4"]
    report = silver.agrees("events", "incremental", summary)
    assert len(report.loads) == 2 and len(report.files) == 3
    assert [(i.file.rsplit("/", 1)[1], i.reason) for i in report.ignored] == [("notes.parquet", check.BAD_NAME)]
    assert [name for name, _ in report.columns] == RECORD_SCHEMA.names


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

    summary = silver.run(DB_SILVER)

    assert summary["rows"] == 2
    assert silver.ids("transactions") == [1, 2]
    report = silver.agrees("transactions", "incremental", summary)
    assert [i.reason for i in report.ignored] == [check.NO_ENTRY]
    assert report.columns == [
        ("TransactionId", "int64"), ("UpdatedAt", "timestamp[us]"), ("_extracted_at", "timestamp[us, tz=UTC]")
    ]


@SPARK
def test_db_full_load_is_read_through_its_manifest_and_skipped_without_one(silver, bucket):
    landed = land_db(silver, [db_rows(1, 2), db_rows(3)], mode="full")
    assert landed.manifest is not None
    manifests = bucket / silver.source_id / "_manifests"
    stash = bucket / "stash"
    manifests.rename(stash)  # completed by _dlt_loads, but no manifest lists it: an incomplete snapshot

    assert silver.run(DB_SILVER, mode="full")["rows"] == 0
    report = silver.check("transactions", "full")
    assert (report.loads, report.rows) == ([], 0)
    assert [i.reason for i in report.ignored] == [check.NO_MANIFEST] * 2

    stash.rename(manifests)
    summary = silver.run(DB_SILVER, mode="full")
    assert summary["rows"] == 3
    assert silver.ids("transactions") == [1, 2, 3]
    assert silver.agrees("transactions", "full", summary).loads == [landed.load_id]


@SPARK
def test_check_agrees_with_silver_on_bronze_from_the_standard_db_function(spark, iceberg_warehouse, bucket, tmp_path,
                                                                          monkeypatch):  # fmt: skip
    monkeypatch.syspath_prepend(str(ROOT / "tests" / "db"))  # test_silver_glue_db imports test_db_incremental
    from test_silver_glue_db import DbLake, silver_config

    lake = DbLake(spark, bucket, iceberg_warehouse, tmp_path, monkeypatch, "pyarrow", "check_standard_db")
    root, source = bucket.as_uri(), lake.source_id
    lake.db.insert((1, "2026-11-20 08:00:00", "JHB", 100), (2, "2026-11-20 09:00:00", "CPT", 200))
    first = lake.land()["load_ids"]
    lake.db.insert((3, "2026-11-20 10:00:00", "DBN", 300))
    second = lake.land()["load_ids"]
    lake.land(mode="full")
    lake.manifests.rename(tmp_path / "stash")  # the snapshot is incomplete until a manifest lists it

    incremental = check.check(root, source, "transactions", DAY, "incremental", kind="db")
    assert incremental.loads == sorted(first + second, key=float) and incremental.ignored == []
    assert ("TransactionId", "int64") in incremental.columns and incremental.columns[-1][0] == "_extracted_at"
    summary = lake.silver(silver_config(source))
    assert summary["rows"] == incremental.rows == 3
    read = {r[0] for r in spark.table(lake.name()).select("_bronze_load_id").distinct().collect()}
    assert read == set(incremental.loads)

    full = check.check(root, source, "transactions", DAY, "full", kind="db")
    assert (full.loads, full.rows) == ([], 0) and {i.reason for i in full.ignored} == {check.NO_MANIFEST}
    assert lake.silver(silver_config(source, table="transactions"), mode="full")["rows"] == 0


def test_bronze_check_task_reports_loads_and_ignored_files(bucket):
    """`mise run bronze:check` on writer output, no Spark: an api incremental load and one that failed midway."""
    root = bucket.as_uri()
    good = landing.land(root, "crm", "events", api_rows("EV-1", "EV-2"), kind="api", mode="incremental",
                        partition_date=DAY)  # fmt: skip
    with pytest.raises(ConnectionError):
        landing.land(root, "crm", "events", failing(api_rows("EV-3")), kind="api", mode="incremental",
                     partition_date=DAY)  # fmt: skip

    def task(*args: str) -> subprocess.CompletedProcess:
        env = {**os.environ, "MISE_PROJECT_ROOT": str(ROOT)}
        cmd = ["mise", "run", "bronze:check", root, "crm", "events", DAY, *args]
        return subprocess.run(cmd, cwd=ROOT, env=env, capture_output=True, text=True)

    r = task("incremental", "--kind", "api", "--json")
    assert r.returncode == 0, r.stderr
    report = json.loads(r.stdout)
    assert report["loads"] == [good.load_id] and report["rows"] == 2
    assert [i["reason"] for i in report["ignored"]] == [check.NO_ENTRY]

    text = task("incremental", "--kind", "api")
    assert text.returncode == 0, text.stderr
    assert good.load_id in text.stdout and check.NO_ENTRY in text.stdout and "rows silver reads: 2" in text.stdout

    assert "no folder" in task("backfill", "--kind", "api").stdout


def test_a_db_snapshot_of_several_loads_counts_once_its_manifest_lists_them_all(bucket):
    root = bucket.as_uri()

    def page(*ids: int) -> landing.Landed:
        return landing.land(root, "core", "transactions", db_rows(*ids), kind="db", mode="full", partition_date=DAY,
                            manifest=False)  # fmt: skip

    pages = [page(1, 2), page(3)]
    before = check.check(root, "core", "transactions", DAY, "full", kind="db")
    assert before.loads == [] and [i.reason for i in before.ignored] == [check.NO_MANIFEST] * 2

    landing.write_manifest(root, "core", "transactions", landing.new_snapshot_id(datetime.now(UTC)),
                           [p.load_id for p in pages])  # fmt: skip

    after = check.check(root, "core", "transactions", DAY, "full", kind="db")
    assert after.loads == [p.load_id for p in pages] and after.rows == 3 and after.ignored == []
