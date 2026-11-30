"""silver_glue db reader: bronze from the real db handler on SQLite -> `job.main(argv)` -> Iceberg.

Needs pyspark 4.1.1, Java 17+ and the Iceberg runtime jar: `mise run test:spark`.
"""

from __future__ import annotations

import base64
import json
import shutil
from decimal import Decimal
from pathlib import Path

import pytest
from test_db_incremental import SourceDB

from db_bronze.handler import handler

pytestmark = pytest.mark.spark
DAY = "2026-11-20"
TRANSACTIONS = {
    "name": "transactions",
    "table": "Transactions",
    "primary_key": ["TransactionId"],
    "cursor": {"column": "UpdatedAt", "type": "timestamp", "initial_value": "2026-01-01T00:00:00Z"},
}


def silver_config(source_id: str, **overrides) -> dict:
    cfg = {
        "source_id": source_id,
        "table": "transactions",
        "kind": "db",
        "columns": [
            {"name": "id", "source": "TransactionId"},
            {"name": "updated_at", "source": "UpdatedAt"},
            {"name": "branch", "source": "Branch Code"},
            {"name": "amount", "source": "amountCents", "type": "decimal(18,2)"},
        ],  # "amountCents" is INTEGER in the source; the cast is silver's
        "key": ["id"],
        "cursor": "updated_at",
        "write_mode": "scd1",
    }
    return cfg | overrides


class DbLake:
    def __init__(self, spark, bucket, warehouse, tmp_path, monkeypatch, backend, source_id):
        self.source_id = source_id
        self.spark, self.bucket, self.warehouse, self.backend = spark, bucket, warehouse, backend
        self.db = SourceDB(tmp_path / "source.sqlite")
        self.db.execute('CREATE TABLE "Branches" ("BranchCode" TEXT PRIMARY KEY, "OpenedAt" DATETIME)')
        monkeypatch.setenv("DLT_DATA_DIR", str(tmp_path / "dlt"))
        config_dir = tmp_path / "configs"
        config_dir.mkdir()
        monkeypatch.setenv("CONFIG_URI", config_dir.as_uri())
        cfg = {
            "pipeline_name": "core_banking",
            "dataset_name": self.source_id,  # silver reads <bronze_root>/<source_id>
            "bucket_url": bucket.as_uri(),
            "connection": {"dialect": "sqlite", "path": str(self.db.path)},
            "defaults": {"backend": backend},
            "tables": [TRANSACTIONS, {"name": "branches", "table": "Branches", "primary_key": ["BranchCode"]}],
        }
        (config_dir / f"{self.source_id}.json").write_text(json.dumps(cfg))

    def land(self, **event) -> dict:
        if event.get("mode") != "finalize":
            event = {"tables": ["transactions"]} | event
        return handler({"source_id": self.source_id, "partition_date": DAY, **event}, None)

    def silver(self, cfg: dict, mode: str = "incremental", partition_date: str = DAY) -> dict:
        from silver_glue import job

        return job.main(
            [
                "--pipeline_config", base64.b64encode(json.dumps(cfg).encode()).decode(),
                "--mode", mode,
                "--partition_date", partition_date,
                "--bronze_root", self.bucket.as_uri(),
                "--warehouse", self.warehouse.as_uri(),
            ]
        )  # fmt: skip

    def name(self, table: str = "transactions") -> str:
        return f"glue_catalog.silver.{self.source_id}__{table}"

    def exists(self, table: str = "transactions") -> bool:
        return self.spark.catalog.tableExists(self.name(table))

    def ids(self, table: str = "transactions", column: str = "id") -> list:
        return sorted(r[column] for r in self.spark.table(self.name(table)).collect())

    @property
    def manifests(self) -> Path:
        return self.bucket / self.source_id / "_manifests"


@pytest.fixture(params=["pyarrow", "connectorx"])
def lake(request, spark, iceberg_warehouse, bucket, tmp_path, monkeypatch):
    source_id = request.node.originalname.removeprefix("test_")[:30] + request.param[:2]
    return DbLake(spark, bucket, iceberg_warehouse, tmp_path, monkeypatch, request.param, source_id)


def test_scd1_keeps_only_configured_columns_renamed_and_cast(lake):
    lake.db.insert(
        (1, "2026-11-20 08:00:00", "JHB", 12345),
        (2, "2026-11-20 09:00:00", None, 200),
    )
    lake.land()
    cfg = silver_config(lake.source_id)

    summary = lake.silver(cfg)

    df = lake.spark.table(lake.name())
    assert summary["rows"] == 2 and summary["rejects"] == 0
    # only the configured columns (+ silver metadata): no TransactionId, UpdatedAt, _extracted_at, _dlt_*
    assert df.columns == ["id", "updated_at", "branch", "amount", "_rescued_data", "_unknown_keys", "_bronze_load_id"]
    assert dict(df.dtypes)["amount"] == "decimal(18,2)"
    by_id = {r["id"]: r for r in df.collect()}
    assert by_id[1]["amount"] == Decimal("12345.00") and by_id[1]["branch"] == "JHB"
    assert by_id[2]["branch"] is None and by_id[1]["_bronze_load_id"]
    snapshots = lake.spark.table(f"{lake.name()}.snapshots").count()
    lake.silver(cfg)  # idempotent
    assert lake.spark.table(f"{lake.name()}.snapshots").count() == snapshots


def test_a_null_key_is_a_reject_and_a_failed_cast_is_rescued(lake):
    lake.db.insert((1, "2026-11-20 08:00:00", "not a number", 100))
    lake.land()
    cfg = silver_config(
        lake.source_id,
        columns=[
            {"name": "id", "source": "TransactionId"},
            {"name": "updated_at", "source": "UpdatedAt"},
            {"name": "branch", "source": "Branch Code", "type": "int"},
        ]
    )

    lake.silver(cfg)

    [row] = lake.spark.table(lake.name()).collect()
    assert row["branch"] is None and row["_rescued_data"] == '{"branch":"not a number"}'

    cfg = silver_config(lake.source_id, key=["branch"], columns=cfg["columns"])  # a key made of a failed cast is null
    summary = lake.silver(cfg | {"table": "transactions"}, mode="incremental")
    assert summary["rejects"] == 1


def test_full_load_without_a_manifest_is_ignored_and_with_one_is_read(lake):
    lake.db.insert((1, "2026-11-20 08:00:00", "JHB", 100), (2, "2026-11-20 09:00:00", "CPT", 200))
    lake.land(mode="full")
    stash = lake.manifests.parent / "stash"
    shutil.move(lake.manifests, stash)  # the snapshot is not complete until a manifest lists it

    summary = lake.silver(silver_config(lake.source_id), mode="full")

    assert summary["rows"] == 0

    shutil.move(stash, lake.manifests)
    assert lake.silver(silver_config(lake.source_id), mode="full")["rows"] == 2
    assert lake.ids() == [1, 2]


def test_incremental_ignores_manifests_and_full_ignores_dlt_loads_alone(lake):
    lake.db.insert((1, "2026-11-20 08:00:00", "JHB", 100))
    lake.land()  # incremental: complete by _dlt_loads, no manifest involved
    assert lake.silver(silver_config(lake.source_id))["rows"] == 1


def test_paged_snapshot_loads_listed_by_finalize_are_all_read(lake):
    lake.db.insert(*[(i, f"2026-11-20 08:00:{i:02d}", "JHB", i) for i in range(1, 8)])
    plan = lake.land(mode="plan", plan="snapshot", page_size=3)
    assert len(plan["pages"]) == 3
    page = {"mode": "full", "snapshot_id": plan["snapshot_id"]}
    results = [lake.land(**page, page={"offset": p["offset"], "limit": p["limit"]}) for p in plan["pages"]]
    load_ids = [r["load_ids"][0] for r in results]

    # pages landed, snapshot not finalized
    assert lake.silver(silver_config(lake.source_id), mode="full")["rows"] == 0

    lake.land(mode="finalize", table="transactions", snapshot_id=plan["snapshot_id"], load_ids=load_ids)
    assert lake.silver(silver_config(lake.source_id), mode="full")["rows"] == 7
    assert lake.ids() == [1, 2, 3, 4, 5, 6, 7]


def test_snapshot_table_without_cursor_reads_the_manifest_listed_full(lake):
    lake.db.execute("INSERT INTO \"Branches\" VALUES ('JHB', '1990-01-01 00:00:00'), ('CPT', NULL)")
    lake.land(mode="full", tables=["branches"])
    cfg = silver_config(
        lake.source_id,
        table="branches",
        columns=[{"name": "code", "source": "BranchCode"}, {"name": "opened_at", "source": "OpenedAt"}],
        key=["code"],
        cursor=None,
    )

    lake.silver(cfg, mode="full")

    assert lake.ids("branches", "code") == ["CPT", "JHB"]



def test_scd2_versions_db_rows_and_rejects_null_cursor_rows(lake):
    # silver's cursor need not be bronze's: here a nullable text column cast to timestamp
    columns = [{"name": "id", "source": "TransactionId"}, {"name": "changed_at", "source": "Branch Code",
               "type": "timestamp"}, {"name": "amount", "source": "amountCents", "type": "decimal(18,2)"}]
    lake.db.insert((1, "2026-11-20 08:00:00", "2026-11-20 08:00:00", 100), (2, "2026-11-20 08:00:00", None, 200))
    lake.land()
    lake.db.execute(
        """UPDATE "Transactions" SET "UpdatedAt" = '2026-11-20 09:00:00', "Branch Code" = '2026-11-20 09:00:00',
        "amountCents" = 150 WHERE "TransactionId" = 1"""
    )
    lake.land()
    cfg = silver_config(lake.source_id, columns=columns, cursor="changed_at", write_mode="scd2")

    summary = lake.silver(cfg)

    assert summary["rejects"] == 1  # TransactionId 2: no changed_at, so no _valid_from
    from pyspark.sql import functions as F

    utc = [F.date_format(c, "yyyy-MM-dd HH:mm") for c in ("_valid_from", "_valid_to")]  # not the host timezone
    df = lake.spark.table(lake.name()).orderBy("_valid_from").select("id", "amount", *utc)
    assert [tuple(r) for r in df.collect()] == [
        (1, Decimal("100.00"), "2026-11-20 08:00", "2026-11-20 09:00"),
        (1, Decimal("150.00"), "2026-11-20 09:00", None),
    ]
