"""silver_glue keys form (docs/silver/design.md S13): a keys pipeline's `full` keys snapshot, landed by the real db
handler on SQLite, tombstones the missing keys of its target `scd2` table through `job.main(argv)`.

Needs pyspark 4.1.1, Java 17+ and the Iceberg runtime jar: `mise run test:spark`.
"""

from __future__ import annotations

import json
import time

import pytest
from test_silver_glue_db import DAY, TRANSACTIONS, DbLake

pytestmark = pytest.mark.spark

ACCOUNTS_DDL = 'CREATE TABLE "Accounts" ("AccountNo" TEXT PRIMARY KEY, "UpdatedAt" DATETIME NOT NULL, "Name" TEXT)'
# The target's key column, cleaned: the keys form carries it as it is
ACCOUNT_NO = {"name": "account_no", "source": "AccountNo", "trim": True, "case": "upper", "null_if": ["UNKNOWN"]}


class KeysLake(DbLake):
    """A source with an `accounts` pipeline (incremental on `UpdatedAt`) and its keys pipeline `accounts_keys`."""

    def __init__(self, spark, bucket, warehouse, tmp_path, monkeypatch, source_id):
        super().__init__(spark, bucket, warehouse, tmp_path, monkeypatch, "pyarrow", source_id)
        self.db.execute(ACCOUNTS_DDL)
        path = tmp_path / "configs" / f"{source_id}.json"
        cfg = json.loads(path.read_text())
        cursor = TRANSACTIONS["cursor"] | {"column": "UpdatedAt"}
        cfg["tables"] = [
            {"name": "accounts", "table": "Accounts", "primary_key": ["AccountNo"], "cursor": cursor},
            {"name": "accounts_keys", "table": "Accounts", "primary_key": ["AccountNo"], "columns": ["AccountNo"]},
        ]
        path.write_text(json.dumps(cfg))
        self.target = {
            "source_id": source_id,
            "table": "accounts",
            "kind": "db",
            "columns": [ACCOUNT_NO, {"name": "updated_at", "source": "UpdatedAt"}, {"name": "name", "source": "Name"}],
            "key": ["account_no"],
            "cursor": "updated_at",
        }
        self.keys = {
            "source_id": source_id,
            "table": "accounts_keys",
            "kind": "db",
            "deletes_of": "accounts",
            "columns": [ACCOUNT_NO],
            "key": ["account_no"],
        }

    def accounts(self, *rows: tuple) -> None:
        for row in rows:
            self.db.execute('INSERT INTO "Accounts" VALUES (?, ?, ?)', *row)

    def ingest(self, partition_date: str = DAY) -> dict:
        """The target's incremental run: bronze, then its silver."""
        self.land(tables=["accounts"], partition_date=partition_date)
        return self.silver(self.target, partition_date=partition_date)

    def snapshot(self, partition_date: str = DAY, land: bool = True) -> dict:
        """The keys pipeline's run: a `full` keys snapshot, then its silver."""
        if land:
            self.land(tables=["accounts_keys"], mode="full", partition_date=partition_date)
        return self.silver(self.keys, mode="full", partition_date=partition_date)

    def history(self) -> list[tuple]:
        """(account_no, name, _valid_from, _valid_to, _is_deleted, _bronze_load_id), by key then _valid_from."""
        t = self.spark.table(self.name("accounts"))
        cols = ["account_no", "name", "_valid_from", "_valid_to", "_is_deleted", "_bronze_load_id"]
        return [tuple(r) for r in t.select(*cols).orderBy("account_no", "_valid_from").collect()]


@pytest.fixture
def lake(request, spark, iceberg_warehouse, bucket, tmp_path, monkeypatch):
    source_id = "keys_" + request.node.originalname.removeprefix("test_")[:30]
    return KeysLake(spark, bucket, iceberg_warehouse, tmp_path, monkeypatch, source_id)


def test_a_live_key_missing_from_the_keys_snapshot_gets_a_tombstone_dated_by_its_landing(lake):
    lake.accounts(("A1", "2026-11-20 08:00:00", "Ann"), ("A2", "2026-11-20 09:00:00", "Ben"))
    lake.ingest()
    lake.db.execute('DELETE FROM "Accounts" WHERE "AccountNo" = ?', "A2")  # a hard delete: nothing records it

    before = time.time()
    landed = lake.land(tables=["accounts_keys"], mode="full")
    after = time.time()
    summary = lake.snapshot(land=False)

    assert summary["table"] == lake.name("accounts")
    a1, a2_live, a2_gone = lake.history()
    assert a1[0] == "A1" and a1[3] is None and a1[4] is False
    assert a2_live[:2] == ("A2", "Ben") and a2_live[4] is False
    assert a2_gone[:2] == ("A2", "Ben") and a2_gone[3] is None and a2_gone[4] is True  # a copy of its last version
    assert before <= a2_gone[2].timestamp() <= after and a2_live[3] == a2_gone[2]  # dated by the snapshot's landing
    assert a2_gone[5] == landed["load_ids"][-1]  # carrying the snapshot's last load id
