"""silver_glue keys form (docs/silver/design.md S13): a keys pipeline's `full` keys snapshot, landed by the real db
handler on SQLite, tombstones the missing keys of its target `scd2` table through `job.main(argv)`.

Needs pyspark 4.1.1, Java 17+ and the Iceberg runtime jar: `mise run test:spark`.
"""

from __future__ import annotations

import json
import time

import pytest
from test_silver_glue_db import DAY, TRANSACTIONS, DbLake

from silver.config import ConfigError

pytestmark = pytest.mark.spark
DAY2 = "2026-11-21"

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

    def snapshots(self, table: str) -> int:
        """The table's Iceberg snapshot count: a run that changes nothing commits nothing."""
        return self.spark.table(f"{self.name(table)}.snapshots").count()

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


def test_a_key_the_target_never_held_and_a_null_key_are_ignored_and_no_table_of_its_own_is_created(lake):
    lake.accounts(("A1", "2026-11-20 08:00:00", "Ann"))
    lake.ingest()
    before = lake.history()
    # A9 landed after the target's run; "unknown" is a null key once cleaned (trim, upper, null_if)
    lake.accounts(("A9", "2026-11-20 10:00:00", "Zed"), (" unknown", "2026-11-20 10:00:00", "?"))

    summary = lake.snapshot()

    assert lake.history() == before
    assert (summary["rows"], summary["null_keys"]) == (0, 1)
    tables = {r.tableName for r in lake.spark.sql("SHOW TABLES IN glue_catalog.silver").collect()}
    assert not {t for t in tables if t.startswith(lake.source_id) and t != f"{lake.source_id}__accounts"}


def test_a_tombstoned_key_back_in_a_keys_snapshot_is_not_revived(lake):
    lake.accounts(("A1", "2026-11-20 08:00:00", "Ann"), ("A2", "2026-11-20 09:00:00", "Ben"))
    lake.ingest()
    lake.db.execute('DELETE FROM "Accounts" WHERE "AccountNo" = ?', "A2")
    lake.snapshot()
    tombstoned, snapshots = lake.history(), lake.snapshots("accounts")
    # recreated with its old cursor value: the target's incremental run never sees it again (documented edge case)
    lake.accounts(("A2", "2026-11-20 09:00:00", "Ben"))

    lake.snapshot(DAY2)
    lake.ingest(DAY2)

    assert lake.history() == tombstoned and lake.snapshots("accounts") == snapshots
    assert lake.history()[-1][:1] + lake.history()[-1][3:5] == ("A2", None, True)  # stays deleted


def test_the_targets_snapshot_guard_fails_a_truncated_or_empty_keys_snapshot(lake):
    from silver.scd2 import SnapshotGuardError

    lake.accounts(*[(f"A{i}", "2026-11-20 08:00:00", "Ann") for i in range(1, 5)])
    lake.ingest()
    before, snapshots = lake.history(), lake.snapshots("accounts")

    lake.db.execute("""DELETE FROM "Accounts" WHERE "AccountNo" <> 'A1'""")  # 1 key of 4 < 0.5 x 4
    with pytest.raises(SnapshotGuardError, match="snapshot_guard"):
        lake.snapshot()
    lake.db.execute('DELETE FROM "Accounts"')
    with pytest.raises(SnapshotGuardError, match="snapshot_guard"):
        lake.snapshot(DAY2)

    assert lake.history() == before and lake.snapshots("accounts") == snapshots


def test_rerunning_an_old_keys_snapshot_date_changes_nothing(lake):
    lake.accounts(*[(f"A{i}", "2026-11-20 08:00:00", "Ann") for i in range(1, 4)])
    lake.ingest()
    lake.db.execute('DELETE FROM "Accounts" WHERE "AccountNo" = ?', "A3")
    lake.snapshot()  # A3 is tombstoned
    # A4 lands after that snapshot, with a cursor earlier than its landing: live now, absent from the old snapshot
    lake.accounts(("A4", "2026-11-21 08:00:00", "Dee"))
    lake.ingest(DAY2)
    before, snapshots = lake.history(), lake.snapshots("accounts")
    assert [(r[0], r[4]) for r in before if r[3] is None] == [("A1", False), ("A2", False), ("A3", True), ("A4", False)]

    lake.snapshot(land=False)  # re-run the old date

    assert lake.history() == before and lake.snapshots("accounts") == snapshots


def test_the_targets_key_cleaning_makes_a_differently_written_key_compare_equal(lake):
    lake.accounts(("A1", "2026-11-20 08:00:00", "Ann"), ("B2", "2026-11-20 08:00:00", "Ben"))
    lake.ingest()
    before = lake.history()
    lake.db.execute("""UPDATE "Accounts" SET "AccountNo" = ' a1 ' WHERE "AccountNo" = 'A1'""")

    lake.snapshot()  # " a1 " is "A1" once trimmed and upper-cased, as in the target

    assert lake.history() == before


def test_a_keys_snapshot_runs_only_in_full_mode(lake):
    for mode in ("incremental", "backfill"):
        with pytest.raises(ConfigError, match="--mode must be full"):
            lake.silver(lake.keys, mode=mode)
