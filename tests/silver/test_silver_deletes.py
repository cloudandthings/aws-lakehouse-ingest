"""silver_glue deletes: tombstones from `full` snapshots, the snapshot guard and `soft_delete`
(docs/silver/design.md S8), api and db bronze -> `job.main(argv)` -> SCD2 history.

Needs pyspark 4.1.1, Java 17+ and the Iceberg runtime jar: `mise run test:spark`.
"""

from __future__ import annotations

import pytest
from test_silver_glue import DAY, Lake, rec
from test_silver_glue_db import DbLake
from test_silver_glue_db import silver_config as db_silver_config
from test_silver_scd2 import scd2_config, versions

pytestmark = pytest.mark.spark
DAY2 = "2026-11-21"


@pytest.fixture
def lake(request, spark, iceberg_warehouse, bucket, api, tmp_path, monkeypatch):
    source_id = ("del_" + request.node.name.removeprefix("test_")[:35].lower()).rstrip("_")
    return Lake(spark, bucket, iceberg_warehouse, api, tmp_path, monkeypatch, source_id)


@pytest.fixture(params=["pyarrow", "connectorx"])
def dblake(request, spark, iceberg_warehouse, bucket, tmp_path, monkeypatch):
    source_id = "del_" + request.node.originalname.removeprefix("test_")[:25] + request.param[:2]
    return DbLake(spark, bucket, iceberg_warehouse, tmp_path, monkeypatch, request.param, source_id)


def snapshot(lake: Lake, *records: bytes, day: str = DAY) -> dict:
    """Land a complete `full` snapshot and run silver on it."""
    lake.land(*records, partition_date=day, mode="full")
    return lake.silver(scd2_config(lake.source_id, hash_exclude=["updated_at"]), mode="full", partition_date=day)


def test_api_full_snapshot_tombstones_missing_keys_and_a_reappearing_key_gets_a_live_version(lake):
    lake.land(rec(1, "2026-11-20T08:00:00Z"), rec(2, "2026-11-20T08:00:00Z"))
    lake.silver(scd2_config(lake.source_id, hash_exclude=["updated_at"]))

    snapshot(lake, rec(1, "2026-11-20T08:00:00Z"))  # EV-2 is gone

    rows = versions(lake)
    assert [r for r in rows if r[0] == "EV-1"] == [("EV-1", "10.00", "2026-11-20T08:00Z", None, False)]
    ev2 = [r for r in rows if r[0] == "EV-2"]
    assert len(ev2) == 2 and ev2[0][3] == ev2[1][2] and ev2[0][4] is False
    assert (ev2[1][3], ev2[1][4]) == (None, True)  # the tombstone: current, deleted
    snapshots = lake.snapshots()
    snapshot(lake, rec(1, "2026-11-20T08:00:00Z"))  # re-running the snapshot changes nothing
    assert lake.snapshots() == snapshots

    snapshot(lake, rec(1, "2026-11-20T08:00:00Z"), rec(2, "2026-11-20T08:00:00Z"), day=DAY2)  # EV-2 is back
    ev2 = [r for r in versions(lake) if r[0] == "EV-2"]
    assert [(r[1], r[4]) for r in ev2] == [("10.00", False), ("10.00", True), ("10.00", False)]
    assert ev2[2][3] is None and ev2[1][3] == ev2[2][2]
    snapshots = lake.snapshots()
    snapshot(lake, rec(1, "2026-11-20T08:00:00Z"), rec(2, "2026-11-20T08:00:00Z"), day=DAY2)
    assert lake.snapshots() == snapshots


def test_rerunning_an_old_full_snapshot_compares_it_with_the_keys_live_at_its_landing_time(lake):
    # no cursor: every version is dated by landing time, so the order of the runs is the order of history
    cfg = scd2_config(lake.source_id, cursor=None, hash_exclude=["updated_at"])
    lake.land(*[rec(i, "2026-11-20T08:00:00Z") for i in (1, 2, 3)])
    lake.silver(cfg)
    lake.land(rec(1, "2026-11-20T08:00:00Z"), rec(2, "2026-11-20T08:00:00Z"), mode="full")
    lake.silver(cfg, mode="full")  # D1: EV-3 is deleted
    d2 = [rec(i, "2026-11-20T08:00:00Z") for i in (1, 2, 3, 4)]
    lake.land(*d2, partition_date=DAY2, mode="full")
    lake.silver(cfg, mode="full", partition_date=DAY2)  # D2: EV-3 is back, EV-4 is new
    before, snapshots = sorted(lake.spark.table(lake.name).collect()), lake.snapshots()
    assert [r[4] for r in versions(lake) if r[0] == "EV-3"] == [False, True, False]

    lake.silver(cfg, mode="full")  # re-run D1: EV-4 did not exist then, EV-3 was already deleted

    assert lake.snapshots() == snapshots
    assert sorted(lake.spark.table(lake.name).collect()) == before
    lake.silver(cfg, mode="full", partition_date=DAY2)  # and D2 again
    assert lake.snapshots() == snapshots


def test_rerunning_an_old_full_snapshot_ignores_a_key_landed_after_it_whose_cursor_is_earlier(lake):
    # with a cursor, versions are dated by source time: EV-3's predates the snapshot's landing time
    cfg = scd2_config(lake.source_id)
    lake.land(rec(1, "2026-11-20T08:00:00Z"), rec(2, "2026-11-20T08:00:00Z"), mode="full")
    lake.silver(cfg, mode="full")
    lake.land(rec(3, "2026-11-20T09:00:00Z"), partition_date=DAY2)  # a late arrival, after the snapshot
    lake.silver(cfg, partition_date=DAY2)
    before, snapshots = sorted(lake.spark.table(lake.name).collect()), lake.snapshots()

    lake.silver(cfg, mode="full")  # re-run D1: EV-3 had not landed when that snapshot was taken

    assert lake.snapshots() == snapshots
    assert sorted(lake.spark.table(lake.name).collect()) == before
    assert not any(r[4] for r in versions(lake))


def test_the_guard_counts_the_keys_live_at_the_snapshots_landing_time(lake):
    cfg = scd2_config(lake.source_id, cursor=None, hash_exclude=["updated_at"])
    lake.land(rec(1, "2026-11-20T08:00:00Z"), rec(2, "2026-11-20T08:00:00Z"), mode="full")
    lake.silver(cfg, mode="full")
    lake.land(*[rec(i, "2026-11-20T08:00:00Z") for i in range(1, 7)], partition_date=DAY2, mode="full")
    lake.silver(cfg, mode="full", partition_date=DAY2)
    snapshots = lake.snapshots()

    lake.silver(cfg, mode="full")  # 2 keys against the 2 live at D1, not the 6 live now

    assert lake.snapshots() == snapshots
    assert not any(r[4] for r in versions(lake))


def test_a_key_whose_snapshot_record_is_quarantined_is_not_tombstoned(lake):
    lake.land(rec(1, "2026-11-20T08:00:00Z"), rec(2, "2026-11-20T08:00:00Z"))
    lake.silver(scd2_config(lake.source_id))

    summary = snapshot(lake, rec(1, "2026-11-20T08:00:00Z"), b'{"id": "EV-2", "updatedAt": null}')

    assert summary["rejects"] == 1  # EV-2 is in the snapshot, but cannot reach silver
    ev2 = [r for r in versions(lake) if r[0] == "EV-2"]
    assert ev2 == [("EV-2", "10.00", "2026-11-20T08:00Z", None, False)]


def test_incremental_and_backfill_runs_never_tombstone(lake):
    cfg = scd2_config(lake.source_id)
    lake.land(rec(1, "2026-11-20T08:00:00Z"), rec(2, "2026-11-20T08:00:00Z"))
    lake.silver(cfg)
    lake.land(rec(1, "2026-11-20T09:00:00Z"), partition_date=DAY2)
    lake.silver(cfg, partition_date=DAY2)

    assert not any(r[4] for r in versions(lake))
    assert [r for r in versions(lake) if r[0] == "EV-2"][-1][3] is None


def test_empty_and_short_snapshots_fail_the_run_and_write_nothing(lake):
    cfg = scd2_config(lake.source_id)
    lake.land(*[rec(i, "2026-11-20T08:00:00Z") for i in range(1, 5)])
    lake.silver(cfg)
    before, snapshots = lake.spark.table(lake.name).collect(), lake.snapshots()

    lake.land(rec(1, "2026-11-20T08:00:00Z"), partition_date=DAY2, mode="full")  # 1 of 4 < 0.5 x 4
    with pytest.raises(Exception, match="snapshot_guard"):
        lake.silver(cfg, mode="full", partition_date=DAY2)

    lake.land(partition_date="2026-11-22", mode="full")  # no records
    with pytest.raises(Exception, match="snapshot_guard"):
        lake.silver(cfg, mode="full", partition_date="2026-11-22")

    assert lake.snapshots() == snapshots
    assert sorted(lake.spark.table(lake.name).collect()) == sorted(before)

    # exactly at the guard is allowed: 2 of 4
    lake.land(rec(1, "2026-11-20T08:00:00Z"), rec(2, "2026-11-20T08:00:00Z"), partition_date="2026-11-23", mode="full")
    lake.silver(cfg, mode="full", partition_date="2026-11-23")
    assert sum(r[4] for r in versions(lake)) == 2


def test_a_snapshot_the_guard_fails_quarantines_nothing(lake):
    cfg = scd2_config(lake.source_id)
    lake.land(*[rec(i, "2026-11-20T08:00:00Z") for i in range(1, 5)])
    lake.silver(cfg)

    nan = rec(9, "2026-11-20T08:00:00Z", amount="NaN")  # a reject whose key Spark cannot read
    lake.land(rec(1, "2026-11-20T08:00:00Z"), nan, partition_date=DAY2, mode="full")
    with pytest.raises(Exception, match="snapshot_guard"):
        lake.silver(cfg, mode="full", partition_date=DAY2)

    assert not lake.spark.catalog.tableExists(lake.name + "__quarantine")


def test_the_guard_is_configurable(lake):
    cfg = scd2_config(lake.source_id, snapshot_guard=0.2)
    lake.land(*[rec(i, "2026-11-20T08:00:00Z") for i in range(1, 5)])
    lake.silver(cfg)
    lake.land(rec(1, "2026-11-20T08:00:00Z"), partition_date=DAY2, mode="full")
    lake.silver(cfg, mode="full", partition_date=DAY2)
    assert sum(r[4] for r in versions(lake)) == 3


def test_soft_delete_marks_versions_deleted_in_incremental_mode(lake):
    cfg = scd2_config(lake.source_id, soft_delete="status = 'deleted'")
    lake.land(rec(1, "2026-11-20T08:00:00Z"), rec(2, "2026-11-20T08:00:00Z"))
    lake.land(rec(2, "2026-11-20T09:00:00Z").replace(b'"open"', b'"deleted"'))

    lake.silver(cfg)

    assert versions(lake) == [
        ("EV-1", "10.00", "2026-11-20T08:00Z", None, False),
        ("EV-2", "10.00", "2026-11-20T08:00Z", "2026-11-20T09:00Z", False),
        ("EV-2", "10.00", "2026-11-20T09:00Z", None, True),
    ]


def test_soft_delete_needs_scd2(lake):
    from silver.config import ConfigError

    lake.land(rec(1, "2026-11-20T08:00:00Z"))
    with pytest.raises(ConfigError, match="soft_delete"):
        lake.silver(scd2_config(lake.source_id, write_mode="scd1", soft_delete="status = 'deleted'"))


def test_db_full_snapshot_tombstones_missing_keys_and_reappearing_key_is_live_again(dblake):
    cfg = db_silver_config(dblake.source_id, write_mode="scd2")
    dblake.db.insert((1, "2026-11-20 08:00:00", "JHB", 100), (2, "2026-11-20 09:00:00", "CPT", 200))
    dblake.land(mode="full")
    dblake.silver(cfg, mode="full")
    dblake.db.execute('DELETE FROM "Transactions" WHERE "TransactionId" = 2')
    dblake.land(mode="full", partition_date=DAY2)
    dblake.silver(cfg, mode="full", partition_date=DAY2)

    def state():
        t = dblake.spark.table(dblake.name())
        return [tuple(r) for r in t.orderBy("id", "_valid_from").select("id", "_valid_to", "_is_deleted").collect()]

    rows = state()
    assert [(r[0], r[2], r[1] is None) for r in rows] == [(1, False, True), (2, False, False), (2, True, True)]

    dblake.db.insert((2, "2026-11-20 09:00:00", "CPT", 200))
    dblake.land(mode="full", partition_date="2026-11-22")
    dblake.silver(cfg, mode="full", partition_date="2026-11-22")
    assert [(r[0], r[2], r[1] is None) for r in state()] == [
        (1, False, True), (2, False, False), (2, True, False), (2, False, True),
    ]  # fmt: skip
