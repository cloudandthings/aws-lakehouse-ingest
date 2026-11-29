"""silver_glue `write_mode: scd2` end to end: api bronze -> `job.main(argv)` -> SCD2 Iceberg history.

Needs pyspark 4.1.1, Java 17+ and the Iceberg runtime jar: `mise run test:spark`.
"""

from __future__ import annotations

import pytest
from test_silver_glue import Lake, rec, silver_config

pytestmark = pytest.mark.spark
BACKFILL = {"mode": "backfill", "window_start": "2026-11-01T00:00:00Z", "window_end": "2026-11-30T00:00:00Z"}


def scd2_config(source_id: str, **overrides) -> dict:
    cfg = silver_config(source_id, **overrides)
    if "write_mode" not in overrides:
        del cfg["write_mode"]  # scd2 is the default
    return cfg


@pytest.fixture
def lake(request, spark, iceberg_warehouse, bucket, api, tmp_path, monkeypatch):
    source_id = ("scd2_" + request.node.name.removeprefix("test_")[:35].lower()).rstrip("_")
    return Lake(spark, bucket, iceberg_warehouse, api, tmp_path, monkeypatch, source_id)


def versions(lake: Lake, table: str | None = None) -> list[tuple]:
    """(id, amount, _valid_from, _valid_to, _is_deleted) in UTC, ordered by id then _valid_from."""
    from pyspark.sql import functions as F

    def utc(c):
        return F.date_format(c, "yyyy-MM-dd'T'HH:mm'Z'")

    df = lake.spark.table(table or lake.name)
    rows = df.select(
        "id", F.col("amount").cast("string"), utc("_valid_from"), utc("_valid_to"), "_is_deleted"
    ).orderBy("id", "_valid_from")
    return [tuple(r) for r in rows.collect()]


def test_updates_close_the_previous_version_and_open_a_current_one(lake):
    lake.land(rec(1, "2026-11-20T08:00:00Z"), rec(2, "2026-11-20T08:00:00Z"))
    lake.land(rec(1, "2026-11-20T09:00:00Z", amount='"20.00"'))
    lake.land(rec(1, "2026-11-20T10:00:00Z", amount='"30.00"'))

    summary = lake.silver(scd2_config(lake.source_id))

    assert versions(lake) == [
        ("EV-1", "10.00", "2026-11-20T08:00Z", "2026-11-20T09:00Z", False),
        ("EV-1", "20.00", "2026-11-20T09:00Z", "2026-11-20T10:00Z", False),
        ("EV-1", "30.00", "2026-11-20T10:00Z", None, False),
        ("EV-2", "10.00", "2026-11-20T08:00Z", None, False),
    ]
    assert summary["rows"] == 4
    df = lake.spark.table(lake.name)
    assert len({r["_row_hash"] for r in df.collect() if r["id"] == "EV-1"}) == 3
    assert all(r["_bronze_load_id"] for r in df.collect())
    assert "_landed_at" not in df.columns
    assert summary["current_view"] is None  # the Hadoop catalog, like Iceberg's GlueCatalog, has no views


def test_relanded_identical_records_open_no_version_and_rerun_is_a_no_op(lake):
    # the cursor is a configured column like any other: a bumped cursor alone opens a version unless excluded
    cfg = scd2_config(lake.source_id, hash_exclude=["status", "updated_at"])
    lake.land(rec(1, "2026-11-20T08:00:00Z"), rec(2, "2026-11-20T08:00:00Z"))
    lake.silver(cfg)
    before = lake.spark.table(lake.name).collect()
    snapshots = lake.snapshots()

    # a lag window re-lands EV-1 and EV-2 unchanged; EV-2 then changes only hash_exclude'd columns
    status_only = rec(2, "2026-11-20T09:00:00Z").replace(b'"open"', b'"closed"')
    lake.land(rec(1, "2026-11-20T08:00:00Z"), rec(2, "2026-11-20T08:00:00Z"), status_only, **BACKFILL)
    summary = lake.silver(cfg, mode="backfill")

    assert summary["rows"] == 0
    assert lake.snapshots() == snapshots
    assert sorted(lake.spark.table(lake.name).collect()) == sorted(before)  # _bronze_load_id kept too

    lake.silver(cfg)  # the same {table, partition_date, mode} again
    lake.silver(cfg, mode="backfill")
    assert lake.snapshots() == snapshots


def test_late_records_are_inserted_into_history_and_neighbours_valid_to_fixed(lake):
    cfg = scd2_config(lake.source_id, hash_exclude=["updated_at"])
    lake.land(
        rec(1, "2026-11-20T08:00:00Z"), rec(2, "2026-11-20T08:00:00Z"), rec(1, "2026-11-20T10:00:00Z", amount='"30.00"')
    )
    lake.silver(cfg)
    assert [v[0] for v in versions(lake)] == ["EV-1", "EV-1", "EV-2"]

    # a backfill brings EV-1 between and before its versions, and EV-2 earlier with the same values
    lake.land(
        rec(1, "2026-11-20T09:00:00Z", amount='"20.00"'),
        rec(1, "2026-11-20T07:00:00Z", amount='"5.00"'),
        rec(2, "2026-11-20T07:30:00Z"),
        **BACKFILL,
    )
    lake.silver(cfg, mode="backfill")

    assert versions(lake) == [
        ("EV-1", "5.00", "2026-11-20T07:00Z", "2026-11-20T08:00Z", False),
        ("EV-1", "10.00", "2026-11-20T08:00Z", "2026-11-20T09:00Z", False),
        ("EV-1", "20.00", "2026-11-20T09:00Z", "2026-11-20T10:00Z", False),
        ("EV-1", "30.00", "2026-11-20T10:00Z", None, False),
        ("EV-2", "10.00", "2026-11-20T07:30Z", None, False),  # the same state since 07:30: one version
    ]
    snapshots = lake.snapshots()
    lake.silver(cfg, mode="backfill")
    lake.silver(cfg)
    assert lake.snapshots() == snapshots


@pytest.fixture
def view_lake(request, spark, bucket, api, tmp_path, tmp_path_factory, monkeypatch):
    """A Lake whose `glue_catalog` supports views: Iceberg's in-memory catalog in a second session.

    job.session() takes the session from SparkSession.builder.getOrCreate(), which returns
    `_instantiatedSession`; pointing it at the second session for this test makes the job use it.
    """
    from pyspark.sql import SparkSession

    from silver_glue.job import CATALOG, DATABASE

    warehouse = tmp_path_factory.mktemp("view_warehouse")
    views = spark.newSession()
    views.conf.set(f"spark.sql.catalog.{CATALOG}", "org.apache.iceberg.spark.SparkCatalog")
    views.conf.unset(f"spark.sql.catalog.{CATALOG}.type")  # the session fixture's `hadoop`
    views.conf.set(f"spark.sql.catalog.{CATALOG}.catalog-impl", "org.apache.iceberg.inmemory.InMemoryCatalog")
    views.conf.set(f"spark.sql.catalog.{CATALOG}.warehouse", warehouse.as_uri())
    views.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.{DATABASE}")
    monkeypatch.setattr(SparkSession, "_instantiatedSession", views)
    source_id = "scd2_" + request.node.name.removeprefix("test_")[:20].lower().rstrip("_")
    return Lake(views, bucket, warehouse, api, tmp_path, monkeypatch, source_id)


def test_current_view_returns_exactly_one_row_per_live_key(view_lake):
    lake = view_lake
    lake.land(rec(1, "2026-11-20T08:00:00Z"), rec(2, "2026-11-20T08:00:00Z"), rec(3, "2026-11-20T08:00:00Z"))
    lake.land(rec(1, "2026-11-20T09:00:00Z", amount='"20.00"'), rec(3, "2026-11-20T09:30:00Z", amount='"7.00"'))

    summary = lake.silver(scd2_config(lake.source_id))

    assert summary["current_view"] == f"{lake.name}_current"
    assert len(versions(lake)) == 5
    assert versions(lake, f"{lake.name}_current") == [
        ("EV-1", "20.00", "2026-11-20T09:00Z", None, False),
        ("EV-2", "10.00", "2026-11-20T08:00Z", None, False),
        ("EV-3", "7.00", "2026-11-20T09:30Z", None, False),
    ]
    lake.silver(scd2_config(lake.source_id))  # an existing view is kept


def test_current_view_gains_a_column_the_table_gains(view_lake):
    lake = view_lake
    lake.land(rec(1, "2026-11-20T08:00:00Z"))
    lake.silver(scd2_config(lake.source_id))
    cfg = scd2_config(lake.source_id, derived=[{"name": "double", "expr": "amount * 2"}])

    lake.silver(cfg)

    assert "double" in lake.spark.table(f"{lake.name}_current").columns


@pytest.mark.parametrize(
    ("overrides", "spec", "closed"),
    [
        ({"partition_by": ["bucket(4, id)"]}, ["years(_valid_to)", "bucket(4, id)"], 2026 - 1970),
        (
            {"history_partition": "months", "partition_by": ["days(updated_at)"]},
            ["months(_valid_to)", "days(updated_at)"],
            (2026 - 1970) * 12 + 10,  # November 2026, in months since 1970-01
        ),
    ],
    ids=["years", "months"],
)
def test_history_is_partitioned_by_valid_to_then_partition_by(lake, overrides, spec, closed):
    lake.source_id += f"_{overrides.get('history_partition', 'years')}"
    lake.land(rec(1, "2026-11-20T08:00:00Z"), rec(1, "2026-11-20T09:00:00Z", amount='"20.00"'))

    lake.silver(scd2_config(lake.source_id, **overrides))

    described = lake.spark.sql(f"DESCRIBE TABLE {lake.name}").collect()
    parts = [r["data_type"] for r in described if r["col_name"].startswith("Part ")]
    assert parts == spec
    # the current version sits in the null partition of the _valid_to transform, the closed one in its period
    files = lake.spark.sql(f"SELECT partition FROM {lake.name}.files").collect()
    history = sorted((r["partition"][0] for r in files), key=lambda v: v is None)
    assert history == [closed, None]


def test_a_row_without_its_cursor_is_rejected_not_dated(lake):
    changed_at = {"name": "changed_at", "path": "$.changedAt", "type": "timestamp"}
    cfg = scd2_config(lake.source_id, columns=[*silver_config("x")["columns"], changed_at], cursor="changed_at")
    changed = rec(1, "2026-11-20T08:00:00Z", extra=', "changedAt": "2026-11-20T08:05:00Z"')
    lake.land(changed, rec(2, "2026-11-20T08:00:00Z"))

    summary = lake.silver(cfg)

    assert summary["rejects"] == 1  # EV-2 has no changedAt: no _valid_from
    assert [(v[0], v[2]) for v in versions(lake)] == [("EV-1", "2026-11-20T08:05Z")]


def test_without_a_cursor_versions_are_dated_by_landing_time(lake):
    import pyarrow.parquet as pq

    cfg = scd2_config(lake.source_id, cursor=None)
    lake.land(rec(1, "2026-11-20T08:00:00Z"))
    lake.land(rec(1, "2026-11-20T09:00:00Z", amount='"20.00"'))

    lake.silver(cfg)

    files = sorted((lake.bucket / lake.source_id / "events_raw").rglob("*.parquet"))
    landed = sorted(r["fetched_at"] for f in files for r in pq.read_table(f, columns=["fetched_at"]).to_pylist())
    df = lake.spark.table(lake.name).orderBy("_valid_from")
    got = [(r["amount"], r["_valid_from"], r["_valid_to"]) for r in df.collect()]
    as_local = [t.astimezone().replace(tzinfo=None) for t in landed]  # collect() renders in the host timezone
    assert [(str(a), f, t) for a, f, t in got] == [("10.00", as_local[0], as_local[1]), ("20.00", as_local[1], None)]
