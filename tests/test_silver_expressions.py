"""silver_glue `filter` / `derived` (ANSI), lazy quarantine and schema evolution (docs/silver/design.md S3, S6, S7).

Needs pyspark 4.1.1, Java 17+ and the Iceberg runtime jar: `mise run test:spark`.
"""

from __future__ import annotations

import pytest
from test_silver_glue import Lake, rec, silver_config

pytestmark = pytest.mark.spark


@pytest.fixture
def lake(request, spark, iceberg_warehouse, bucket, api, tmp_path, monkeypatch):
    source_id = ("expr_" + request.node.name.removeprefix("test_")[:35].lower()).rstrip("_")
    return Lake(spark, bucket, iceberg_warehouse, api, tmp_path, monkeypatch, source_id)


def test_derived_columns_are_written_and_filter_drops_rows(lake):
    lake.land(
        rec(1, "2026-11-20T08:00:00Z", amount='"10.50"'),
        rec(2, "2026-11-20T08:00:00Z", amount='"0.00"'),
        rec(3, "2026-11-20T08:00:00Z", amount='"2.00"'),
    )
    cfg = silver_config(
        lake.source_id,
        derived=[{"name": "cents", "expr": "cast(amount * 100 as bigint)"}, {"name": "big", "expr": "cents > 1000"}],
        filter="amount > 0",
    )

    summary = lake.silver(cfg)

    rows = lake.rows()
    assert set(rows) == {"EV-1", "EV-3"}  # EV-2 failed the filter
    assert (rows["EV-1"]["cents"], rows["EV-1"]["big"]) == (1050, True)
    assert (rows["EV-3"]["cents"], rows["EV-3"]["big"]) == (200, False)
    assert summary["rows"] == 2


def test_derived_columns_reach_scd2_history(lake):
    lake.land(rec(1, "2026-11-20T08:00:00Z", amount='"1.00"'))
    lake.land(rec(1, "2026-11-20T09:00:00Z", amount='"2.00"'))
    cfg = silver_config(lake.source_id, write_mode="scd2", derived=[{"name": "double", "expr": "amount * 2"}])

    lake.silver(cfg)

    got = sorted(int(r["double"]) for r in lake.spark.table(lake.name).collect())
    assert got == [2, 4]


def test_an_ansi_cast_failure_in_derived_fails_the_run(lake):
    lake.land(rec(1, "2026-11-20T08:00:00Z"))
    cfg = silver_config(lake.source_id, derived=[{"name": "n", "expr": "cast(status as int)"}])

    with pytest.raises(Exception, match="CAST_INVALID_INPUT"):
        lake.silver(cfg)


def test_a_failing_run_quarantines_nothing(lake):
    lake.land(rec(1, "2026-11-20T08:00:00Z"), rec(4, "2026-11-20T09:45:00Z", amount="NaN"))
    cfg = silver_config(lake.source_id, derived=[{"name": "n", "expr": "cast(status as int)"}])

    with pytest.raises(Exception, match="CAST_INVALID_INPUT"):
        lake.silver(cfg)

    assert not lake.spark.catalog.tableExists(quarantine_name(lake))


def test_try_cast_in_derived_yields_null_instead_of_failing(lake):
    lake.land(rec(1, "2026-11-20T08:00:00Z"))
    lake.silver(silver_config(lake.source_id, derived=[{"name": "n", "expr": "try_cast(status as int)"}]))
    assert lake.rows()["EV-1"]["n"] is None


def quarantine_name(lake: Lake) -> str:
    return lake.name + "__quarantine"


def test_no_bad_rows_creates_no_quarantine_table(lake):
    lake.land(rec(1, "2026-11-20T08:00:00Z"))
    summary = lake.silver(silver_config(lake.source_id))
    assert summary["rejects"] == 0
    assert not lake.spark.catalog.tableExists(quarantine_name(lake))


def test_bad_rows_land_in_the_quarantine_table_once(lake):
    lake.land(
        rec(1, "2026-11-20T08:00:00Z"),
        rec(4, "2026-11-20T09:45:00Z", amount="NaN"),  # Spark cannot parse NaN
        b'{"id": "EV-5"}',  # bronze error: no cursor
    )
    cfg = silver_config(lake.source_id)

    lake.silver(cfg)
    lake.silver(cfg)  # a re-run must not duplicate quarantined rows

    q = lake.spark.table(quarantine_name(lake))
    rows = q.collect()
    assert len(rows) == 2
    assert {c for c in q.columns} >= {"reason", "record_id", "payload", "_bronze_load_id", "mode", "partition_date"}
    assert all(r["reason"] and r["mode"] == "incremental" and str(r["partition_date"]) == "2026-11-20" for r in rows)
    assert sorted(r["payload"] for r in rows if r["payload"])[0].startswith("{")
    assert set(lake.rows()) == {"EV-1"}


def test_adding_a_column_evolves_the_table(lake):
    lake.land(rec(1, "2026-11-20T08:00:00Z"))
    lake.silver(silver_config(lake.source_id))
    lake.land(rec(2, "2026-11-20T09:00:00Z"), partition_date="2026-11-21")
    cfg = silver_config(lake.source_id)
    cfg["columns"].insert(1, {"name": "kind", "path": "$.status", "type": "string"})

    lake.silver(cfg, partition_date="2026-11-21")

    rows = lake.rows()
    assert set(rows) == {"EV-1", "EV-2"}
    assert rows["EV-1"]["kind"] is None and rows["EV-2"]["kind"] == "open"


def test_adding_a_derived_column_evolves_an_scd2_table(lake):
    lake.land(rec(1, "2026-11-20T08:00:00Z"))
    cfg = silver_config(lake.source_id, write_mode="scd2")
    lake.silver(cfg)
    lake.land(rec(1, "2026-11-20T09:00:00Z", amount='"2.00"'), partition_date="2026-11-21")

    lake.silver(cfg | {"derived": [{"name": "double", "expr": "amount * 2"}]}, partition_date="2026-11-21")

    table = lake.spark.table(lake.name).collect()
    got = sorted((str(r["amount"]), None if r["double"] is None else str(r["double"])) for r in table)
    assert got == [("10.00", None), ("2.00", "4.00")]


def test_changing_a_columns_type_fails_the_run(lake):
    lake.land(rec(1, "2026-11-20T08:00:00Z"))
    lake.silver(silver_config(lake.source_id))
    cfg = silver_config(lake.source_id)
    cfg["columns"][2]["type"] = "decimal(18,4)"

    with pytest.raises(Exception, match="amount"):
        lake.silver(cfg)


def test_removing_a_column_fails_the_run(lake):
    lake.land(rec(1, "2026-11-20T08:00:00Z"))
    lake.silver(silver_config(lake.source_id))
    cfg = silver_config(lake.source_id)
    cfg["columns"] = [c for c in cfg["columns"] if c["name"] != "currency"]

    with pytest.raises(Exception, match="currency"):
        lake.silver(cfg)
