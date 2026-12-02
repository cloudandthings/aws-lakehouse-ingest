"""silver_glue column cleaning on api columns: `trim` and `case` (docs/silver/design.md S12).

Needs pyspark 4.1.1, Java 17+ and the Iceberg runtime jar: `mise run test:spark`.
"""

from __future__ import annotations

import json

import pytest
from test_silver_glue import Lake, silver_config

pytestmark = pytest.mark.spark
TS = "2026-11-20T08:00:00Z"


@pytest.fixture
def lakes(request, spark, iceberg_warehouse, bucket, api, tmp_path, monkeypatch):
    """Lakes over one bronze bucket; each `source_id` is its own bronze dataset and silver table."""
    stem = ("clean_" + request.node.name.removeprefix("test_")[:30].lower()).rstrip("_")
    return lambda suffix="": Lake(spark, bucket, iceberg_warehouse, api, tmp_path, monkeypatch, stem + suffix)


def record(i: int, **fields) -> bytes:
    return json.dumps({"id": f"EV-{i}", "updatedAt": TS, **fields}).encode()


def test_a_table_without_cleaning_keys_keeps_its_rows_and_row_hash(lakes):
    """Values and `_row_hash` pinned from the readers before cleaning existed."""
    lake = lakes()
    lake.land(
        record(1, status="  open  ", detail={"amount": {"value": "10.50", "currency": "zar"}}),
        record(2, status="Op\u00a0en\tnow", detail={"amount": {"value": 3, "currency": "ZAR"}}),
    )

    lake.silver(silver_config(lake.source_id, write_mode="scd2"))

    got = {k: (r["status"], str(r["amount"]), r["currency"], r["_row_hash"]) for k, r in lake.rows().items()}
    assert got == {
        "EV-1": ("  open  ", "10.50", "zar", "a4493286ae5ff8a812e195a063fee04889c5db9ace6ed47d1b3de29507a86645"),
        "EV-2": ("Op\u00a0en\tnow", "3.00", "ZAR", "b1d5a39a382ba53714a22413f31e37369e8dba284d632d732a6ce5cda8c49b68"),
    }
