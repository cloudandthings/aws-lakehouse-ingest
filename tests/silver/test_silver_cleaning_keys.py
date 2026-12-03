"""silver_glue key and cursor cleaning across the write modes (docs/silver/design.md S12, S5, S7).

Needs pyspark 4.1.1, Java 17+ and the Iceberg runtime jar: `mise run test:spark`.
"""

from __future__ import annotations

import json

import pytest
from test_silver_cleaning import lakes, record  # noqa: F401  (the `lakes` fixture)
from test_silver_glue import silver_config

pytestmark = pytest.mark.spark


def keyed_config(lake, write_mode: str, **code) -> dict:
    """Entity key is `code` (cleaned by trim + upper), not the record id."""
    return silver_config(
        lake.source_id,
        write_mode=write_mode,
        key=["code"],
        columns=[
            {"name": "code", "path": "$.code", "type": "string", **{"trim": True, "case": "upper", **code}},
            {"name": "status", "path": "$.status", "type": "string"},
            {"name": "updated_at", "path": "$.updatedAt", "type": "timestamp"},
        ],
    )


def rows_of(lake, *cols: str) -> list[tuple]:
    return sorted(tuple(r) for r in lake.spark.table(lake.name).select(*cols).collect())


@pytest.mark.parametrize("write_mode", ["scd2", "scd1", "append"])
def test_two_raw_keys_that_clean_to_one_value_are_one_entity(lakes, write_mode):  # noqa: F811
    lake = lakes(write_mode)
    lake.land(
        record(1, code=" abc", status="a"),
        record(2, code="ABC", status="a"),
        record(3, code="xyz ", status="b"),
    )

    lake.silver(keyed_config(lake, write_mode))

    assert rows_of(lake, "code", "status") == [("ABC", "a"), ("XYZ", "b")]
    if write_mode == "scd2":
        current = lake.spark.table(lake.name).where("_valid_to IS NULL").count()
        assert current == 2


def test_scd1_newer_cursor_wins_between_raw_keys_that_clean_alike(lakes):  # noqa: F811
    lake = lakes()
    lake.land(
        record(1, code=" abc", status="old", updatedAt="2026-11-20T08:00:00Z"),
        record(2, code="ABC", status="new", updatedAt="2026-11-21T08:00:00Z"),
    )

    lake.silver(keyed_config(lake, "scd1"))

    assert rows_of(lake, "code", "status") == [("ABC", "new")]


@pytest.mark.parametrize("write_mode", ["scd2", "scd1", "append"])
def test_a_key_nulled_by_null_if_is_quarantined_not_landed(lakes, write_mode):  # noqa: F811
    lake = lakes(write_mode)
    lake.land(record(1, code="  N/A ", status="a"), record(2, code="ok", status="b"))

    summary = lake.silver(keyed_config(lake, write_mode, null_if=["N/A"]))

    assert rows_of(lake, "code") == [("OK",)]
    assert summary["rejects"] == 1
    q = lake.spark.table(f"{lake.name}__quarantine").collect()
    assert len(q) == 1 and "key" in q[0]["reason"] and json.loads(q[0]["payload"])["id"] == "EV-1"


def test_epoch_ms_cursor_drives_valid_from(lakes):  # noqa: F811
    lake = lakes()
    # 2026-11-20T08:00:00Z and 2026-11-21T08:00:00Z
    lake.land(record(1, status="a", at=1795161600000), record(2, status="b", at=1795248000000))
    cfg = silver_config(
        lake.source_id,
        write_mode="scd2",
        key=["id"],
        columns=[
            {"name": "id", "path": "$.id", "type": "string"},
            {"name": "status", "path": "$.status", "type": "string"},
            {"name": "updated_at", "path": "$.at", "type": "timestamp", "format": "epoch_ms"},
        ],
    )

    lake.silver(cfg)

    assert vf(lake) == {"EV-1": "2026-11-20 08:00:00", "EV-2": "2026-11-21 08:00:00"}


def test_naive_cursor_with_source_timezone_drives_valid_from_in_utc(lakes):  # noqa: F811
    lake = lakes()
    lake.land(record(1, status="a", at="2026-11-20T10:00:00"))
    cfg = silver_config(
        lake.source_id,
        write_mode="scd2",
        key=["id"],
        columns=[
            {"name": "id", "path": "$.id", "type": "string"},
            {"name": "status", "path": "$.status", "type": "string"},
            {"name": "updated_at", "path": "$.at", "type": "timestamp", "source_timezone": "Africa/Johannesburg"},
        ],
    )

    lake.silver(cfg)

    assert vf(lake) == {"EV-1": "2026-11-20 08:00:00"}


def vf(lake) -> dict[str, str]:
    from pyspark.sql import functions as F

    df = lake.spark.table(lake.name).select("id", F.date_format("_valid_from", "yyyy-MM-dd HH:mm:ss").alias("v"))
    return {r["id"]: r["v"] for r in df.collect()}


@pytest.mark.parametrize("write_mode", ["scd2", "scd1", "append"])
def test_table_string_cleaning_reaches_the_key_column(lakes, write_mode):  # noqa: F811
    lake = lakes(write_mode)
    lake.land(
        record(1, code=" abc", status="a"),
        record(2, code="ABC", status="a"),
        record(3, code="N/A", status="b"),
        record(4, code="xyz ", status="b"),
    )
    cfg = keyed_config(lake, write_mode)
    cfg["string_cleaning"] = {"trim": True, "case": "upper", "null_if": ["N/A"]}
    for col in cfg["columns"]:
        for k in ("trim", "case"):
            col.pop(k, None)

    summary = lake.silver(cfg)

    assert summary["rejects"] == 1
    assert {r[0] for r in rows_of(lake, "code")} == {"ABC", "XYZ"}
