"""silver_glue column cleaning of dates and times on db columns: `format`, `source_timezone`,
`ignore_stated_offset` (docs/silver/design.md S12).

Needs pyspark 4.1.1, Java 17+ and the Iceberg runtime jar: `mise run test:spark`.
"""

from __future__ import annotations

import json
from datetime import date, datetime, timedelta

import pytest
from test_silver_glue_db import lake, silver_config  # noqa: F401  (the `lake` fixture runs on both backends)

pytestmark = pytest.mark.spark


def columns(*extra: dict) -> list[dict]:
    return [{"name": "id", "source": "TransactionId"}, {"name": "updated_at", "source": "UpdatedAt"}, *extra]


def utc(db_lake, *names: str) -> dict[int, dict]:
    """Per id: each timestamp column rendered in UTC (collect() would use the host's zone), plus `_rescued_data`."""
    from pyspark.sql import functions as F

    shown = [F.date_format(c, "yyyy-MM-dd HH:mm:ss").alias(c) for c in names]
    df = db_lake.spark.table(db_lake.name())
    return {r["id"]: r.asDict() for r in df.select("id", *shown, "_rescued_data").collect()}


def test_a_date_pattern_parses_db_text_and_a_failed_parse_is_rescued_raw(lake):  # noqa: F811
    lake.db.insert(
        (1, "2026-11-20 08:00:00", "02/12/2026", 1),
        (2, "2026-11-20 08:00:01", "2026-12-02", 2),
        (3, "2026-11-20 08:00:02", None, 3),
    )
    lake.land()
    opened = {"name": "opened", "source": "Branch Code", "type": "date", "format": "dd/MM/yyyy"}

    lake.silver(silver_config(lake.source_id, columns=columns(opened)))

    rows = {r["id"]: r for r in lake.spark.table(lake.name()).collect()}
    assert {k: r["opened"] for k, r in rows.items()} == {1: date(2026, 12, 2), 2: None, 3: None}
    assert json.loads(rows[2]["_rescued_data"]) == {"opened": "2026-12-02"}
    assert rows[1]["_rescued_data"] is None and rows[3]["_rescued_data"] is None


def test_an_epoch_on_a_db_integer_column_parses_through_its_text(lake):  # noqa: F811
    lake.db.insert((1, "2026-11-20 08:00:00", "JHB", 1764576000))
    lake.land()
    at = {"name": "at", "source": "amountCents", "type": "timestamp", "format": "epoch_s"}

    lake.silver(silver_config(lake.source_id, columns=columns(at)))

    assert utc(lake, "at")[1]["at"] == "2025-12-01 08:00:00"


def test_source_timezone_on_a_naive_db_timestamp_column(lake):  # noqa: F811
    lake.db.insert((1, "2026-11-20 10:00:00", "2026-11-20T10:00:00Z", 1))
    lake.land()
    sast = {"type": "timestamp", "source_timezone": "Africa/Johannesburg"}
    cfg = silver_config(
        lake.source_id,
        columns=[
            {"name": "id", "source": "TransactionId"},
            {"name": "updated_at", "source": "UpdatedAt", **sast},  # naive bronze timestamp: shifted
            {"name": "raw_at", "source": "UpdatedAt"},
            {"name": "stated", "source": "Branch Code", **sast},  # text with an offset: kept
            {"name": "ignored", "source": "Branch Code", **sast, "ignore_stated_offset": True},  # Z is local time
        ],
    )

    lake.silver(cfg)

    row = utc(lake, "updated_at", "raw_at", "stated", "ignored")[1]
    assert (row["raw_at"], row["updated_at"]) == ("2026-11-20 10:00:00", "2026-11-20 08:00:00")
    assert (row["stated"], row["ignored"]) == ("2026-11-20 10:00:00", "2026-11-20 08:00:00")


SAST = {"type": "timestamp", "source_timezone": "Africa/Johannesburg"}


def test_source_timezone_keeps_an_aware_db_timestamp_unless_ignore_stated_offset(lake):  # noqa: F811
    lake.db.insert((1, "2026-11-20 10:00:00", "JHB", 1))
    lake.land()
    cfg = silver_config(
        lake.source_id,
        columns=[
            *columns(),
            {"name": "landed", "source": "_extracted_at"},  # timestamp[us, UTC] in bronze: time-zone aware
            {"name": "kept", "source": "_extracted_at", **SAST},  # states its offset: the instant is kept
            {"name": "wall", "source": "_extracted_at", **SAST, "ignore_stated_offset": True},
        ],
    )

    lake.silver(cfg)

    row = utc(lake, "landed", "kept", "wall")[1]
    assert row["kept"] == row["landed"]
    # its UTC wall clock read as Johannesburg time (UTC+2, no daylight saving)
    assert datetime.fromisoformat(row["wall"]) == datetime.fromisoformat(row["landed"]) - timedelta(hours=2)


def test_source_timezone_does_not_depend_on_the_session_time_zone_the_job_starts_with(lake):  # noqa: F811
    """Offset-less text and naive values are cast in the session time zone, which the job sets to UTC (S12)."""
    lake.db.insert((1, "2026-11-20 10:00:00", "2026-11-20 10:00:00", 1))
    lake.land()
    cfg = silver_config(
        lake.source_id,
        columns=[
            {"name": "id", "source": "TransactionId"},
            {"name": "updated_at", "source": "UpdatedAt", **SAST},  # naive bronze timestamp
            {"name": "text_at", "source": "Branch Code", **SAST},  # text without an offset
        ],
    )
    spark = lake.spark
    before = spark.conf.get("spark.sql.session.timeZone")
    spark.conf.set("spark.sql.session.timeZone", "America/New_York")
    try:
        lake.silver(cfg)
        spark.conf.set("spark.sql.session.timeZone", "UTC")  # render the result in UTC whatever the job did
        row = utc(lake, "updated_at", "text_at")[1]
    finally:
        spark.conf.set("spark.sql.session.timeZone", before)
    assert (row["updated_at"], row["text_at"]) == ("2026-11-20 08:00:00", "2026-11-20 08:00:00")
