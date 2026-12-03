"""silver_glue column cleaning of dates and times: `format`, `source_timezone`, `ignore_stated_offset`
(docs/silver/design.md S12), on api and db columns.

Needs pyspark 4.1.1, Java 17+ and the Iceberg runtime jar: `mise run test:spark`.
"""

from __future__ import annotations

import json
from datetime import date

import pytest
from test_silver_cleaning import lakes, record  # noqa: F401  (the `lakes` fixture)
from test_silver_glue import silver_config

pytestmark = pytest.mark.spark


def api_config(lake, *columns: dict) -> dict:
    """The base api config (id, updated_at) plus `columns`."""
    base = silver_config(lake.source_id)["columns"]
    return silver_config(lake.source_id, columns=[base[0], base[4], *columns])


def utc(lake, *columns: str) -> dict[str, dict]:
    """Per id: each timestamp column rendered in UTC (collect() would use the host's zone), plus `_rescued_data`."""
    from pyspark.sql import functions as F

    df = lake.spark.table(lake.name)
    shown = [F.date_format(c, "yyyy-MM-dd HH:mm:ss.SSS").alias(c) for c in columns]
    return {r["id"]: r.asDict() for r in df.select("id", *shown, "_rescued_data").collect()}


def test_a_date_pattern_parses_api_text_and_a_failed_parse_is_rescued_raw(lakes):  # noqa: F811
    lake = lakes()
    lake.land(
        record(1, opened="02/12/2026"),
        record(2, opened=" 31/01/2026 "),  # trimmed first
        record(3, opened="2026-12-02"),  # not the pattern: null, rescued with the raw value
        record(4, opened=None),
    )

    opened = {"name": "opened", "path": "$.opened", "type": "date", "trim": True, "format": "dd/MM/yyyy"}
    lake.silver(api_config(lake, opened))

    rows = {r["id"]: r for r in lake.spark.table(lake.name).collect()}
    assert {k: r["opened"] for k, r in rows.items()} == {
        "EV-1": date(2026, 12, 2), "EV-2": date(2026, 1, 31), "EV-3": None, "EV-4": None,
    }  # fmt: skip
    assert json.loads(rows["EV-3"]["_rescued_data"]) == {"opened": '"2026-12-02"'}
    assert rows["EV-2"]["_rescued_data"] is None and rows["EV-4"]["_rescued_data"] is None


def epoch_record(i: int, at) -> bytes:
    return f'{{"id": "EV-{i}", "updatedAt": "2026-11-20T08:00:00Z", "at": {at}}}'.encode()


def test_epoch_seconds_and_milliseconds_become_utc_timestamps(lakes):  # noqa: F811
    lake = lakes()
    lake.land(
        epoch_record(1, "1764576000"),  # a JSON number
        epoch_record(2, '"1764576000"'),  # the same as text
        epoch_record(3, "1764576000.25"),  # fractional seconds
        epoch_record(4, "0"),
        epoch_record(5, '"soon"'),  # not a number: null, rescued
        epoch_record(6, "100000000000000000000"),  # beyond the timestamp range: null, rescued, the run goes on
    )
    cfg = api_config(
        lake,
        {"name": "at_s", "path": "$.at", "type": "timestamp", "format": "epoch_s"},
        {"name": "at_ms", "path": "$.at", "type": "timestamp", "format": "epoch_ms"},
        {"name": "on", "path": "$.at", "type": "date", "format": "epoch_s"},
    )

    lake.silver(cfg)

    rows = utc(lake, "at_s", "at_ms")
    assert {k: (r["at_s"], r["at_ms"]) for k, r in rows.items()} == {
        "EV-1": ("2025-12-01 08:00:00.000", "1970-01-21 10:09:36.000"),
        "EV-2": ("2025-12-01 08:00:00.000", "1970-01-21 10:09:36.000"),
        "EV-3": ("2025-12-01 08:00:00.250", "1970-01-21 10:09:36.000"),
        "EV-4": ("1970-01-01 00:00:00.000", "1970-01-01 00:00:00.000"),
        "EV-5": (None, None),
        "EV-6": (None, None),
    }
    assert json.loads(rows["EV-5"]["_rescued_data"]) == {"at_s": '"soon"', "at_ms": '"soon"', "on": '"soon"'}
    assert json.loads(rows["EV-6"]["_rescued_data"]).keys() == {"at_s", "at_ms", "on"}
    assert all(rows[k]["_rescued_data"] is None for k in ("EV-1", "EV-2", "EV-3", "EV-4"))
    days = {r["id"]: r["on"] for r in lake.spark.table(lake.name).collect()}
    assert days["EV-1"] == date(2025, 12, 1) and days["EV-4"] == date(1970, 1, 1)


def test_epoch_milliseconds_keep_their_milliseconds(lakes):  # noqa: F811
    lake = lakes()
    lake.land(epoch_record(1, "1764576000123"), epoch_record(2, '"-1000"'))

    lake.silver(api_config(lake, {"name": "at", "path": "$.at", "type": "timestamp", "format": "epoch_ms"}))

    rows = utc(lake, "at")
    assert {k: r["at"] for k, r in rows.items()} == {
        "EV-1": "2025-12-01 08:00:00.123", "EV-2": "1969-12-31 23:59:59.000",
    }  # fmt: skip


SAST = {"name": "at", "path": "$.at", "type": "timestamp", "source_timezone": "Africa/Johannesburg"}


def test_source_timezone_reads_naive_values_as_wall_clock_time_and_keeps_stated_offsets(lakes):  # noqa: F811
    lake = lakes()
    lake.land(
        record(1, at="2026-11-20T10:00:00"),  # naive: Johannesburg wall-clock time, 2 hours ahead of UTC
        record(2, at="2026-11-20 10:00:00.5"),
        record(3, at="2026-11-20T10:00:00+02:00"),  # an offset: not shifted again
        record(4, at="2026-11-20T10:00:00Z"),  # Z is an offset too
        record(5, at="2026-11-20T10:00:00-0500"),
        record(6, at="2026-11-20"),  # a date alone is midnight in the zone
        record(7, at="not a time"),
    )

    lake.silver(api_config(lake, SAST))

    rows = utc(lake, "at")
    assert {k: r["at"] for k, r in rows.items()} == {
        "EV-1": "2026-11-20 08:00:00.000",
        "EV-2": "2026-11-20 08:00:00.500",
        "EV-3": "2026-11-20 08:00:00.000",
        "EV-4": "2026-11-20 10:00:00.000",
        "EV-5": "2026-11-20 15:00:00.000",
        "EV-6": "2026-11-19 22:00:00.000",
        "EV-7": None,
    }
    assert json.loads(rows["EV-7"]["_rescued_data"]) == {"at": '"not a time"'}


def test_ignore_stated_offset_reads_a_stated_offset_as_source_time(lakes):  # noqa: F811
    lake = lakes()
    lake.land(
        record(1, at="2026-11-20T10:00:00Z"),  # local time labelled UTC
        record(2, at="2026-11-20T10:00:00.250+00:00"),
        record(3, at="2026-11-20T10:00:00+02:00"),
        record(4, at="2026-11-20T10:00:00"),
    )

    lake.silver(api_config(lake, SAST | {"ignore_stated_offset": True}))

    rows = utc(lake, "at")
    assert {k: r["at"] for k, r in rows.items()} == {
        "EV-1": "2026-11-20 08:00:00.000",
        "EV-2": "2026-11-20 08:00:00.250",
        "EV-3": "2026-11-20 08:00:00.000",
        "EV-4": "2026-11-20 08:00:00.000",
    }


def test_a_daylight_saving_zone_gives_different_offsets_in_january_and_july(lakes):  # noqa: F811
    lake = lakes()
    lake.land(
        record(1, at="15/01/2026 09:30"),  # GMT, UTC+0
        record(2, at="15/07/2026 09:30"),  # BST, UTC+1
    )
    london = {"source_timezone": "Europe/London", "format": "dd/MM/yyyy HH:mm"}

    lake.silver(api_config(lake, {"name": "at", "path": "$.at", "type": "timestamp", **london}))

    rows = utc(lake, "at")
    assert {k: r["at"] for k, r in rows.items()} == {
        "EV-1": "2026-01-15 09:30:00.000", "EV-2": "2026-07-15 08:30:00.000",
    }  # fmt: skip


def test_expr_runs_before_format_and_source_timezone(lakes):  # noqa: F811
    """S12 order: `expr` rewrites the text, then `format` parses it, then `source_timezone` moves it to UTC."""
    lake = lakes()
    lake.land(record(1, opened="02/12/2026 at 10:00"))
    opened = {
        "name": "opened", "path": "$.opened", "type": "timestamp",
        "expr": "replace(opened, ' at ', ' ')", "format": "dd/MM/yyyy HH:mm", "source_timezone": "Africa/Johannesburg",
    }  # fmt: skip

    lake.silver(api_config(lake, opened))

    assert utc(lake, "opened")["EV-1"] == {"id": "EV-1", "opened": "2026-12-02 08:00:00.000", "_rescued_data": None}
