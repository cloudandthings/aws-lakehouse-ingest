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

    lake.silver(api_config(lake, {"name": "opened", "path": "$.opened", "type": "date", "trim": True, "format": "dd/MM/yyyy"}))

    rows = {r["id"]: r for r in lake.spark.table(lake.name).collect()}
    assert {k: r["opened"] for k, r in rows.items()} == {
        "EV-1": date(2026, 12, 2), "EV-2": date(2026, 1, 31), "EV-3": None, "EV-4": None,
    }  # fmt: skip
    assert json.loads(rows["EV-3"]["_rescued_data"]) == {"opened": '"2026-12-02"'}
    assert rows["EV-2"]["_rescued_data"] is None and rows["EV-4"]["_rescued_data"] is None
