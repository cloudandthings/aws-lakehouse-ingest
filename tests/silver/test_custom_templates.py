"""The custom templates (templates/custom/): the handler lands bronze that the template silver script reads.

Needs Spark like the other silver tests: `mise run test:spark`.
"""

from __future__ import annotations

import base64
import importlib.util
import json
import runpy
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
TEMPLATES = ROOT / "templates" / "custom"
DAY = "2026-11-20"

SILVER = {
    "source_id": "vendor",
    "table": "orders",
    "kind": "db",
    "columns": [{"name": "id", "source": "order_id"}, {"name": "updated_at", "source": "updated_at"}],
    "key": ["id"],
    "cursor": "updated_at",
    "write_mode": "scd1",
}


def load_template_handler():
    spec = importlib.util.spec_from_file_location("template_ingest_handler", TEMPLATES / "ingest_handler.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.handler


def event(bucket: Path, mode: str) -> dict:
    return {
        "source_id": "vendor",
        "table": "orders",
        "bronze_root": bucket.as_uri(),
        "mode": mode,
        "window_start": None,
        "window_end": None,
        "partition_date": DAY,
        "config": {},
    }


@pytest.mark.spark
@pytest.mark.parametrize("mode", ["incremental", "full"])
def test_the_template_handler_lands_bronze_the_template_silver_script_reads(
    spark, iceberg_warehouse, bucket, monkeypatch, mode
):
    response = load_template_handler()(event(bucket, mode), None)

    assert set(response) == {"load_ids", "time_limited", "cut_short"}
    assert len(response["load_ids"]) == 1 and response["cut_short"] is False

    argv = [
        "silver_job.py",
        "--pipeline_config", base64.b64encode(json.dumps(SILVER).encode()).decode(),
        "--mode", mode,
        "--partition_date", DAY,
        "--bronze_root", bucket.as_uri(),
        "--warehouse", iceberg_warehouse.as_uri(),
    ]  # fmt: skip
    monkeypatch.setattr(sys, "argv", argv)
    runpy.run_path(str(TEMPLATES / "silver_job.py"), run_name="__main__")

    rows = spark.table("glue_catalog.silver.vendor__orders").collect()
    assert sorted(r["id"] for r in rows) == [1, 2, 3]
