"""bronze_db handler: a config in the event with no CONFIG_JSON and no CONFIG_URI (a shared function)."""

from __future__ import annotations

import pyarrow.parquet as pq
import pytest
from test_db_incremental import SourceDB, files, ids

from bronze.db.handler import handler


@pytest.fixture
def inline(tmp_path, bucket, pipelines_dir, monkeypatch):
    monkeypatch.setenv("DLT_DATA_DIR", pipelines_dir)
    monkeypatch.delenv("CONFIG_JSON", raising=False)
    monkeypatch.delenv("CONFIG_URI", raising=False)
    db = SourceDB(tmp_path / "source.sqlite")
    db.insert(*[(i, f"2026-11-20 08:00:{i:02d}", "JHB", i) for i in range(1, 5)])
    config = {
        "pipeline_name": "core_banking__transactions",
        "dataset_name": "core_banking",
        "bucket_url": bucket.as_uri(),
        "connection": {"dialect": "sqlite", "path": str(db.path)},
        "tables": [{"name": "transactions", "table": "Transactions", "primary_key": ["TransactionId"],
                    "cursor": {"column": "TransactionId", "type": "integer", "initial_value": 1}}],
    }
    return config


def landed(bucket):
    return [r for f in files(bucket) for r in pq.read_table(f).to_pylist()]


def test_inline_config_with_one_table_runs_incremental(bucket, inline):
    result = handler({"source_id": "core_banking", "config": inline, "partition_date": "2026-11-02"}, None)
    assert result["mode"] == "incremental" and not result["is_empty"]
    assert ids(landed(bucket)) == [1, 2, 3, 4]


def test_inline_config_with_one_table_runs_full(bucket, inline):
    inline["tables"][0].pop("cursor")
    result = handler({"source_id": "core_banking", "config": inline, "mode": "full"}, None)
    assert result["mode"] == "full"
    assert ids(landed(bucket)) == [1, 2, 3, 4]
