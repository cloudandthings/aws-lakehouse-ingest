"""bronze_db: the paged-snapshot and windowed-backfill state machines, as the bronze_db Terraform module
renders them from terraform/modules/_internal/bronze_db/templates/*.asl.json.tftpl, drive the real handler
end to end.

A small interpreter (tests/asl.py) runs the ASL against the handler with a SQLite source.
Because every Lambda payload goes through the handler, the ASL can only use event shapes the
handler accepts.
"""

from __future__ import annotations

import json
from pathlib import Path

import pyarrow.parquet as pq
import pytest
from asl import execution_context, run_states
from test_db_incremental import SourceDB, files, ids

from bronze.db.handler import handler

TEMPLATES = Path(__file__).resolve().parents[2] / "terraform" / "modules" / "_internal" / "bronze_db" / "templates"
FUNCTION_ARN = "arn:aws:lambda:eu-west-1:123456789012:function:bronze-db-core-banking-parallel"


def render(template: str) -> str:
    """The template as Terraform's templatefile renders it, with the module's default MaxConcurrency."""
    text = (TEMPLATES / template).read_text()
    assert "%{" not in text
    return text.replace("${function_arn}", FUNCTION_ARN).replace("${max_concurrency}", "4")


ASL = render("db_snapshot.asl.json.tftpl")


def test_example_asl_is_valid_json_with_plan_map_finalize():
    machine = json.loads(ASL)
    states = machine["States"]
    assert [states[n]["Type"] for n in ("Plan", "Pages", "Finalize")] == ["Task", "Map", "Task"]
    assert states["Pages"]["MaxConcurrency"] > 0


def partitions(bucket: Path) -> set[str]:
    return {f.parent.relative_to(bucket / "core_banking" / "transactions").as_posix() for f in files(bucket)}


def test_example_asl_passes_the_partition_date_to_plan_and_every_page(bucket, lambda_invoke):
    machine = json.loads(ASL)
    execution_input = {
        "source_id": "core_banking", "table": "transactions", "page_size": 3, "partition_date": "2026-11-02",
        "config": lambda_invoke.config,
    }
    run_states(machine, execution_input, lambda_invoke, execution_context())
    dated = [e["mode"] for e in lambda_invoke.events if e.get("partition_date") == "2026-11-02"]
    assert dated == ["plan", "full", "full", "full"]
    assert partitions(bucket) == {"year=2026/month=11/day=02/mode=full"}


def test_example_asl_without_a_partition_date_dates_the_run_by_the_execution_start(bucket, lambda_invoke):
    machine = json.loads(ASL)
    execution_input = {"source_id": "core_banking", "table": "transactions", "page_size": 3,
                       "config": lambda_invoke.config}
    run_states(machine, execution_input, lambda_invoke, execution_context("2026-11-03T23:59:59.123Z"))
    assert {e.get("partition_date") for e in lambda_invoke.events if e["mode"] != "finalize"} == {"2026-11-03"}
    assert partitions(bucket) == {"year=2026/month=11/day=03/mode=full"}


def test_example_asl_snapshots_a_table_through_the_handler(bucket, lambda_invoke):
    machine = json.loads(ASL)
    execution_input = {"source_id": "core_banking", "table": "transactions", "page_size": 3,
                       "config": lambda_invoke.config}
    output = run_states(machine, execution_input, lambda_invoke)

    modes = [e["mode"] for e in lambda_invoke.events]
    assert modes == ["plan", "full", "full", "full", "finalize"]
    landed = [r for f in files(bucket) for r in pq.read_table(f).to_pylist()]
    assert ids(landed) == [1, 2, 3, 4, 5, 6, 7]
    [manifest_file] = (bucket / "core_banking" / "_manifests" / "transactions").glob("*.json")
    manifest = json.loads(manifest_file.read_text())
    assert sorted(manifest["load_ids"]) == sorted({f.name.rsplit(".", 2)[0] for f in files(bucket)})
    assert output["manifest"].endswith(f"/_manifests/transactions/{manifest_file.name}")


BACKFILL_ASL = render("db_backfill.asl.json.tftpl")


def test_backfill_asl_is_plan_then_map_over_windows():
    states = json.loads(BACKFILL_ASL)["States"]
    assert [states[n]["Type"] for n in ("Plan", "Windows")] == ["Task", "Map"]
    assert states["Windows"]["MaxConcurrency"] > 0


def test_backfill_asl_lands_every_window_once_under_the_run_date(bucket, lambda_invoke):
    machine = json.loads(BACKFILL_ASL)
    execution_input = {"source_id": "core_banking", "table": "transactions", "windows": 3,
                       "partition_date": "2026-11-02", "config": lambda_invoke.config}
    run_states(machine, execution_input, lambda_invoke, execution_context())

    assert [e["mode"] for e in lambda_invoke.events] == ["plan", "backfill", "backfill", "backfill"]
    assert {e["partition_date"] for e in lambda_invoke.events} == {"2026-11-02"}
    landed = [r for f in files(bucket) for r in pq.read_table(f).to_pylist()]
    assert ids(landed) == [1, 2, 3, 4, 5, 6, 7]
    assert partitions(bucket) == {"year=2026/month=11/day=02/mode=backfill"}


def test_backfill_asl_without_a_partition_date_dates_the_run_by_the_execution_start(bucket, lambda_invoke):
    machine = json.loads(BACKFILL_ASL)
    execution_input = {"source_id": "core_banking", "table": "transactions", "windows": 2,
                       "config": lambda_invoke.config}
    run_states(machine, execution_input, lambda_invoke, execution_context("2026-11-03T23:59:59.123Z"))
    assert {e["partition_date"] for e in lambda_invoke.events} == {"2026-11-03"}
    assert partitions(bucket) == {"year=2026/month=11/day=03/mode=backfill"}


@pytest.fixture
def lambda_invoke(tmp_path: Path, bucket: Path, pipelines_dir: str, monkeypatch):
    """The data source's shared function (no CONFIG_JSON, no CONFIG_URI): the config arrives in each event."""
    monkeypatch.setenv("DLT_DATA_DIR", pipelines_dir)
    monkeypatch.delenv("CONFIG_JSON", raising=False)
    monkeypatch.delenv("CONFIG_URI", raising=False)
    db = SourceDB(tmp_path / "source.sqlite")
    db.insert(*[(i, f"2026-11-20 08:00:{i:02d}", "JHB", i) for i in range(1, 8)])
    events = []

    def invoke(event: dict, function_name: str) -> dict:
        assert function_name == FUNCTION_ARN
        events.append(event)
        return json.loads(json.dumps(handler(event, None)))

    invoke.events = events
    invoke.config = {
        "pipeline_name": "core_banking__transactions_parallel",
        "dataset_name": "core_banking",
        "bucket_url": bucket.as_uri(),
        "connection": {"dialect": "sqlite", "path": str(db.path)},
        "tables": [{"name": "transactions", "table": "Transactions", "primary_key": ["TransactionId"],
                    "cursor": {"column": "TransactionId", "type": "integer", "initial_value": 1}}],
    }
    return invoke


def test_config_is_in_every_lambda_payload():
    for name in ("db_snapshot.asl.json.tftpl", "db_backfill.asl.json.tftpl"):
        machine = json.loads(render(name))

        def payloads(states):
            for state in states.values():
                if state["Type"] == "Task":
                    yield state["Parameters"]["Payload"]
                if state["Type"] == "Map":
                    yield from payloads(state["ItemProcessor"]["States"])

        found = list(payloads(machine["States"]))
        assert len(found) >= 2
        assert all(p["config.$"] == "$.config" for p in found), name


def test_snapshot_asl_runs_on_inline_config_alone(bucket, lambda_invoke):
    machine = json.loads(render("db_snapshot.asl.json.tftpl"))
    execution_input = {"source_id": "core_banking", "table": "transactions", "page_size": 3,
                       "config": lambda_invoke.config}
    run_states(machine, execution_input, lambda_invoke)

    assert [e["mode"] for e in lambda_invoke.events] == ["plan", "full", "full", "full", "finalize"]
    assert all(e["config"] == lambda_invoke.config for e in lambda_invoke.events)
    landed = [r for f in files(bucket) for r in pq.read_table(f).to_pylist()]
    assert ids(landed) == [1, 2, 3, 4, 5, 6, 7]
    assert list((bucket / "core_banking" / "_manifests" / "transactions").glob("*.json"))


def test_snapshot_asl_with_a_partition_date_keeps_config_too(bucket, lambda_invoke):
    machine = json.loads(render("db_snapshot.asl.json.tftpl"))
    execution_input = {"source_id": "core_banking", "table": "transactions", "page_size": 4,
                       "partition_date": "2026-11-02", "config": lambda_invoke.config}
    run_states(machine, execution_input, lambda_invoke)
    assert all("config" in e for e in lambda_invoke.events)
    assert partitions(bucket) == {"year=2026/month=11/day=02/mode=full"}


def test_backfill_asl_runs_on_inline_config_alone(bucket, lambda_invoke):
    machine = json.loads(render("db_backfill.asl.json.tftpl"))
    execution_input = {"source_id": "core_banking", "table": "transactions", "windows": 3,
                       "partition_date": "2026-11-02", "config": lambda_invoke.config}
    run_states(machine, execution_input, lambda_invoke)

    assert [e["mode"] for e in lambda_invoke.events] == ["plan", "backfill", "backfill", "backfill"]
    assert all(e["config"] == lambda_invoke.config for e in lambda_invoke.events)
    landed = [r for f in files(bucket) for r in pq.read_table(f).to_pylist()]
    assert ids(landed) == [1, 2, 3, 4, 5, 6, 7]
    assert partitions(bucket) == {"year=2026/month=11/day=02/mode=backfill"}
