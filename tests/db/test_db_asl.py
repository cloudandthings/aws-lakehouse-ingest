"""bronze_db: the paged-snapshot and windowed-backfill state machines, as the bronze_db Terraform module
renders them from terraform/modules/_internal/bronze_db/templates/*.asl.json.tftpl, drive the real handler
end to end.

A small interpreter runs the ASL against the handler with a SQLite source:
only the subset the example uses (Task on `lambda:invoke`, Map, Pass, Succeed,
Choice on `IsPresent`, JSONPath `Parameters`/`ItemSelector`/`ResultSelector`/`ResultPath`,
`$$.Execution.StartTime`, and the intrinsics `States.Array`, `States.StringSplit` and
`States.ArrayGetItem`, nested). Retry and Catch are not simulated. Because every Lambda
payload goes through the handler, the ASL can only use event shapes the
handler accepts.
"""

from __future__ import annotations

import json
import re
from datetime import UTC, datetime
from pathlib import Path

import pyarrow.parquet as pq
import pytest
from test_db_incremental import SourceDB, files, ids

from bronze.db.handler import handler

TEMPLATES = Path(__file__).resolve().parents[2] / "terraform" / "modules" / "_internal" / "bronze_db" / "templates"
FUNCTION_ARN = "arn:aws:lambda:eu-west-1:123456789012:function:bronze-db-core-banking-parallel"


def render(template: str, forward_config: bool = False) -> str:
    """The template as Terraform's templatefile renders it, with the module's default MaxConcurrency.

    `forward_config` is the module's switch: the `%{ if forward_config }...%{ endif }` blocks stay or go."""
    text = (TEMPLATES / template).read_text()
    keep = (lambda m: m[1]) if forward_config else ""
    text = re.sub(r"%\{ if forward_config \}(.*?)%\{ endif \}", keep, text, flags=re.S)
    assert "%{" not in text
    return text.replace("${function_arn}", FUNCTION_ARN).replace("${max_concurrency}", "4")


ASL = render("db_snapshot.asl.json.tftpl")


def resolve(path: str, data, context: dict):
    """A JSONPath subset: `$`, `$$`, `.key` steps and `[*]` (which maps, then flattens one level)."""
    root, rest = (context, path[2:]) if path.startswith("$$") else (data, path[1:])
    values, many = [root], False
    for step in re.findall(r"\.[^.\[]+|\[\*\]", rest):
        if step == "[*]":
            values, many = [item for v in values for item in v], True
        else:
            values = [v[step[1:]] for v in values]
    return values if many else values[0]


INTRINSICS = {
    "States.Array": lambda *values: list(values),
    "States.StringSplit": lambda text, delimiters: [s for s in re.split(f"[{re.escape(delimiters)}]", text) if s],
    "States.ArrayGetItem": lambda array, index: array[index],
}


def arguments(text: str) -> list[str]:
    """Split intrinsic arguments on top-level commas (not inside quotes or nested calls)."""
    args, depth, quoted, start = [], 0, False, 0
    for i, char in enumerate(text):
        if char == "'":
            quoted = not quoted
        elif not quoted and char in "()":
            depth += 1 if char == "(" else -1
        elif not quoted and char == "," and depth == 0:
            args.append(text[start:i])
            start = i + 1
    return [*args, text[start:]] if text.strip() else args


def expression(text: str, data, context: dict):
    """A `.$` value: a path, an intrinsic call (arguments evaluated first), a 'string' or a number."""
    text = text.strip()
    call = re.fullmatch(r"(States\.\w+)\((.*)\)", text, re.DOTALL)
    if call:
        name, args = call.groups()
        assert name in INTRINSICS, f"intrinsic {name} is not simulated"
        return INTRINSICS[name](*(expression(a, data, context) for a in arguments(args)))
    if text.startswith("'"):
        return text[1:-1]
    if text.startswith("$"):
        return resolve(text, data, context)
    return json.loads(text)


def evaluate(template, data, context: dict):
    """Apply a Parameters-style template: keys ending in `.$` take a path or an intrinsic."""
    if not isinstance(template, dict):
        return template
    out = {}
    for key, value in template.items():
        if key.endswith(".$"):
            out[key[:-2]] = expression(value, data, context)
        else:
            out[key] = evaluate(value, data, context)
    return out


def execution_context(start_time: str | None = None) -> dict:
    """The `$$` context object of an execution started at `start_time` (now, by default)."""
    return {"Execution": {"StartTime": start_time or f"{datetime.now(UTC):%Y-%m-%dT%H:%M:%S.%f}"[:-3] + "Z"}}


def is_present(path: str, data) -> bool:
    try:
        resolve(path, data, {})
    except (KeyError, TypeError):
        return False
    return True


def choose(state: dict, data) -> str:
    for rule in state["Choices"]:
        assert set(rule) == {"Variable", "IsPresent", "Next"}, f"choice rule {rule} is not simulated"
        if is_present(rule["Variable"], data) == rule["IsPresent"]:
            return rule["Next"]
    return state["Default"]


def with_result(data, result, result_path: str | None):
    if result_path is None:
        return result
    assert re.fullmatch(r"\$\.[A-Za-z_]+", result_path), result_path
    return {**data, result_path[2:]: result}


def run_states(machine: dict, data, invoke, context: dict | None = None):
    context = context or execution_context()
    name = machine["StartAt"]
    while True:
        state = machine["States"][name]
        kind = state["Type"]
        if kind == "Task":
            assert state["Resource"] == "arn:aws:states:::lambda:invoke"
            params = evaluate(state["Parameters"], data, context)
            result = {"Payload": invoke(params["Payload"]), "StatusCode": 200}
            if "ResultSelector" in state:
                result = evaluate(state["ResultSelector"], result, context)
            data = with_result(data, result, state.get("ResultPath"))
        elif kind == "Map":
            assert isinstance(state["MaxConcurrency"], int) and state["MaxConcurrency"] > 0
            items = resolve(state["ItemsPath"], data, context)
            results = []
            for index, item in enumerate(items):
                item_context = context | {"Map": {"Item": {"Index": index, "Value": item}}}
                item_input = evaluate(state["ItemSelector"], data, item_context) if "ItemSelector" in state else item
                results.append(run_states(state["ItemProcessor"], item_input, invoke, item_context))
            data = with_result(data, results, state.get("ResultPath"))
        elif kind == "Pass":
            data = evaluate(state["Parameters"], data, context) if "Parameters" in state else data
        elif kind == "Choice":
            name = choose(state, data)
            continue
        elif kind == "Succeed":
            return data
        else:
            raise AssertionError(f"state {name}: type {kind} is not simulated")
        if state.get("End"):
            return data
        name = state["Next"]


@pytest.fixture
def lambda_invoke(tmp_path: Path, bucket: Path, pipelines_dir: str, monkeypatch):
    """The Lambda function the ASL calls: the handler, with config "core_banking_snapshot" from CONFIG_URI."""
    monkeypatch.setenv("DLT_DATA_DIR", pipelines_dir)
    db = SourceDB(tmp_path / "source.sqlite")
    db.insert(*[(i, f"2026-11-20 08:00:{i:02d}", "JHB", i) for i in range(1, 8)])
    config_dir = tmp_path / "configs"
    config_dir.mkdir()
    monkeypatch.setenv("CONFIG_URI", config_dir.as_uri())
    (config_dir / "core_banking_snapshot.json").write_text(json.dumps({
        "pipeline_name": "core_banking_snapshot",  # never the incremental's pipeline name
        "dataset_name": "core_banking",
        "bucket_url": bucket.as_uri(),
        "connection": {"dialect": "sqlite", "path": str(db.path)},
        "tables": [{"name": "transactions", "table": "Transactions", "primary_key": ["TransactionId"]}],
    }))
    backfill = json.loads((config_dir / "core_banking_snapshot.json").read_text())
    backfill["pipeline_name"] = "core_banking_backfill"
    backfill["tables"][0]["cursor"] = {"column": "TransactionId", "type": "integer", "initial_value": 1}
    (config_dir / "core_banking_backfill.json").write_text(json.dumps(backfill))
    events = []

    def invoke(event: dict) -> dict:
        events.append(event)
        return json.loads(json.dumps(handler(event, None)))  # what Lambda would hand back: JSON

    invoke.events = events
    return invoke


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
        "source_id": "core_banking_snapshot", "table": "transactions", "page_size": 3, "partition_date": "2026-11-02"
    }
    run_states(machine, execution_input, lambda_invoke, execution_context())
    dated = [e["mode"] for e in lambda_invoke.events if e.get("partition_date") == "2026-11-02"]
    assert dated == ["plan", "full", "full", "full"]
    assert partitions(bucket) == {"year=2026/month=11/day=02/mode=full"}


def test_example_asl_without_a_partition_date_dates_the_run_by_the_execution_start(bucket, lambda_invoke):
    machine = json.loads(ASL)
    execution_input = {"source_id": "core_banking_snapshot", "table": "transactions", "page_size": 3}
    run_states(machine, execution_input, lambda_invoke, execution_context("2026-11-03T23:59:59.123Z"))
    assert {e.get("partition_date") for e in lambda_invoke.events if e["mode"] != "finalize"} == {"2026-11-03"}
    assert partitions(bucket) == {"year=2026/month=11/day=03/mode=full"}


def test_example_asl_snapshots_a_table_through_the_handler(bucket, lambda_invoke):
    machine = json.loads(ASL)
    execution_input = {"source_id": "core_banking_snapshot", "table": "transactions", "page_size": 3}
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
    execution_input = {"source_id": "core_banking_backfill", "table": "transactions", "windows": 3,
                       "partition_date": "2026-11-02"}
    run_states(machine, execution_input, lambda_invoke, execution_context())

    assert [e["mode"] for e in lambda_invoke.events] == ["plan", "backfill", "backfill", "backfill"]
    assert {e["partition_date"] for e in lambda_invoke.events} == {"2026-11-02"}
    landed = [r for f in files(bucket) for r in pq.read_table(f).to_pylist()]
    assert ids(landed) == [1, 2, 3, 4, 5, 6, 7]
    assert partitions(bucket) == {"year=2026/month=11/day=02/mode=backfill"}


def test_backfill_asl_without_a_partition_date_dates_the_run_by_the_execution_start(bucket, lambda_invoke):
    machine = json.loads(BACKFILL_ASL)
    execution_input = {"source_id": "core_banking_backfill", "table": "transactions", "windows": 2}
    run_states(machine, execution_input, lambda_invoke, execution_context("2026-11-03T23:59:59.123Z"))
    assert {e["partition_date"] for e in lambda_invoke.events} == {"2026-11-03"}
    assert partitions(bucket) == {"year=2026/month=11/day=03/mode=backfill"}


@pytest.fixture
def inline_invoke(tmp_path: Path, bucket: Path, pipelines_dir: str, monkeypatch):
    """The shared function with no CONFIG_JSON and no CONFIG_URI: the config arrives in each event."""
    monkeypatch.setenv("DLT_DATA_DIR", pipelines_dir)
    monkeypatch.delenv("CONFIG_JSON", raising=False)
    monkeypatch.delenv("CONFIG_URI", raising=False)
    db = SourceDB(tmp_path / "source.sqlite")
    db.insert(*[(i, f"2026-11-20 08:00:{i:02d}", "JHB", i) for i in range(1, 8)])
    events = []

    def invoke(event: dict) -> dict:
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


def test_forwarding_off_renders_the_templates_unchanged():
    for name in ("db_snapshot.asl.json.tftpl", "db_backfill.asl.json.tftpl"):
        assert "config" not in json.dumps(json.loads(render(name))["States"])


def test_forwarding_on_puts_config_in_every_lambda_payload():
    for name in ("db_snapshot.asl.json.tftpl", "db_backfill.asl.json.tftpl"):
        text = render(name, forward_config=True)
        machine = json.loads(text)

        def payloads(states):
            for state in states.values():
                if state["Type"] == "Task":
                    yield state["Parameters"]["Payload"]
                if state["Type"] == "Map":
                    yield from payloads(state["ItemProcessor"]["States"])

        found = list(payloads(machine["States"]))
        assert len(found) >= 2
        assert all(p["config.$"] == "$.config" for p in found), name


def test_snapshot_asl_runs_on_inline_config_alone(bucket, inline_invoke):
    machine = json.loads(render("db_snapshot.asl.json.tftpl", forward_config=True))
    execution_input = {"source_id": "core_banking", "table": "transactions", "page_size": 3,
                       "config": inline_invoke.config}
    run_states(machine, execution_input, inline_invoke)

    assert [e["mode"] for e in inline_invoke.events] == ["plan", "full", "full", "full", "finalize"]
    assert all(e["config"] == inline_invoke.config for e in inline_invoke.events)
    landed = [r for f in files(bucket) for r in pq.read_table(f).to_pylist()]
    assert ids(landed) == [1, 2, 3, 4, 5, 6, 7]
    assert list((bucket / "core_banking" / "_manifests" / "transactions").glob("*.json"))


def test_snapshot_asl_with_a_partition_date_keeps_config_too(bucket, inline_invoke):
    machine = json.loads(render("db_snapshot.asl.json.tftpl", forward_config=True))
    execution_input = {"source_id": "core_banking", "table": "transactions", "page_size": 4,
                       "partition_date": "2026-11-02", "config": inline_invoke.config}
    run_states(machine, execution_input, inline_invoke)
    assert all("config" in e for e in inline_invoke.events)
    assert partitions(bucket) == {"year=2026/month=11/day=02/mode=full"}


def test_backfill_asl_runs_on_inline_config_alone(bucket, inline_invoke):
    machine = json.loads(render("db_backfill.asl.json.tftpl", forward_config=True))
    execution_input = {"source_id": "core_banking", "table": "transactions", "windows": 3,
                       "partition_date": "2026-11-02", "config": inline_invoke.config}
    run_states(machine, execution_input, inline_invoke)

    assert [e["mode"] for e in inline_invoke.events] == ["plan", "backfill", "backfill", "backfill"]
    assert all(e["config"] == inline_invoke.config for e in inline_invoke.events)
    landed = [r for f in files(bucket) for r in pq.read_table(f).to_pylist()]
    assert ids(landed) == [1, 2, 3, 4, 5, 6, 7]
    assert partitions(bucket) == {"year=2026/month=11/day=02/mode=backfill"}
