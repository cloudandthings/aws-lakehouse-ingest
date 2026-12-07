"""The drain loop (terraform/modules/_internal/drain_loop/templates/loop.asl.json.tftpl), as the
module renders it, run by the ASL interpreter in tests/asl.py on the execution input a pipeline's
ingest_loop task sends (tests/fixtures/dags/, which the pipeline tftests assert the module renders):
a standard pipeline's drains the data source's shared function, a custom-ingestion pipeline's the
function its input names (docs/orchestration/design.md O16, "Custom ingestion").
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest
import yaml
from asl import StatesFailed, execution_context, run_states

ROOT = Path(__file__).resolve().parents[2]
TEMPLATE = ROOT / "terraform" / "modules" / "_internal" / "drain_loop" / "templates" / "loop.asl.json.tftpl"
SHARED = "arn:aws:lambda:eu-west-1:123456789012:function:bronze-api-vendor"
CUSTOM = "arn:aws:lambda:eu-west-1:123456789012:function:vendor-orders-ingest"
MAX_ITERATIONS = 5


def loop_machine() -> dict:
    """The template as the drain_loop module's templatefile renders it for the shared function."""
    text = TEMPLATE.read_text()
    assert "%{" not in text
    for name, value in {
        "function_name": "bronze-api-vendor",
        "function_arn": SHARED,
        "max_loop_iterations": str(MAX_ITERATIONS),
        "partition": "aws",
    }.items():
        text = text.replace("${" + name + "}", value)
    assert "${" not in text
    return json.loads(text)


def execution_input(fixture: str, **params) -> dict:
    """A DAG fixture's ingest_loop input as Airflow renders it for an incremental run on 2026-11-30."""
    [dag] = yaml.safe_load((ROOT / "tests" / "fixtures" / "dags" / f"{fixture}.yaml").read_text()).values()
    [task] = [t for t in dag["tasks"] if t["task_id"] == "ingest_loop"]
    rendered = task["state_machine_input"]
    for template, value in {
        "{{ params.mode }}": "incremental",
        "{{ params.window_start | tojson }}": "null",
        "{{ params.window_end | tojson }}": "null",
        "{{ (params.run_date or dag_run.run_after.strftime('%Y-%m-%d')) }}": params.get("run_date", "2026-11-30"),
        "{% raw %}": "",
        "{% endraw %}": "",
    }.items():
        rendered = rendered.replace(template, value)
    assert "{{" not in rendered and "{%" not in rendered
    return json.loads(rendered)


class Function:
    """Lambda as the loop sees it: the time budget cuts each invocation short until the source is drained.

    Every invocation lands rows, the drained one too (a `lag` window or an inclusive `since`
    re-lands the boundary on every run): row counts never decide, `cut_short` does.
    """

    def __init__(self, drained_after: int | None):
        self.drained_after = drained_after
        self.calls: list[tuple[str, dict]] = []

    def __call__(self, payload: dict, function_name: str) -> dict:
        self.calls.append((function_name, payload))
        drained = self.drained_after is not None and len(self.calls) >= self.drained_after
        return {"load_ids": [f"load-{len(self.calls)}"], "time_limited": True, "cut_short": not drained}


def test_a_custom_pipelines_loop_drains_its_own_function():
    machine, given = loop_machine(), execution_input("vendor__orders_custom")
    function = Function(drained_after=3)

    run_states(machine, given, function, execution_context())

    assert [name for name, _ in function.calls] == [CUSTOM] * 3
    assert all(event == given["event"] for _, event in function.calls)
    assert given["event"] == {
        "source_id": "vendor",
        "table": "orders_custom",
        "bronze_root": "s3://example-bronze-bucket/bronze",
        "mode": "incremental",
        "window_start": None,
        "window_end": None,
        "partition_date": "2026-11-30",
        "config": {"tenant": "acme", "token": {"secret_id": "ingest/vendor", "key": "api_token"}, "pages": [1, 2]},
    }


def test_a_standard_pipelines_loop_drains_the_shared_function():
    machine, given = loop_machine(), execution_input("vendor__orders_raw")
    function = Function(drained_after=2)

    run_states(machine, given, function, execution_context())

    assert "function" not in given
    assert [name for name, _ in function.calls] == [SHARED] * 2
    assert all(event == given["event"] for _, event in function.calls)
    assert given["event"]["config"]["pipeline_name"] == "vendor__orders_raw"


def test_an_event_without_a_run_date_is_dated_by_the_execution_start():
    machine, given = loop_machine(), execution_input("vendor__orders_custom")
    del given["event"]["partition_date"]
    function = Function(drained_after=2)

    run_states(machine, given, function, execution_context("2026-11-30T23:59:59.123Z"))

    assert {event["partition_date"] for _, event in function.calls} == {"2026-11-30"}


def test_a_run_that_lands_rows_but_was_not_cut_short_ends_the_loop():
    machine, given = loop_machine(), execution_input("vendor__orders_raw")
    function = Function(drained_after=1)

    run_states(machine, given, function, execution_context())

    assert len(function.calls) == 1


def test_a_function_that_never_drains_fails_the_execution():
    machine, given = loop_machine(), execution_input("vendor__orders_custom")
    function = Function(drained_after=None)

    with pytest.raises(StatesFailed) as failed:
        run_states(machine, given, function, execution_context())

    assert failed.value.error == "MaxIterationsReached"
    assert len(function.calls) == MAX_ITERATIONS
