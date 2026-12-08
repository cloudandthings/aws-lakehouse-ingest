"""A small Amazon States Language interpreter for the state machines the Terraform modules render
(tests/db/test_db_asl.py: the db paged-snapshot and windowed-backfill templates;
tests/orchestration/test_drain_loop.py and the bronze handler tests that drain through it: the
drain loop, rendered by `drain_loop` with the execution input `ingest_loop_input` gives).

Only the subset those use: Task on `lambda:invoke` (the `invoke(payload, function_name)` callback
stands in for Lambda), Map, Pass (`Parameters` or `Result`), Succeed, Fail (raises `StatesFailed`),
Choice on `IsPresent`, `BooleanEquals` and `NumericGreaterThanEquals`, JSONPath
`Parameters`/`ItemSelector`/`ResultSelector`/`ResultPath`, `$$.Execution.StartTime`, and the
intrinsics `States.Array`, `States.StringSplit`, `States.ArrayGetItem`, `States.JsonMerge`
(shallow) and `States.MathAdd`, nested. Retry and Catch are not simulated.
"""

from __future__ import annotations

import json
import re
from datetime import UTC, datetime
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
DRAIN_LOOP = ROOT / "terraform" / "modules" / "_internal" / "drain_loop" / "templates" / "loop.asl.json.tftpl"


class StatesFailed(Exception):
    """A Fail state ended the execution: `error` is its Error."""

    def __init__(self, error: str, cause: str = ""):
        super().__init__(f"{error}: {cause}")
        self.error = error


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


def _json_merge(first: dict, second: dict, deep: bool) -> dict:
    assert deep is False, "only a shallow States.JsonMerge is simulated"
    return {**first, **second}


INTRINSICS = {
    "States.Array": lambda *values: list(values),
    "States.StringSplit": lambda text, delimiters: [s for s in re.split(f"[{re.escape(delimiters)}]", text) if s],
    "States.ArrayGetItem": lambda array, index: array[index],
    "States.JsonMerge": _json_merge,
    "States.MathAdd": lambda a, b: a + b,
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
    """A `.$` value: a path, an intrinsic call (arguments evaluated first), a 'string' or a JSON literal."""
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


def matches(rule: dict, data) -> bool:
    [operator] = set(rule) - {"Variable", "Next"}
    if operator == "IsPresent":
        return is_present(rule["Variable"], data) == rule["IsPresent"]
    value = resolve(rule["Variable"], data, {})
    if operator == "BooleanEquals":
        return value is rule["BooleanEquals"]
    if operator == "NumericGreaterThanEquals":
        return value >= rule["NumericGreaterThanEquals"]
    raise AssertionError(f"choice rule {rule} is not simulated")


def choose(state: dict, data) -> str:
    for rule in state["Choices"]:
        if matches(rule, data):
            return rule["Next"]
    return state["Default"]


def with_result(data, result, result_path: str | None):
    if result_path is None or result_path == "$":
        return result
    assert re.fullmatch(r"\$\.[A-Za-z_]+", result_path), result_path
    return {**data, result_path[2:]: result}


def run_states(machine: dict, data, invoke, context: dict | None = None):
    """Run `machine` on input `data`; `invoke(payload, function_name)` returns a Lambda's response."""
    context = context or execution_context()
    name = machine["StartAt"]
    while True:
        state = machine["States"][name]
        kind = state["Type"]
        if kind == "Task":
            assert state["Resource"] == "arn:aws:states:::lambda:invoke"
            params = evaluate(state["Parameters"], data, context)
            result = {"Payload": invoke(params["Payload"], params["FunctionName"]), "StatusCode": 200}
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
            if "Parameters" in state:
                result = evaluate(state["Parameters"], data, context)
            else:
                result = state.get("Result", data)
            data = with_result(data, result, state.get("ResultPath", "$"))
        elif kind == "Choice":
            name = choose(state, data)
            continue
        elif kind == "Succeed":
            return data
        elif kind == "Fail":
            raise StatesFailed(state["Error"], state.get("Cause", ""))
        else:
            raise AssertionError(f"state {name}: type {kind} is not simulated")
        if state.get("End"):
            return data
        name = state["Next"]


def drain_loop(function_name: str, function_arn: str, max_iterations: int) -> dict:
    """The drain loop template as the drain_loop module's templatefile renders it."""
    text = DRAIN_LOOP.read_text()
    assert "%{" not in text
    for name, value in {
        "function_name": function_name,
        "function_arn": function_arn,
        "max_loop_iterations": str(max_iterations),
        "partition": "aws",
    }.items():
        text = text.replace("${" + name + "}", value)
    assert "${" not in text
    return json.loads(text)


def ingest_loop_input(fixture: str, run_date: str = "2026-11-30") -> dict:
    """The ingest_loop input of a DAG fixture's (tests/fixtures/dags/) main DAG as Airflow renders it for an
    incremental run."""
    dag = yaml.safe_load((ROOT / "tests" / "fixtures" / "dags" / f"{fixture}.yaml").read_text())[fixture]
    [task] = [t for t in dag["tasks"] if t["task_id"] == "ingest_loop"]
    rendered = task["state_machine_input"]
    for template, value in {
        "{{ params.mode }}": "incremental",
        "{{ params.window_start | tojson }}": "null",
        "{{ params.window_end | tojson }}": "null",
        "{{ (params.run_date or dag_run.run_after.strftime('%Y-%m-%d')) }}": run_date,
        "{% raw %}": "",
        "{% endraw %}": "",
    }.items():
        rendered = rendered.replace(template, value)
    assert "{{" not in rendered and "{%" not in rendered
    return json.loads(rendered)
