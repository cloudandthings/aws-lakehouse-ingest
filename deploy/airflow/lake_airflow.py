"""Callables the generated pipeline DAGs name by dotted path (docs/orchestration/design.md O5, O6, O16),
and the builders a custom DAG uses to rebuild a pipeline's standard tasks from its spec (O19).

Deployed next to the DAG YAML, so `lake_airflow` imports from the DAGs folder. The callables are
plain Python, unit-tested without Airflow (tests/orchestration/test_airflow.py); the builders import
Airflow only when called.
"""

from __future__ import annotations

import importlib
import json
from datetime import date, datetime
from pathlib import Path
from typing import Any

# The scaffolding's DAG defaults, which dag-factory merges into every generated DAG.
DEFAULTS = Path(__file__).with_name("defaults.yml")


def ingest_needed(run_date: str, run_after: str, force_ingest: bool | str = False) -> bool:
    """The `ingest_needed` short-circuit: ingest unless `run_date` is earlier than the run's own date.

    `run_after` is the DAG run's `dag_run.run_after` (ISO 8601); its date is the run's own date, the
    same one `run_date` falls back to. Comparing with it rather than now keeps a run queued or retried
    past midnight ingesting. An explicitly earlier `run_date` re-runs silver only: an incremental
    ingest now would land today's changes under the old date. `force_ingest` ingests anyway. False
    skips `ingest`; the silver tasks still run (`trigger_rule: none_failed`).
    """
    requested = date.fromisoformat(run_date)
    own_date = datetime.fromisoformat(run_after).date()
    return _flag(force_ingest, "force_ingest") or requested >= own_date


def ingest_route(
    mode: str,
    windows: Any = None,
    window_start: Any = None,
    window_end: Any = None,
    loop: bool | str = False,
    page_size: Any = None,
) -> str:
    """The branch after `ingest_needed`: `ingest` (one invocation of the function) unless one of these applies.

    - `ingest_windows` (start the windowed-backfill state machine) when `windows` is set: a db
      pipeline's main DAG, rendered only with that state machine.
    - `ingest_snapshot` (start the paged-snapshot state machine) for a full run with `page_size`: a
      db pipeline's main DAG, rendered only with that state machine. For any other mode `page_size`
      is ignored, as `loop` is: a schedule's page_size is the param's default for every run.
    - `ingest_loop` (start the drain loop) for an incremental run of a pipeline whose schedule has
      `loop` (docs/orchestration/design.md O16). Any other mode invokes the function once: the drain
      loop re-invokes while the time budget cuts a run short, and the budget applies to incremental
      runs only, so a full or backfill run is always drained after one invocation.

    The arguments are the params as Jinja renders them with `tojson` (or the values themselves). The
    backfill state machine plans one table's whole cursor range into `windows` windows
    (docs/db/modes.md), so it needs `mode` backfill and no `window_start`/`window_end` (a pipeline is
    one table); anything else fails the task.
    """
    count = _json(windows)
    if count is not None:
        return _windows_route(mode, count, windows, window_start, window_end)
    size = _json(page_size)
    if mode == "full" and size is not None:
        if not _positive_int(size):
            raise ValueError(f"page_size must be a positive integer (rows per page), got {page_size!r}")
        return "ingest_snapshot"
    return "ingest_loop" if _flag(loop, "loop") and mode == "incremental" else "ingest"


def _windows_route(mode: str, count: Any, windows: Any, window_start: Any, window_end: Any) -> str:
    if mode != "backfill":
        raise ValueError(f"windows needs mode backfill, got mode {mode!r}")
    if not _positive_int(count):
        raise ValueError(f"windows must be a positive integer, got {windows!r}")
    if _json(window_start) is not None or _json(window_end) is not None:
        raise ValueError("windows plans the table's whole cursor range: leave window_start and window_end empty")
    return "ingest_windows"


def _positive_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value >= 1


def _json(value: Any) -> Any:
    """A param rendered with `| tojson` (text), or the value itself."""
    return json.loads(value) if isinstance(value, str) else value


def _flag(value: bool | str, name: str) -> bool:
    """A boolean param, or the text Jinja renders it as (`{{ params.force_ingest }}` gives "True")."""
    if isinstance(value, bool):
        return value
    text = str(value).strip().lower()
    if text not in ("true", "false"):
        raise ValueError(f"{name} must be true or false, got {value!r}")
    return text == "true"


# --- A custom DAG (docs/orchestration/design.md O19) -------------------------------------------


def pipeline_dag_args(spec_path: str | Path) -> dict[str, Any]:
    """Keyword arguments for `DAG(...)` that give a custom DAG the pipeline's standard main-DAG settings.

    From the spec Terraform writes beside the custom DAG (`<source_id>__<name>.json`): the DAG id,
    schedule, start date in the schedule's timezone, catchup, `max_active_runs`, description, tags
    and params, plus the `default_args` of `defaults.yml` beside this module, as dag-factory gives the
    generated DAGs. Override any of them with `{**pipeline_dag_args(spec), ...}`; the DAG id must stay.
    """
    import pendulum

    spec = _spec(spec_path)
    dag = spec["dag"]
    return {
        "dag_id": spec["dag_id"],
        "schedule": dag["schedule"],
        # As dag-factory reads start_date and timezone.
        "start_date": pendulum.parse(dag["start_date"]).replace(tzinfo=pendulum.timezone(dag["timezone"])),
        "catchup": dag["catchup"],
        "max_active_runs": dag["max_active_runs"],
        "is_paused_upon_creation": dag.get("is_paused_upon_creation", False),
        "description": dag["description"],
        "tags": list(dag["tags"]),
        "params": _build(dag["params"]),
        "default_args": _default_args(),
    }


def pipeline_tasks(dag: Any, spec_path: str | Path) -> dict[str, Any]:
    """Build the pipeline's standard tasks inside `dag` from its spec, and return them by task id.

    The same tasks the generated DAG has (`ingest_needed`, the route and ingest tasks, `silver__<name>`),
    with the same operators, arguments, pools and dependencies: the spec's task entries are the ones
    the generated YAML is built from, read the way dag-factory reads them. Add your own tasks around
    them (`sensor >> tasks["ingest_needed"]`, `tasks["silver__<name>"] >> notify`).

    `dag.dag_id` must be the spec's `<source_id>__<name>`. The spec's params the DAG does not declare
    are added to it, since the tasks' templates read them.
    """
    spec = _spec(spec_path)
    if dag.dag_id != spec["dag_id"]:
        expected = spec["dag_id"]
        raise ValueError(f"the DAG id must be {expected!r} (the pipeline's <source_id>__<name>), got {dag.dag_id!r}")
    for name, param in _build(spec["dag"]["params"]).items():
        if name not in dag.params:
            dag.params[name] = param
    tasks: dict[str, Any] = {}
    for entry in spec["tasks"]:
        kwargs = {k: _build(v) for k, v in entry.items() if k not in ("operator", "dependencies")}
        if isinstance(kwargs.get("python_callable"), str):
            kwargs["python_callable"] = _import(kwargs["python_callable"])
        tasks[entry["task_id"]] = _import(entry["operator"])(dag=dag, **kwargs)
    for entry in spec["tasks"]:
        for upstream in entry.get("dependencies", []):
            tasks[upstream] >> tasks[entry["task_id"]]
    return tasks


def _spec(path: str | Path) -> dict[str, Any]:
    return json.loads(Path(path).read_text())


def _default_args() -> dict[str, Any]:
    if not DEFAULTS.exists():
        return {}
    import yaml

    return _build((yaml.safe_load(DEFAULTS.read_text()) or {}).get("default_args", {}))


def _build(value: Any) -> Any:
    """A spec value with each `{"__type__": "<dotted class>", ...}` built from its other keys, as dag-factory does."""
    if isinstance(value, dict):
        built = {k: _build(v) for k, v in value.items() if k != "__type__"}
        return _import(value["__type__"])(**built) if "__type__" in value else built
    if isinstance(value, list):
        return [_build(v) for v in value]
    return value


def _import(dotted: str) -> Any:
    module, _, name = dotted.rpartition(".")
    return getattr(importlib.import_module(module), name)
