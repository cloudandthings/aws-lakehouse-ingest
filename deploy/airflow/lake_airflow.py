"""Callables the generated pipeline DAGs name by dotted path (docs/orchestration/design.md O5, O6).

Deployed next to the DAG YAML, so `lake_airflow` imports from the DAGs folder. Plain Python: it
imports nothing from Airflow, so it is unit-tested without it (tests/orchestration/test_airflow.py).
"""

from __future__ import annotations

import json
from datetime import UTC, date, datetime
from typing import Any


def ingest_needed(run_date: str, force_ingest: bool | str = False) -> bool:
    """The `ingest_needed` short-circuit: ingest only when `run_date` is today (UTC), or when forced.

    A past `run_date` re-runs silver only: an incremental ingest now would land today's changes
    under the old date. False skips `ingest`; the silver tasks still run (`trigger_rule: none_failed`).
    """
    is_today = date.fromisoformat(run_date) == datetime.now(UTC).date()
    return _flag(force_ingest) or is_today


def ingest_route(mode: str, windows: Any, tables: Any, window_start: Any = None, window_end: Any = None) -> str:
    """The manual DAG's branch after `ingest_needed`, rendered only for a pipeline with a windowed-backfill
    state machine: `ingest_windows` (start it) when `windows` is set, else `ingest` (one invocation).

    The arguments are the params as Jinja renders them with `tojson` (or the values themselves). The
    state machine plans one table's whole cursor range into `windows` windows (docs/db/modes.md), so it
    needs `mode` backfill, exactly one table and no `window_start`/`window_end`; anything else fails the task.
    """
    count = _json(windows)
    if count is None:
        return "ingest"
    if mode != "backfill":
        raise ValueError(f"windows needs mode backfill, got mode {mode!r}")
    if not isinstance(count, int) or isinstance(count, bool) or count < 1:
        raise ValueError(f"windows must be a positive integer, got {windows!r}")
    names = _json(tables)
    if not isinstance(names, list) or len(names) != 1:
        raise ValueError(f"a windowed backfill runs exactly one table: set tables to one table, got {names!r}")
    if _json(window_start) is not None or _json(window_end) is not None:
        raise ValueError("windows plans the table's whole cursor range: leave window_start and window_end empty")
    return "ingest_windows"


def _json(value: Any) -> Any:
    """A param rendered with `| tojson` (text), or the value itself."""
    return json.loads(value) if isinstance(value, str) else value


def _flag(value: bool | str) -> bool:
    """A boolean param, or the text Jinja renders it as (`{{ params.force_ingest }}` gives "True")."""
    if isinstance(value, bool):
        return value
    text = str(value).strip().lower()
    if text not in ("true", "false"):
        raise ValueError(f"force_ingest must be true or false, got {value!r}")
    return text == "true"
