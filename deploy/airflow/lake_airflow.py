"""Callables the generated pipeline DAGs name by dotted path (docs/orchestration/design.md O5, O6, O16).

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
    return _flag(force_ingest, "force_ingest") or is_today


def ingest_route(
    mode: str,
    windows: Any = None,
    tables: Any = None,
    window_start: Any = None,
    window_end: Any = None,
    loop: bool | str = False,
    page_size: Any = None,
) -> str:
    """The branch after `ingest_needed`: `ingest` (one invocation of the function) unless one of these applies.

    - `ingest_windows` (start the windowed-backfill state machine) when `windows` is set: a db
      pipeline's main DAG, or the source's manual DAG, rendered only with that state machine.
    - `ingest_snapshot` (start the paged-snapshot state machine) for a full run with `page_size`: a
      db pipeline's main DAG, rendered only with that state machine. For any other mode `page_size`
      is ignored, as `loop` is: a schedule's page_size is the param's default for every run.
    - `ingest_loop` (start the drain loop) for an incremental run of a pipeline whose schedule has
      `loop` (docs/orchestration/design.md O16). Any other mode invokes the function once: the drain
      loop re-invokes until a run lands nothing, which a full or backfill run never stops doing.

    The arguments are the params as Jinja renders them with `tojson` (or the values themselves). The
    backfill state machine plans one table's whole cursor range into `windows` windows
    (docs/db/modes.md), so it needs `mode` backfill, exactly one table (a pipeline is one: its route
    passes no `tables`) and no `window_start`/`window_end`; anything else fails the task.
    """
    count = _json(windows)
    if count is not None:
        return _windows_route(mode, count, windows, tables, window_start, window_end)
    if mode == "full" and _json(page_size) is not None:
        size = _json(page_size)
        if not _positive_int(size):
            raise ValueError(f"page_size must be a positive integer (rows per page), got {page_size!r}")
        return "ingest_snapshot"
    return "ingest_loop" if _flag(loop, "loop") and mode == "incremental" else "ingest"


def _windows_route(mode: str, count: Any, windows: Any, tables: Any, window_start: Any, window_end: Any) -> str:
    if mode != "backfill":
        raise ValueError(f"windows needs mode backfill, got mode {mode!r}")
    if not _positive_int(count):
        raise ValueError(f"windows must be a positive integer, got {windows!r}")
    if tables is not None:  # the source's manual DAG renders its tables; a pipeline passes none
        names = _json(tables)
        if not isinstance(names, list) or len(names) != 1:
            raise ValueError(f"a windowed backfill runs exactly one table: set tables to one table, got {names!r}")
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
