"""Callables the generated pipeline DAGs name by dotted path (docs/orchestration/design.md O5).

Deployed next to the DAG YAML, so `lake_airflow` imports from the DAGs folder. Plain Python: it
imports nothing from Airflow, so it is unit-tested without it (tests/test_airflow.py).
"""

from __future__ import annotations

from datetime import UTC, date, datetime


def ingest_needed(run_date: str, force_ingest: bool | str = False) -> bool:
    """The `ingest_needed` short-circuit: ingest only when `run_date` is today (UTC), or when forced.

    A past `run_date` re-runs silver only: an incremental ingest now would land today's changes
    under the old date. False skips `ingest`; the silver tasks still run (`trigger_rule: none_failed`).
    """
    return _flag(force_ingest) or date.fromisoformat(run_date) == datetime.now(UTC).date()


def _flag(value: bool | str) -> bool:
    return bool(value)
