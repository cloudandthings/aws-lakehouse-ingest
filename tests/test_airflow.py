"""The Airflow scaffolding in airflow/ (docs/orchestration/airflow.md).

`ingest_needed` is plain Python and runs everywhere; the DagBag tests need the airflow group
(`mise run test:airflow`) and skip without it.
"""

from __future__ import annotations

import sys
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "airflow"))

from lake_airflow import ingest_needed  # noqa: E402


def utc_today() -> date:
    return datetime.now(UTC).date()


def test_ingest_runs_for_today_utc():
    assert ingest_needed(utc_today().isoformat()) is True


def test_ingest_skips_a_past_run_date():
    assert ingest_needed((utc_today() - timedelta(days=1)).isoformat()) is False


def test_force_ingest_runs_a_past_run_date():
    assert ingest_needed((utc_today() - timedelta(days=3)).isoformat(), force_ingest=True) is True


@pytest.mark.parametrize(("rendered", "runs"), [("True", True), ("False", False), ("true", True), ("false", False)])
def test_force_ingest_rendered_by_jinja(rendered, runs):
    """The manual DAG passes `{{ params.force_ingest }}`: Jinja renders the boolean param as text."""
    assert ingest_needed((utc_today() - timedelta(days=3)).isoformat(), force_ingest=rendered) is runs


@pytest.mark.parametrize(("run_date", "force_ingest"), [("2026-13-01", False), ("", False), ("2026-11-01", "yes")])
def test_unreadable_arguments_fail_the_task(run_date, force_ingest):
    """A typo must fail the run, not silently skip (or force) ingestion."""
    with pytest.raises(ValueError):
        ingest_needed(run_date, force_ingest=force_ingest)
