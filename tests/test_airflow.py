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


# --- The scaffolding in a DagBag (needs the airflow group) ------------------------------------

DEMO_DAG = """
demo__incremental:
  schedule: null
  start_date: "2026-01-01"
  catchup: false
  params:
    run_date: {__type__: airflow.sdk.Param, default: null, type: ["null", "string"]}
  tasks:
    - task_id: ingest_needed
      operator: airflow.providers.standard.operators.python.ShortCircuitOperator
      python_callable: lake_airflow.ingest_needed
      op_kwargs:
        run_date: "{{ (params.run_date or dag_run.run_after.strftime('%Y-%m-%d')) }}"
        force_ingest: false
      ignore_downstream_trigger_rules: false
    - task_id: silver__orders
      operator: airflow.providers.standard.operators.empty.EmptyOperator
      trigger_rule: none_failed
      dependencies: [ingest_needed]
"""


@pytest.fixture
def tf_configs(tmp_path, monkeypatch):
    pytest.importorskip("airflow")
    pytest.importorskip("dagfactory")
    # Never read the developer's ~/airflow; the script does the same for itself.
    monkeypatch.setenv("AIRFLOW_HOME", str(tmp_path / "airflow_home"))
    monkeypatch.syspath_prepend(str(ROOT / "scripts"))
    import tf_configs

    return tf_configs


@pytest.mark.airflow
def test_scaffolding_loads_a_pipeline_dag(tf_configs, tmp_path):
    dags, errors = tf_configs.load_dags({"demo": DEMO_DAG}, tmp_path / "dags")

    assert errors == []
    assert set(dags) == {"demo__incremental"}
    dag = dags["demo__incremental"]
    assert dag.get_task("ingest_needed").python_callable is ingest_needed
    assert dag.get_task("silver__orders").trigger_rule == "none_failed"
    assert dag.default_args["owner"] == "data-platform"  # from airflow/defaults.yml


@pytest.mark.airflow
def test_a_dag_dag_factory_cannot_build_is_an_error(tf_configs, tmp_path):
    """dag-factory logs a DAG it cannot build and carries on, so the DagBag alone has no import error."""
    broken = DEMO_DAG.replace("operators.empty.EmptyOperator", "operators.empty.NoSuchOperator")

    dags, errors = tf_configs.load_dags({"demo": broken}, tmp_path / "dags")

    assert dags == {}
    assert len(errors) == 1 and "demo__incremental" in errors[0]
