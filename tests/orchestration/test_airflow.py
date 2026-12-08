"""The Airflow scaffolding in deploy/airflow/ (docs/orchestration/airflow.md).

`ingest_needed` is plain Python and runs everywhere; the DagBag tests need the airflow group
(`mise run test:airflow`) and skip without it.
"""

from __future__ import annotations

import copy
import json
import sys
from datetime import UTC, date, datetime
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "deploy" / "airflow"))

sys.path.insert(0, str(ROOT / "scripts"))

import tf_configs  # noqa: E402
from lake_airflow import ingest_needed, ingest_route  # noqa: E402


def test_ingest_runs_for_the_runs_own_date():
    assert ingest_needed("2026-03-01", run_after="2026-03-01T09:00:00+00:00") is True


def test_a_run_queued_past_midnight_still_ingests():
    """run_after 23:59, evaluated at 00:01 the next day: the run's own date decides, not now."""
    late = "2026-03-01T23:59:00+00:00"
    assert ingest_needed("2026-03-01", run_after=late) is True
    assert datetime.now(UTC).date() > date(2026, 3, 1)  # the clock is long past that date


def test_ingest_skips_an_explicit_earlier_run_date():
    assert ingest_needed("2026-02-28", run_after="2026-03-01T00:01:00+00:00") is False


def test_force_ingest_runs_an_earlier_run_date():
    assert ingest_needed("2026-02-26", run_after="2026-03-01T00:01:00+00:00", force_ingest=True) is True


@pytest.mark.parametrize(("rendered", "runs"), [("True", True), ("False", False), ("true", True), ("false", False)])
def test_force_ingest_rendered_by_jinja(rendered, runs):
    """The main DAG passes `{{ params.force_ingest }}`: Jinja renders the boolean param as text."""
    assert ingest_needed("2026-02-26", run_after="2026-03-01T00:01:00+00:00", force_ingest=rendered) is runs


@pytest.mark.parametrize(
    ("run_date", "run_after", "force_ingest"),
    [
        ("2026-13-01", "2026-03-01T00:00:00+00:00", False),
        ("", "2026-03-01T00:00:00+00:00", False),
        ("2026-11-01", "2026-11-01T00:00:00+00:00", "yes"),
        ("2026-03-01", "", False),
    ],
)
def test_unreadable_arguments_fail_the_task(run_date, run_after, force_ingest):
    """A typo must fail the run, not silently skip (or force) ingestion."""
    with pytest.raises(ValueError):
        ingest_needed(run_date, run_after=run_after, force_ingest=force_ingest)


# --- ingest_route: the choice between the function and the backfill state machine ---------------


def test_a_run_without_windows_invokes_the_function():
    assert ingest_route("incremental", "null") == "ingest"
    assert ingest_route("backfill", "null", '"2026-01-01"', '"2026-02-01"') == "ingest"


def test_windows_start_the_windowed_backfill_state_machine():
    """Jinja renders the params with tojson: a window count, null bounds."""
    assert ingest_route("backfill", "12", "null", "null") == "ingest_windows"
    assert ingest_route("backfill", 12) == "ingest_windows"


@pytest.mark.parametrize(
    ("mode", "windows", "start", "match"),
    [
        ("incremental", "4", "null", "mode backfill"),
        ("backfill", "0", "null", "windows"),
        ("backfill", '"four"', "null", "windows"),
        ("backfill", "4", '"2026-01-01"', "window_start"),
    ],
)
def test_a_windowed_backfill_that_cannot_run_fails_the_task(mode, windows, start, match):
    with pytest.raises(ValueError, match=match):
        ingest_route(mode, windows, start, "null")


# --- ingest_route on a pipeline's main DAG with loop = true (docs/orchestration/design.md O16) ---


@pytest.mark.parametrize("loop", [True, "True", "true"])
def test_a_looping_pipeline_drains_an_incremental_run(loop):
    assert ingest_route("incremental", loop=loop) == "ingest_loop"


@pytest.mark.parametrize("mode", ["full", "backfill"])
def test_a_looping_pipeline_invokes_the_function_once_for_other_modes(mode):
    """The drain loop re-invokes until a run lands nothing: a full or backfill run would land again."""
    assert ingest_route(mode, loop=True) == "ingest"


def test_a_pipeline_that_does_not_loop_invokes_the_function():
    assert ingest_route("incremental", loop=False) == "ingest"


# --- ingest_route on a db pipeline's main DAG with the data source's state machines (spec 6.4) ---


@pytest.mark.parametrize("page_size", ["500000", 500000])
def test_a_full_run_with_page_size_starts_the_paged_snapshot(page_size):
    assert ingest_route("full", page_size=page_size) == "ingest_snapshot"


@pytest.mark.parametrize("mode", ["incremental", "backfill"])
def test_page_size_is_ignored_for_other_modes(mode):
    """A schedule's page_size is the param's default: a manual incremental or backfill run keeps it."""
    assert ingest_route(mode, page_size="500000") == "ingest"
    assert ingest_route(mode, page_size="500000", loop=True) == ("ingest_loop" if mode == "incremental" else "ingest")


def test_a_full_run_without_page_size_invokes_the_function():
    assert ingest_route("full", page_size="null", windows="null") == "ingest"


@pytest.mark.parametrize("page_size", ["0", '"big"', "2.5", "true"])
def test_a_paged_snapshot_that_cannot_run_fails_the_task(page_size):
    with pytest.raises(ValueError, match="page_size"):
        ingest_route("full", page_size=page_size)


def test_a_pipelines_windowed_backfill_runs_its_one_table():
    route = ingest_route("backfill", windows="12", window_start="null", window_end="null", page_size="null")
    assert route == "ingest_windows"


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
        run_after: "{{ dag_run.run_after.isoformat() }}"
        force_ingest: false
      ignore_downstream_trigger_rules: false
    - task_id: silver__orders
      operator: airflow.providers.standard.operators.empty.EmptyOperator
      trigger_rule: none_failed
      dependencies: [ingest_needed]
"""


@pytest.fixture
def with_airflow(tmp_path, monkeypatch):
    pytest.importorskip("airflow")
    pytest.importorskip("dagfactory")
    # Never read the developer's ~/airflow; the script does the same for itself.
    monkeypatch.setenv("AIRFLOW_HOME", str(tmp_path / "airflow_home"))
    return tf_configs


@pytest.mark.airflow
def test_scaffolding_loads_a_pipeline_dag(with_airflow, tmp_path):
    dags, errors = with_airflow.load_dags({"demo": DEMO_DAG}, tmp_path / "dags")

    assert errors == []
    assert set(dags) == {"demo__incremental"}
    dag = dags["demo__incremental"]
    assert dag.get_task("ingest_needed").python_callable is ingest_needed
    assert dag.get_task("silver__orders").trigger_rule == "none_failed"
    assert dag.default_args["owner"] == "data-platform"  # from deploy/airflow/defaults.yml


@pytest.mark.airflow
def test_a_dag_dag_factory_cannot_build_is_an_error(with_airflow, tmp_path):
    """dag-factory logs a DAG it cannot build and carries on, so the DagBag alone has no import error."""
    broken = DEMO_DAG.replace("operators.empty.EmptyOperator", "operators.empty.NoSuchOperator")

    dags, errors = with_airflow.load_dags({"demo": broken}, tmp_path / "dags")

    assert dags == {}
    assert len(errors) == 1 and "demo__incremental" in errors[0]


# --- A pipeline's DAG file (docs/orchestration/design.md O16) ---------------------------------
# tests/fixtures/dags/ holds what terraform/modules/pipeline renders (its tests/api.tftest.hcl
# asserts it): orders_raw scheduled with loop = true, countries_raw manual-only.


def load_pipeline_dag(scaffolding, tmp_path: Path, dag_id: str, fixture: str | None = None):
    """The DAG file tests/fixtures/dags/<fixture or dag_id>.yaml loaded as Airflow does: (the DAG, the load errors)."""
    text = (ROOT / "tests" / "fixtures" / "dags" / f"{fixture or dag_id}.yaml").read_text()
    dags, errors = scaffolding.load_dags({dag_id: text}, tmp_path / "dags")
    return dags.get(dag_id), errors


def render(dag, template: str, **params) -> str:
    """A templated field as Airflow renders it for a run with these params (the rest at their defaults)."""
    run = type("DagRun", (), {"run_after": datetime(2026, 11, 30, 23, 15, tzinfo=UTC)})()
    values = {name: param.value for name, param in dag.params.items()} | params
    return dag.get_template_env().from_string(template).render(params=values, dag_run=run)


@pytest.mark.airflow
def test_a_scheduled_pipeline_dag_loads(with_airflow, tmp_path):
    dag, errors = load_pipeline_dag(with_airflow, tmp_path, "vendor__orders_raw")

    assert errors == []
    assert dag.max_active_runs == 1
    assert dag.schedule == "*/15 * * * *"
    assert set(dag.tags) - {"dagfactory"} == {"source:vendor", "source_system:vendor", "kind:api", "bronze:standard"}
    assert dag.params["mode"] == "incremental"
    assert dag.get_task("ingest_route").python_callable is ingest_route
    assert {dag.get_task(t).pool for t in ("ingest", "ingest_loop")} == {"ingest__vendor"}
    silver = dag.get_task("silver__orders_raw")
    assert silver.trigger_rule == "none_failed"
    assert silver.upstream_task_ids == {"ingest", "ingest_loop"}
    assert silver.pool == "silver__vendor__orders_raw"
    assert [a.name for a in silver.outlets] == ["silver.vendor__orders_raw"]


@pytest.mark.airflow
def test_a_custom_silver_pipeline_dag_loads(with_airflow, tmp_path):
    dag, errors = load_pipeline_dag(with_airflow, tmp_path, "vendor__countries_raw", fixture="vendor__countries_custom")

    assert errors == []
    silver = dag.get_task("silver__countries_raw")
    assert silver.job_name == "silver-vendor-countries-raw"
    assert silver.trigger_rule == "none_failed"
    assert silver.script_args["--bronze_root"] == "s3://example-bronze-bucket/bronze"
    assert [a.name for a in silver.outlets] == ["silver.vendor__countries_raw"]


# --- No duplicate Glue runs (docs/orchestration/design.md O17) ---------------------------------


def assert_waits_out_and_reattaches(task, timeout_min: int):
    """The Glue task waits its job's whole timeout plus 15 one-minute polls, and a retry reattaches to its run."""
    assert task.deferrable and task.wait_for_completion
    assert task.waiter_delay * task.waiter_max_attempts >= timeout_min * 60
    assert task.waiter_max_attempts == timeout_min + 15
    assert task.durable is True  # what the operator acts on: a retry looks for the run its first try started
    assert task.stop_job_run_on_kill is False  # with durable it would stop that run and start another


@pytest.mark.airflow
@pytest.mark.parametrize(
    ("dag_id", "fixture", "task_id", "timeout_min"),
    [
        ("vendor__orders_raw", None, "silver__orders_raw", 60),
        ("core_banking__transactions", None, "silver__transactions", 120),
        ("vendor__countries_raw", "vendor__countries_custom", "silver__countries_raw", 60),
    ],
)
def test_a_silver_task_never_starts_a_second_glue_run(with_airflow, tmp_path, dag_id, fixture, task_id, timeout_min):
    dag, errors = load_pipeline_dag(with_airflow, tmp_path, dag_id, fixture=fixture)

    assert errors == []
    assert_waits_out_and_reattaches(dag.get_task(task_id), timeout_min)


@pytest.mark.airflow
def test_the_maintenance_task_never_starts_a_second_glue_run(with_airflow, tmp_path):
    """tests/fixtures/dags/iceberg_maintenance.yaml: what lake_platform renders (its platform.tftest.hcl asserts it)."""
    dag, errors = load_pipeline_dag(with_airflow, tmp_path, "iceberg_maintenance")

    assert errors == []
    assert_waits_out_and_reattaches(dag.get_task("iceberg_maintenance"), 240)


@pytest.mark.airflow
def test_a_manual_only_pipeline_dag_loads(with_airflow, tmp_path):
    dag, errors = load_pipeline_dag(with_airflow, tmp_path, "vendor__countries_raw")

    assert errors == []
    assert dag.schedule is None
    assert dag.params["mode"] == "full"
    assert [t.task_id for t in dag.topological_sort()] == ["ingest_needed", "ingest", "silver__countries_raw"]


@pytest.mark.airflow
@pytest.mark.parametrize("task_id", ["ingest", "ingest_loop"])
def test_the_ingest_event_carries_the_config_inline(with_airflow, tmp_path, task_id):
    """The rendered payload is the event the shared function gets: a backfill run's params, the run
    date, and a config bronze_api accepts (no CONFIG_JSON on the function)."""
    from bronze.api.config import RunRequest, SourceConfig

    dag, _ = load_pipeline_dag(with_airflow, tmp_path, "vendor__orders_raw")
    task = dag.get_task(task_id)
    template = task.payload if task_id == "ingest" else task.state_machine_input

    backfill = {"mode": "backfill", "window_start": "2026-01-01T00:00:00Z", "window_end": "2026-02-01"}
    rendered = json.loads(render(dag, template, **backfill))
    event = rendered if task_id == "ingest" else rendered["event"]

    assert {k: v for k, v in event.items() if k != "config"} == {
        "source_id": "vendor",
        "mode": "backfill",
        "window_start": "2026-01-01T00:00:00Z",
        "window_end": "2026-02-01",
        "partition_date": "2026-11-30",
    }
    assert event["config"] == json.loads(example("vendor__orders_raw.json"))
    assert SourceConfig.from_dict(event["config"]).pipeline_name == "vendor__orders_raw"
    request = RunRequest.from_event(event)
    assert (request.mode, request.partition_date) == ("backfill", date(2026, 11, 30))


@pytest.mark.airflow
def test_a_scheduled_run_sends_null_windows(with_airflow, tmp_path):
    dag, _ = load_pipeline_dag(with_airflow, tmp_path, "vendor__orders_raw")

    event = json.loads(render(dag, dag.get_task("ingest").payload))

    assert (event["mode"], event["window_start"], event["window_end"]) == ("incremental", None, None)


# --- Custom ingestion: the operator's own function (docs/bronze-contract.md) ------------------
# tests/fixtures/dags/vendor__orders_custom.yaml: orders_custom through
# arn:...:function:vendor-orders-ingest, incremental every 15 minutes with loop = true
# (terraform/modules/pipeline/tests/custom.tftest.hcl asserts it).

CUSTOM_FUNCTION = "arn:aws:lambda:eu-west-1:123456789012:function:vendor-orders-ingest"


@pytest.mark.airflow
def test_a_custom_ingestion_pipeline_dag_loads(with_airflow, tmp_path):
    dag, errors = load_pipeline_dag(with_airflow, tmp_path, "vendor__orders_custom")

    assert errors == []
    assert dag.max_active_runs == 1
    assert set(dag.tags) - {"dagfactory"} == {"source:vendor", "source_system:vendor", "kind:api", "bronze:custom"}
    assert "windows" not in dag.params and "page_size" not in dag.params
    ingest = dag.get_task("ingest")
    assert ingest.function_name == CUSTOM_FUNCTION
    assert {dag.get_task(t).pool for t in ("ingest", "ingest_loop")} == {"ingest__vendor"}
    assert dag.get_task("silver__orders_custom").upstream_task_ids == {"ingest", "ingest_loop"}


@pytest.mark.airflow
@pytest.mark.parametrize("task_id", ["ingest", "ingest_loop"])
def test_the_custom_function_gets_the_standard_event(with_airflow, tmp_path, task_id):
    """The event of docs/bronze-contract.md "Custom ingestion": the run's params, the table and
    where bronze lands, and the pipeline's config verbatim (secret references unresolved)."""
    dag, _ = load_pipeline_dag(with_airflow, tmp_path, "vendor__orders_custom")
    task = dag.get_task(task_id)
    template = task.payload if task_id == "ingest" else task.state_machine_input

    rendered = json.loads(render(dag, template, mode="backfill", window_start="2026-01-01", window_end="2026-02-01"))
    event = rendered if task_id == "ingest" else rendered["event"]

    assert event == {
        "source_id": "vendor",
        "table": "orders_custom",
        "bronze_root": "s3://example-bronze-bucket/bronze",
        "mode": "backfill",
        "window_start": "2026-01-01",
        "window_end": "2026-02-01",
        "partition_date": "2026-11-30",
        "config": {"tenant": "acme", "token": {"secret_id": "ingest/vendor", "key": "api_token"}, "pages": [1, 2]},
    }
    if task_id == "ingest_loop":
        assert rendered["function"] == CUSTOM_FUNCTION  # the shared drain loop drains this function


@pytest.mark.airflow
def test_a_custom_function_waits_its_own_timeout(with_airflow, tmp_path):
    dag, _ = load_pipeline_dag(with_airflow, tmp_path, "vendor__orders_custom")

    config = dag.get_task("ingest").botocore_config
    assert (config["read_timeout"], config["retries"]) == (660, {"total_max_attempts": 1})


# --- Extra schedules: trigger DAGs beside the main DAG (spec 6.4) -----------------------------


def load_extra_schedule_dags(scaffolding, tmp_path: Path):
    """tests/fixtures/dags/vendor__orders_raw_extra.yaml: the main DAG and its weekly_full trigger DAG."""
    text = (ROOT / "tests" / "fixtures" / "dags" / "vendor__orders_raw_extra.yaml").read_text()
    return scaffolding.load_dags({"vendor__orders_raw": text}, tmp_path / "dags")


@pytest.mark.airflow
def test_the_main_dag_and_its_trigger_dags_load(with_airflow, tmp_path):
    dags, errors = load_extra_schedule_dags(with_airflow, tmp_path)

    assert errors == []
    assert set(dags) == {"vendor__orders_raw", "vendor__orders_raw__weekly_full"}
    trigger = dags["vendor__orders_raw__weekly_full"]
    assert trigger.schedule == "0 3 * * 0"
    assert set(trigger.tags) == set(dags["vendor__orders_raw"].tags)
    [task] = trigger.tasks
    assert task.trigger_dag_id == "vendor__orders_raw"
    assert task.conf == {"mode": "full", "loop": False}
    assert dags["vendor__orders_raw"].max_active_runs == 1


@pytest.mark.airflow
def test_a_run_triggered_with_a_conf_mode_uses_that_mode(with_airflow, tmp_path):
    """Airflow folds a triggered run's conf into the DAG's params (dag_run_conf_overrides_params):
    the event, the silver task and the route all see the conf's mode and loop."""
    dags, _ = load_extra_schedule_dags(with_airflow, tmp_path)
    main = dags["vendor__orders_raw"]
    [trigger] = dags["vendor__orders_raw__weekly_full"].tasks
    conf = trigger.conf

    params = copy.deepcopy(main.params)
    params.update(conf)  # what a triggered DagRun's params are
    params.validate()  # the conf's mode is one the Param enum accepts
    assert params["mode"] == "full"

    run_params = {name: params[name] for name in conf}
    event = json.loads(render(main, main.get_task("ingest").payload, **run_params))
    assert event["mode"] == "full"
    assert render(main, main.get_task("silver__orders_raw").script_args["--mode"], **run_params) == "full"
    route = main.get_task("ingest_route").op_kwargs
    assert ingest_route(**{k: render(main, v, **run_params) for k, v in route.items()}) == "ingest"


@pytest.mark.parametrize("path", sorted((ROOT / "tests" / "fixtures" / "dags").glob("*.yaml")), ids=lambda p: p.stem)
def test_a_trigger_dag_sends_only_params_its_main_dag_declares(path):
    """Airflow adds a conf key the DAG has no param for as a new param, without error: a conf key
    the main DAG does not declare would be silently ignored."""
    import yaml

    dags = yaml.safe_load(path.read_text())
    for dag in dags.values():
        for task in dag["tasks"]:
            if "trigger_dag_id" in task:
                assert set(task["conf"]) <= set(dags[task["trigger_dag_id"]]["params"]), task


@pytest.mark.airflow
def test_a_triggered_incremental_run_drains_only_when_its_conf_says_so(with_airflow, tmp_path):
    dags, _ = load_extra_schedule_dags(with_airflow, tmp_path)
    main = dags["vendor__orders_raw"]
    route = main.get_task("ingest_route").op_kwargs

    def routed(**conf):
        return ingest_route(**{k: render(main, v, **conf) for k, v in route.items()})

    assert routed(mode="incremental", loop=True) == "ingest_loop"
    assert routed(mode="incremental", loop=False) == "ingest"


# --- A db pipeline with the data source's state machines (spec 6.4) ---------------------------
# tests/fixtures/dags/core_banking__transactions.yaml (terraform/modules/pipeline/tests/db.tftest.hcl
# asserts it): incremental every 15 minutes through the drain loop, plus weekly_full, a paged snapshot.


def load_db_pipeline_dags(scaffolding, tmp_path: Path):
    text = (ROOT / "tests" / "fixtures" / "dags" / "core_banking__transactions.yaml").read_text()
    return scaffolding.load_dags({"core_banking__transactions": text}, tmp_path / "dags")


def run_params(dag, **conf) -> dict:
    """A run's params as Airflow folds a trigger's conf (or a manual run's form) into them: validated."""
    params = copy.deepcopy(dag.params)
    params.update(conf)
    params.validate()
    return {name: params[name] for name in params}


def routed(dag, params: dict) -> str:
    return ingest_route(**{k: render(dag, v, **params) for k, v in dag.get_task("ingest_route").op_kwargs.items()})


def parallel_input(dag, task_id: str, params: dict) -> dict:
    """The rendered execution input, its config checked as bronze_db reads it."""
    from bronze.db.config import SourceConfig

    execution = json.loads(render(dag, dag.get_task(task_id).state_machine_input, **params))
    assert SourceConfig.from_dict(execution["config"]).pipeline_name == "core_banking__transactions_parallel"
    assert execution["config"]["tables"][0]["name"] == execution["table"] == "transactions"
    return {k: v for k, v in execution.items() if k != "config"}


@pytest.mark.airflow
def test_a_db_pipeline_dag_and_its_trigger_dag_load(with_airflow, tmp_path):
    dags, errors = load_db_pipeline_dags(with_airflow, tmp_path)

    assert errors == []
    assert set(dags) == {"core_banking__transactions", "core_banking__transactions__weekly_full"}
    main = dags["core_banking__transactions"]
    ingests = {"ingest", "ingest_loop", "ingest_snapshot", "ingest_windows"}
    assert {main.get_task(t).pool for t in ingests} == {"ingest__core_banking"}
    assert main.get_task("silver__transactions").upstream_task_ids == ingests
    [trigger] = dags["core_banking__transactions__weekly_full"].tasks
    assert trigger.trigger_dag_id == "core_banking__transactions"
    assert trigger.conf == {"mode": "full", "loop": False, "page_size": 500000}


@pytest.mark.airflow
def test_a_scheduled_db_run_drains_through_the_loop(with_airflow, tmp_path):
    dags, _ = load_db_pipeline_dags(with_airflow, tmp_path)
    main = dags["core_banking__transactions"]

    assert routed(main, run_params(main)) == "ingest_loop"


@pytest.mark.airflow
def test_the_weekly_trigger_takes_a_paged_snapshot(with_airflow, tmp_path):
    """The trigger's conf makes the main DAG's run a full one with page_size: the paged-snapshot
    state machine gets the execution input its template documents, the _parallel config inline."""
    dags, _ = load_db_pipeline_dags(with_airflow, tmp_path)
    main = dags["core_banking__transactions"]
    [trigger] = dags["core_banking__transactions__weekly_full"].tasks
    params = run_params(main, **trigger.conf)

    assert routed(main, params) == "ingest_snapshot"
    assert parallel_input(main, "ingest_snapshot", params) == {
        "source_id": "core_banking",
        "table": "transactions",
        "page_size": 500000,
        "partition_date": "2026-11-30",
    }
    assert render(main, main.get_task("silver__transactions").script_args["--mode"], **params) == "full"


@pytest.mark.airflow
def test_a_manual_backfill_with_windows_runs_the_windowed_backfill(with_airflow, tmp_path):
    dags, _ = load_db_pipeline_dags(with_airflow, tmp_path)
    main = dags["core_banking__transactions"]
    params = run_params(main, mode="backfill", windows=12)

    assert routed(main, params) == "ingest_windows"
    assert parallel_input(main, "ingest_windows", params) == {
        "source_id": "core_banking",
        "table": "transactions",
        "windows": 12,
        "partition_date": "2026-11-30",
    }
    assert render(main, main.get_task("silver__transactions").script_args["--mode"], **params) == "backfill"


@pytest.mark.airflow
def test_a_manual_backfill_with_a_window_invokes_the_function(with_airflow, tmp_path):
    from bronze.db.config import RunRequest

    dags, _ = load_db_pipeline_dags(with_airflow, tmp_path)
    main = dags["core_banking__transactions"]
    params = run_params(main, mode="backfill", window_start="2026-01-01T00:00:00", window_end="2026-02-01T00:00:00")

    assert routed(main, params) == "ingest"
    event = json.loads(render(main, main.get_task("ingest").payload, **params))
    request = RunRequest.from_event(event)
    assert (request.mode, request.partition_date) == ("backfill", date(2026, 11, 30))
    assert event["config"]["pipeline_name"] == "core_banking__transactions"


# --- A custom DAG (docs/orchestration/design.md O19) -------------------------------------------
# tests/fixtures/dags/custom_dag.py: the standard tasks rebuilt by lake_airflow.pipeline_tasks from
# the spec beside it, plus a `ready` task of its own before ingest_needed. The specs
# tests/fixtures/dags/<dag_id>.json are what terraform/modules/pipeline renders beside the YAML
# fixtures of the same name (its db and custom tftests assert both).

CUSTOM_DAG = (ROOT / "tests" / "fixtures" / "dags" / "custom_dag.py").read_text()


def load_custom_dag(scaffolding, tmp_path: Path, dag_id: str, text: str = CUSTOM_DAG):
    """The custom DAG file as <dag_id>.py with the fixture spec <dag_id>.json beside it: (the DAG, the load errors)."""
    spec = (ROOT / "tests" / "fixtures" / "dags" / f"{dag_id}.json").read_text()
    dags, errors = scaffolding.load_dags({}, tmp_path / "dags", custom_dags={dag_id: {"dag": text, "spec": spec}})
    return dags.get(dag_id), errors


# What a task does, for the attributes its spec entry sets: what dag-factory passed to the operator.
def task_settings(task, spec_task: dict, standard: set[str]) -> dict:
    keys = set(spec_task) - {"task_id", "operator", "dependencies"}
    return {
        "operator": type(task),
        "upstream": task.upstream_task_ids & standard,
        **{k: getattr(task, k) for k in sorted(keys) if hasattr(task, k)},
    }


def dag_settings(dag) -> dict:
    return {
        "schedule": dag.schedule,
        "timezone": dag.timezone,
        "start_date": dag.start_date,
        "catchup": dag.catchup,
        "max_active_runs": dag.max_active_runs,
        "description": dag.description,
        "tags": set(dag.tags) - {"dagfactory"},
        "params": {name: param.dump() for name, param in dag.params.items()},
        "retries": dag.default_args.get("retries"),
        "owner": dag.default_args.get("owner"),
    }


@pytest.mark.airflow
@pytest.mark.parametrize("dag_id", ["core_banking__transactions", "vendor__orders_custom"])
def test_a_custom_dag_rebuilds_the_standard_tasks(with_airflow, tmp_path, dag_id):
    spec = json.loads((ROOT / "tests" / "fixtures" / "dags" / f"{dag_id}.json").read_text())
    generated, generated_errors = load_pipeline_dag(with_airflow, tmp_path / "generated", dag_id)
    custom, errors = load_custom_dag(with_airflow, tmp_path / "custom", dag_id)

    assert generated_errors == errors == []
    standard = set(generated.task_ids)
    assert set(custom.task_ids) == standard | {"ready"}
    for entry in spec["tasks"]:
        task_id = entry["task_id"]
        built, expected = custom.get_task(task_id), generated.get_task(task_id)
        assert task_settings(built, entry, standard) == task_settings(expected, entry, standard), task_id
        assert (built.pool, built.trigger_rule) == (expected.pool, expected.trigger_rule), task_id
    assert dag_settings(custom) == dag_settings(generated)
    assert custom.get_task("ingest_needed").upstream_task_ids == {"ready"}


@pytest.mark.airflow
def test_a_custom_dag_renders_the_standard_event(with_airflow, tmp_path):
    """The rebuilt tasks render as the generated ones do: the params are the DAG's."""
    custom, _ = load_custom_dag(with_airflow, tmp_path, "vendor__orders_custom")

    event = json.loads(render(custom, custom.get_task("ingest").payload, mode="full"))

    assert (event["table"], event["mode"], event["partition_date"]) == ("orders_custom", "full", "2026-11-30")
    assert custom.get_task("silver__orders_custom").pool == "silver__vendor__orders_custom"


WRONG_ID_DAG = """
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import DAG

with DAG(dag_id="orders_custom_v2", schedule=None):
    EmptyOperator(task_id="ingest")
"""


@pytest.mark.airflow
def test_a_custom_dag_with_another_id_is_an_error(with_airflow, tmp_path):
    """Pools, assets and the run model assume the main DAG is <source_id>__<name>."""
    dag, errors = load_custom_dag(with_airflow, tmp_path, "vendor__orders_custom", text=WRONG_ID_DAG)

    assert dag is None
    expected = "a custom DAG defines exactly one DAG, vendor__orders_custom"
    assert errors == [f"vendor__orders_custom.py: defines DAG orders_custom_v2; {expected}"]


@pytest.mark.airflow
def test_a_custom_dag_that_does_not_import_is_an_error(with_airflow, tmp_path):
    broken = CUSTOM_DAG + "\nraise RuntimeError('boom')\n"
    dag, errors = load_custom_dag(with_airflow, tmp_path, "vendor__orders_custom", text=broken)

    assert dag is None
    assert len(errors) == 2 and "boom" in errors[0] and "exactly one DAG" in errors[1]


# --- The examples' rendered configs ----------------------------------------------------------


def example(name: str) -> str:
    [path] = (ROOT / "tests" / "fixtures" / "configs").glob(f"*/{name}")
    return path.read_text()


def outputs(**changes) -> dict:
    """The example outputs as tf:configs reads them: strings of JSON, as Terraform renders them."""
    out = {
        "configs": {"vendor": example("vendor.json"), "core_banking": example("core_banking.json")},
        "silver_configs": {
            "vendor": {"orders_raw": example("silver_vendor_orders.json")},
            "core_banking": {"transactions": example("silver_core_banking_transactions.json")},
        },
        "dags": {"vendor": None},  # a pipeline with no DAG (no group, no incremental table) renders none
    }
    return out | changes


def test_valid_example_configs_pass(tmp_path):
    assert tf_configs.check_outputs(outputs(), tmp_path / "dags") == []


def test_a_pipeline_modules_rendered_configs_pass(tmp_path):
    """terraform/modules/pipeline/tests/api.tftest.hcl asserts its rendered configs equal these
    fixtures: a one-resource bronze config named <source_id>__<name>, and its silver config."""
    rendered = outputs(
        configs={"vendor__orders_raw": example("vendor__orders_raw.json")},
        silver_configs={"vendor__orders_raw": {"orders_raw": example("silver_vendor_orders.json")}},
    )
    assert tf_configs.check_outputs(rendered, tmp_path / "dags") == []
    assert len(json.loads(example("vendor__orders_raw.json"))["resources"]) == 1


def test_a_db_pipelines_rendered_configs_pass(tmp_path):
    """terraform/modules/pipeline/tests/db.tftest.hcl asserts its bronze config equals this fixture,
    and its _parallel config the same under <source_id>__<name>_parallel."""
    config = example("core_banking__transactions.json")
    parallel = json.dumps(json.loads(config) | {"pipeline_name": "core_banking__transactions_parallel"})
    rendered = outputs(
        configs={"core_banking__transactions": config, "core_banking__transactions_parallel": parallel},
        silver_configs={"core_banking": {"transactions": example("silver_core_banking_transactions.json")}},
    )
    assert tf_configs.check_outputs(rendered, tmp_path / "dags") == []
    assert len(json.loads(config)["tables"]) == 1


def test_an_invalid_bronze_config_names_its_source(tmp_path):
    bad = json.loads(example("core_banking.json")) | {"surprise": 1}
    configs = {"vendor": example("vendor.json"), "core_banking": json.dumps(bad)}

    [error] = tf_configs.check_outputs(outputs(configs=configs), tmp_path / "dags")

    assert error.startswith("configs.core_banking: ") and "surprise" in error


def test_an_invalid_silver_config_names_its_table(tmp_path):
    bad = json.loads(example("silver_vendor_orders.json")) | {"key": []}
    silver = {"vendor": {"orders_raw": json.dumps(bad)}}

    [error] = tf_configs.check_outputs(outputs(silver_configs=silver), tmp_path / "dags")

    assert error.startswith("silver_configs.vendor.orders_raw: ")


def custom_dags(text: str = CUSTOM_DAG) -> dict:
    """An example's custom_dags output: the custom DAG file and its spec per <source_id>__<name>."""
    spec = (ROOT / "tests" / "fixtures" / "dags" / "vendor__orders_custom.json").read_text()
    return {"vendor__orders_custom": {"dag": text, "spec": spec}}


@pytest.mark.airflow
def test_an_examples_custom_dag_loads(with_airflow, tmp_path):
    assert tf_configs.check_outputs(outputs(custom_dags=custom_dags()), tmp_path / "dags") == []


@pytest.mark.airflow
def test_an_examples_custom_dag_with_another_id_fails(with_airflow, tmp_path):
    [error] = tf_configs.check_outputs(outputs(custom_dags=custom_dags(WRONG_ID_DAG)), tmp_path / "dags")

    assert "a custom DAG defines exactly one DAG, vendor__orders_custom" in error


# --- tf:configs reads `terraform test -json -verbose` -----------------------------------------


def terraform_test_json(path: Path, outputs: dict | None, status: str = "pass") -> Path:
    """The messages tf:configs reads from an example's plan test (Terraform 1.17 machine-readable UI)."""
    messages = [{"type": "version", "terraform": "1.17.2", "ui": "1.3"}]
    if outputs is not None:
        changes = {k: {"actions": ["create"], "before": None, "after": v} for k, v in outputs.items()}
        messages.append({"type": "test_plan", "@testfile": "tests/plan.tftest.hcl", "@testrun": "plan",
                         "test_plan": {"output_changes": changes}})
    messages.append({"type": "test_summary", "test_summary": {"status": status, "passed": 1, "failed": 0}})
    path.write_text("".join(json.dumps(m) + "\n" for m in messages))
    return path


def test_main_passes_valid_examples(tmp_path):
    api = terraform_test_json(tmp_path / "api.jsonl", outputs())
    assert tf_configs.main([str(api)]) == 0


def test_main_fails_on_an_invalid_config(tmp_path, capsys):
    bad = outputs(configs={"vendor": json.dumps(json.loads(example("vendor.json")) | {"surprise": 1})})
    api = terraform_test_json(tmp_path / "api.jsonl", outputs())
    db = terraform_test_json(tmp_path / "db.jsonl", bad)

    assert tf_configs.main([str(api), str(db)]) == 1
    assert "db: configs.vendor: " in capsys.readouterr().out


@pytest.mark.parametrize(("rendered", "status"), [(None, "pass"), (outputs(), "fail")])
def test_main_fails_without_a_passing_plan(tmp_path, rendered, status):
    """A failed terraform test, or one without the `plan` run, has nothing trustworthy to validate."""
    assert tf_configs.main([str(terraform_test_json(tmp_path / "x.jsonl", rendered, status))]) == 1


@pytest.mark.airflow
def test_the_template_custom_dag_loads_with_a_spec(with_airflow, tmp_path):
    """templates/custom/dag.py, loaded as a pipeline's DAG file beside a sample spec."""
    template = (ROOT / "templates" / "custom" / "dag.py").read_text()
    dag, errors = load_custom_dag(with_airflow, tmp_path, "vendor__orders_custom", text=template)

    assert errors == []
    assert {"ingest_needed", "ingest", "silver__orders_custom"} <= set(dag.task_ids)
    assert dag.get_task("ingest").upstream_task_ids


# --- pools.json (docs/orchestration/airflow.md "Pools") ----------------------------------------
# tests/fixtures/pools/ holds what the data_source and pipeline modules write
# (their tests/api.tftest.hcl assert it); Airflow's own import code must accept it.


@pytest.mark.airflow
@pytest.mark.parametrize("name", ["ingest__vendor", "silver__vendor__orders_raw"])
def test_the_pool_files_import_into_airflow(name, monkeypatch):
    pool_command = pytest.importorskip("airflow.cli.commands.pool_command")
    created = {}

    class Client:
        def create_pool(self, **kwargs):
            created[kwargs["name"]] = kwargs
            return kwargs

    monkeypatch.setattr(pool_command, "get_current_api_client", lambda: Client())

    pool_file = Path(__file__).parents[1] / "fixtures" / "pools" / f"{name}.pools.json"
    pools, failed = pool_command.pool_import_helper(pool_file)

    assert failed == []
    assert list(created) == [name] == [p["name"] for p in pools]
    assert isinstance(created[name]["slots"], int) and created[name]["description"]


# --- The scaffolding in a subfolder of a shared DAG folder (docs/orchestration/airflow.md) ----


@pytest.mark.airflow
@pytest.mark.parametrize("path", sorted((ROOT / "tests" / "fixtures" / "dags").glob("*.yaml")), ids=lambda p: p.stem)
def test_every_example_dag_loads_from_a_nested_subfolder(with_airflow, tmp_path, monkeypatch, path):
    """The DAG folder is shared (the platform's own DAGs sit in it), so the scaffolding and the YAML sit
    in a subfolder two levels down: the callables must still import, from that copy of lake_airflow."""
    import yaml

    # What the DAG processor has: neither this checkout's deploy/airflow on the path nor lake_airflow cached.
    monkeypatch.setattr(sys, "path", [p for p in sys.path if Path(p).resolve() != ROOT / "deploy" / "airflow"])
    monkeypatch.delitem(sys.modules, "lake_airflow", raising=False)
    root = tmp_path / "shared_dags"
    nested = root / "teams" / "lake"
    text = path.read_text()

    dags, errors = with_airflow.load_dags({path.stem: text}, nested, dags_root=root)

    assert errors == []
    assert set(dags) == {d for d in yaml.safe_load(text) if d not in with_airflow.NOT_DAGS}
    for dag in dags.values():
        needed = [t for t in dag.tasks if t.task_id == "ingest_needed"]
        for task in needed:
            assert Path(task.python_callable.__code__.co_filename) == nested / "lake_airflow.py"


CUSTOM_DAG_FILES = {
    "fixture": ROOT / "tests" / "fixtures" / "dags" / "custom_dag.py",
    "template": ROOT / "templates" / "custom" / "dag.py",
    "example": ROOT / "terraform" / "examples" / "api" / "dags" / "shopfront__products.py",
}


@pytest.mark.airflow
@pytest.mark.parametrize("which", sorted(CUSTOM_DAG_FILES))
def test_a_custom_dag_loads_from_a_nested_subfolder(with_airflow, tmp_path, monkeypatch, which):
    """A custom DAG file beside the scaffolding two levels down a shared DAG folder, parsed on its own as
    the DAG processor parses each file (lake_dags.py has not put the folder on sys.path): it must
    still import lake_airflow, the copy beside it."""
    from airflow.dag_processing.dagbag import BundleDagBag

    monkeypatch.setattr(sys, "path", [p for p in sys.path if Path(p).resolve() != ROOT / "deploy" / "airflow"])
    monkeypatch.delitem(sys.modules, "lake_airflow", raising=False)
    root = tmp_path / "shared_dags"
    nested = root / "teams" / "lake"
    nested.mkdir(parents=True)
    for name in ("lake_airflow.py", "defaults.yml"):
        (nested / name).write_text((ROOT / "deploy" / "airflow" / name).read_text())
    dag_file = nested / "vendor__orders_custom.py"
    dag_file.write_text(CUSTOM_DAG_FILES[which].read_text())
    (nested / "vendor__orders_custom.json").write_text(
        (ROOT / "tests" / "fixtures" / "dags" / "vendor__orders_custom.json").read_text())

    bag = BundleDagBag(dag_folder=dag_file, bundle_path=root)

    assert bag.import_errors == {}
    dag = bag.dags["vendor__orders_custom"]
    assert Path(dag.get_task("ingest_needed").python_callable.__code__.co_filename) == nested / "lake_airflow.py"
