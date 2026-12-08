"""A custom DAG (docs/orchestration/design.md O19): the pipeline's standard tasks, rebuilt from the
spec Terraform writes beside this file, plus a task of its own (`ready`, standing in for a sensor
or an approval gate) before them. Terraform uploads it as <dag_prefix>/<source_id>__<name>.py."""

import sys
from pathlib import Path

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import DAG

# The DAG prefix may be a subfolder of a shared DAG folder, and Airflow parses this file on its own:
# put its folder on sys.path so `import lake_airflow` finds the copy beside it.
_HERE = str(Path(__file__).resolve().parent)
if _HERE not in sys.path:
    sys.path.insert(0, _HERE)

import lake_airflow  # noqa: E402

SPEC = Path(__file__).with_suffix(".json")

with DAG(**lake_airflow.pipeline_dag_args(SPEC)) as dag:
    tasks = lake_airflow.pipeline_tasks(dag, SPEC)
    ready = EmptyOperator(task_id="ready")
    ready >> tasks["ingest_needed"]
