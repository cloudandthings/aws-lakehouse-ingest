"""A custom DAG (docs/orchestration/design.md O19): the pipeline's standard tasks, rebuilt from the
spec Terraform writes beside this file, plus a task of its own (`ready`, standing in for a sensor
or an approval gate) before them. Terraform uploads it as <dag_prefix>/<source_id>__<name>.py."""

from pathlib import Path

import lake_airflow
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import DAG

SPEC = Path(__file__).with_suffix(".json")

with DAG(**lake_airflow.pipeline_dag_args(SPEC)) as dag:
    tasks = lake_airflow.pipeline_tasks(dag, SPEC)
    ready = EmptyOperator(task_id="ready")
    ready >> tasks["ingest_needed"]
