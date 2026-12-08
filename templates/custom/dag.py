"""Template for a custom DAG (`dag = { custom = "<path to this file>" }` on a pipeline).

Terraform uploads this file as <dag_prefix>/<source_id>__<name>.py and writes the spec,
<source_id>__<name>.json, beside it. `pipeline_tasks` rebuilds the standard tasks
(ingest_needed -> ingest -> silver) from the spec; add your own around them. The DAG id must stay
<source_id>__<name>, which `pipeline_dag_args` takes from the spec. The guide is docs/custom.md.
"""

from pathlib import Path

import lake_airflow
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import DAG

SPEC = Path(__file__).with_suffix(".json")

with DAG(**lake_airflow.pipeline_dag_args(SPEC)) as dag:
    tasks = lake_airflow.pipeline_tasks(dag, SPEC)

    # Replace with a sensor, an approval gate or a notification. Here it runs after ingest.
    after_ingest = EmptyOperator(task_id="after_ingest")
    tasks["ingest"] >> after_ingest
