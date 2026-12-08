"""shopfront__products: a custom DAG (docs/orchestration/airflow.md "A custom DAG").

The standard tasks, rebuilt from the spec Terraform writes beside this file, plus one task of
our own: shopfront re-prices its catalog overnight and drops a `_PUBLISHED` marker when it is
done, so ingest waits for it. Terraform uploads this file as dags/shopfront__products.py (whatever
it is called here) and the spec as dags/shopfront__products.json.
"""

import sys
from pathlib import Path

from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor
from airflow.sdk import DAG

# The DAG prefix may be a subfolder of a shared DAG folder, and Airflow parses this file on its own:
# put its folder on sys.path so `import lake_airflow` finds the copy beside it.
_HERE = str(Path(__file__).resolve().parent)
if _HERE not in sys.path:
    sys.path.insert(0, _HERE)

import lake_airflow  # noqa: E402

SPEC = Path(__file__).with_suffix(".json")

# The DAG id, schedule, params and defaults are the pipeline's (its schedule block): keep the id.
with DAG(**lake_airflow.pipeline_dag_args(SPEC)) as dag:
    # ingest_needed -> ingest -> silver__products, as the generated DAG has them.
    tasks = lake_airflow.pipeline_tasks(dag, SPEC)

    # Wait up to three hours for the marker, checking every five minutes, without holding a
    # worker slot. If it never comes the task fails, so ingest and silver do not run.
    catalog_published = S3KeySensor(
        task_id="catalog_published",
        bucket_key="s3://shopfront-exchange/catalog/_PUBLISHED",  # yours to set
        deferrable=True,
        poke_interval=300,
        timeout=3 * 60 * 60,
    )

    # After ingest_needed, so a re-run of a past date's silver (which skips ingest) skips the wait too.
    tasks["ingest_needed"] >> catalog_published >> tasks["ingest"]
