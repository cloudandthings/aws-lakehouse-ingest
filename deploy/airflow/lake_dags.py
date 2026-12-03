"""Airflow DAG loader: builds every pipeline DAG from the dag-factory YAML in this folder.

Deploy once into the DAGs folder your Airflow syncs, next to the `<source_id>__<name>.yaml` files
the `pipeline` Terraform module writes (`<source_id>.yaml` from `legacy_pipeline`), with
`defaults.yml` and `lake_airflow.py` (docs/orchestration/airflow.md). Only `*.yaml` files are DAG
files: `defaults.yml` is merged into each of them. A YAML dag-factory cannot build is logged and skipped, not an import error;
`mise run tf:configs` fails on it before it gets here.
"""

from pathlib import Path

from dagfactory import load_yaml_dags

_HERE = str(Path(__file__).resolve().parent)

load_yaml_dags(globals_dict=globals(), dags_folder=_HERE, defaults_config_path=_HERE, suffix=[".yaml"])
