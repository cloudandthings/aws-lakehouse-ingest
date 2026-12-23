"""Airflow DAG loader: builds every pipeline DAG from the dag-factory YAML in this folder.

`lakehouse_platform` uploads it to `dag_bucket`/`dag_prefix` with `defaults.yml` and `lake_airflow.py`, next
to the `<source_id>__<name>.yaml` files the `pipeline` Terraform module writes (docs/orchestration/airflow.md).
The prefix may be a subfolder of a shared DAGs folder: this folder is put on `sys.path` so the
`lake_airflow.*` callables import wherever it sits. Only `*.yaml` files are DAG
files: `defaults.yml` is merged into each of them. A YAML dag-factory cannot build is logged and
skipped, not an import error; `mise run tf:configs` fails on it before it gets here.
"""

import sys
from pathlib import Path

from dagfactory import load_yaml_dags

_HERE = str(Path(__file__).resolve().parent)
if _HERE not in sys.path:
    sys.path.insert(0, _HERE)

load_yaml_dags(globals_dict=globals(), dags_folder=_HERE, defaults_config_path=_HERE, suffix=[".yaml"])
