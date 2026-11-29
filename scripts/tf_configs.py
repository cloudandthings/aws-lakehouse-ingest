"""`mise run tf:configs`: validate what the Terraform examples render, before anything is applied.

Input: the `terraform test -json -verbose` output of each example's tests/plan.tftest.hcl (its
`plan` run carries the planned outputs). Checks, per example:

- `configs`: every bronze config through `api_bronze` / `db_bronze` `SourceConfig.from_dict`
- `silver_configs`: every silver config through `silver_glue.config.SilverConfig.from_dict`
- `dags`: every DAG YAML, with the airflow/ scaffolding, into an Airflow `DagBag`: no import
  errors, and every DAG the YAML declares was built (dag-factory only logs one it cannot build)

Needs the airflow uv group (Airflow 3, dag-factory). Uses its own AIRFLOW_HOME, never ~/airflow.
"""

from __future__ import annotations

import json
import logging
import os
import shutil
import sys
import tempfile
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent.parent
SCAFFOLDING = ROOT / "airflow"
# dag-factory's top-level keys that are not DAGs
NOT_DAGS = ("default", "task_groups")


def check_outputs(outputs: dict[str, Any], dags_folder: Path) -> list[str]:
    """Every problem in one example's rendered `configs`, `silver_configs` and `dags`, each prefixed by where it is."""
    from api_bronze.config import SourceConfig as ApiConfig
    from db_bronze.config import SourceConfig as DbConfig
    from silver_glue.config import SilverConfig

    errors = []
    for name, text in (outputs.get("configs") or {}).items():
        if text is not None:
            errors += _check(f"configs.{name}", text, lambda d: (DbConfig if "connection" in d else ApiConfig).from_dict(d))
    for source, tables in (outputs.get("silver_configs") or {}).items():
        for table, text in (tables or {}).items():
            errors += _check(f"silver_configs.{source}.{table}", text, SilverConfig.from_dict)
    dag_yamls = {name: text for name, text in (outputs.get("dags") or {}).items() if text is not None}
    if dag_yamls:
        errors += load_dags(dag_yamls, dags_folder)[1]
    return errors


def _check(where: str, text: str, validate) -> list[str]:
    try:
        validate(json.loads(text))
    except (ValueError, TypeError) as e:  # every ConfigError is a ValueError, as is a JSONDecodeError
        return [f"{where}: {e}"]
    return []


def load_dags(dag_yamls: dict[str, str], dags_folder: Path) -> tuple[dict[str, Any], list[str]]:
    """Deploy the scaffolding and `{name: yaml}` as `<name>.yaml` into `dags_folder`, load it as Airflow does.

    Returns the DAGs by id and one error per import error or DAG the YAML declares but nobody built.
    """
    import yaml
    from airflow.dag_processing.dagbag import BundleDagBag

    dags_folder.mkdir(parents=True, exist_ok=True)
    for path in SCAFFOLDING.iterdir():
        if path.is_file() and path.suffix in (".py", ".yml"):
            shutil.copy(path, dags_folder / path.name)
    declared = {}
    for name, text in dag_yamls.items():
        (dags_folder / f"{name}.yaml").write_text(text)
        declared |= {dag_id: name for dag_id in yaml.safe_load(text) or {} if dag_id not in NOT_DAGS}

    failures = _Failures()
    logging.getLogger().addHandler(failures)
    try:
        bag = BundleDagBag(dag_folder=dags_folder, bundle_path=dags_folder)
    finally:
        logging.getLogger().removeHandler(failures)

    errors = [f"{file}: {error}" for file, error in bag.import_errors.items()]
    for dag_id, name in declared.items():
        if dag_id not in bag.dags:
            why = failures.by_file.get(str(dags_folder / f"{name}.yaml"), "see the log above")
            errors.append(f"{name}.yaml: DAG {dag_id} was not built: {why}")
    return dict(bag.dags), errors


class _Failures(logging.Handler):
    """dag-factory's `Failed to load dag from <file>` log records, by file: the reason a DAG is missing."""

    def __init__(self):
        super().__init__(logging.ERROR)
        self.by_file: dict[str, str] = {}

    def emit(self, record):
        if record.msg == "Failed to load dag from %s" and record.exc_info:
            self.by_file[str(Path(record.args[0]).absolute())] = repr(record.exc_info[1])
