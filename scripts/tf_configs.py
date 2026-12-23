"""`mise run tf:configs`: validate what the Terraform examples render, before anything is applied.

Input: the `terraform test -json -verbose` output of each example's tests/plan.tftest.hcl (its
`plan` run carries the planned outputs). Checks, per example:

- `configs`: every bronze config through `bronze_api` / `bronze_db` `SourceConfig.from_dict`
- `silver_configs`: every silver config through `silver.config.SilverConfig.from_dict`
- `dags`: every DAG YAML, with the src/orchestration/ scaffolding, into an Airflow `DagBag`: no import
  errors, and every DAG the YAML declares was built (dag-factory only logs one it cannot build)
- `custom_dags` (optional): `{<source_id>__<name>: {dag, spec}}`, each custom DAG file with its spec
  beside it, into the same `DagBag`: no import errors, and the file defines exactly one DAG,
  `<source_id>__<name>` (docs/orchestration/design.md O19)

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
SCAFFOLDING = ROOT / "src" / "orchestration"
# dag-factory's top-level keys that are not DAGs
NOT_DAGS = ("default", "task_groups")
CHECKED = ("configs", "silver_configs", "dags")


def main(argv: list[str]) -> int:
    """argv: one `terraform test -json -verbose` output file per example, named `<example>.<ext>`."""
    failed = False
    with tempfile.TemporaryDirectory(prefix="tf_configs_") as tmp:
        for name in argv:
            example = Path(name).stem
            try:
                outputs = planned_outputs(Path(name).read_text().splitlines())
                errors = check_outputs(outputs, Path(tmp) / example)
            except ValueError as e:
                errors = [str(e)]
            for error in errors:
                print(f"{example}: {error}")
            if not errors:
                print(f"{example}: ok ({_counts(outputs)})")
            failed |= bool(errors)
    return 1 if failed else 0


def _counts(outputs: dict[str, Any]) -> str:
    import yaml

    silver = sum(len(tables or {}) for tables in outputs["silver_configs"].values())
    dags = sum(len([k for k in yaml.safe_load(t) if k not in NOT_DAGS]) for t in outputs["dags"].values() if t)
    dags += len(outputs.get("custom_dags") or {})
    return f"{len(outputs['configs'])} bronze configs, {silver} silver configs, {dags} DAGs"


def planned_outputs(lines: list[str]) -> dict[str, Any]:
    """The outputs the passing `plan` run planned, from Terraform's machine-readable test UI."""
    messages = [json.loads(line) for line in lines if line.strip()]
    summary = next((m["test_summary"] for m in messages if m.get("type") == "test_summary"), None)
    if summary is None or summary.get("status") != "pass":
        raise ValueError(f"terraform test did not pass: {summary}")
    plans = [m["test_plan"] for m in messages if m.get("type") == "test_plan" and m.get("@testrun") == "plan"]
    if len(plans) != 1:
        raise ValueError(f"expected one test_plan of a run named plan (terraform test -verbose), got {len(plans)}")
    changes = plans[0]["output_changes"]
    missing = [k for k in CHECKED if k not in changes or "after" not in changes[k]]
    if missing:
        raise ValueError(f"outputs missing or unknown at plan: {', '.join(missing)}")
    return {k: v["after"] for k, v in changes.items() if "after" in v}


def check_outputs(outputs: dict[str, Any], dags_folder: Path) -> list[str]:
    """Every problem in one example's rendered `configs`, `silver_configs` and `dags`, each prefixed by where it is."""
    from bronze.api.config import SourceConfig as ApiConfig
    from bronze.db.config import SourceConfig as DbConfig
    from silver.config import SilverConfig

    def bronze(data):
        return (DbConfig if "connection" in data else ApiConfig).from_dict(data)

    errors = []
    for name, text in (outputs.get("configs") or {}).items():
        if text is not None:
            errors += _check(f"configs.{name}", text, bronze)
    for source, tables in (outputs.get("silver_configs") or {}).items():
        for table, text in (tables or {}).items():
            errors += _check(f"silver_configs.{source}.{table}", text, SilverConfig.from_dict)
    dag_yamls = {name: text for name, text in (outputs.get("dags") or {}).items() if text is not None}
    custom_dags = outputs.get("custom_dags") or {}
    if dag_yamls or custom_dags:
        errors += load_dags(dag_yamls, dags_folder, custom_dags)[1]
    return errors


def _check(where: str, text: str, validate) -> list[str]:
    try:
        validate(json.loads(text))
    except (ValueError, TypeError) as e:  # every ConfigError is a ValueError, as is a JSONDecodeError
        return [f"{where}: {e}"]
    return []


def load_dags(
    dag_yamls: dict[str, str],
    dags_folder: Path,
    custom_dags: dict[str, dict[str, str]] | None = None,
    dags_root: Path | None = None,
) -> tuple[dict[str, Any], list[str]]:
    """Deploy the scaffolding, `{name: yaml}` as `<name>.yaml` and `{name: {dag, spec}}` (custom DAGs,
    docs/orchestration/design.md O19) as `<name>.py` and `<name>.json` into `dags_folder`, and load
    it as Airflow does. `dags_root` is the DAG folder Airflow scans when it is a parent of `dags_folder`
    (a shared folder with the scaffolding in a subfolder); default `dags_folder`.

    Returns the DAGs by id and one error per import error, per DAG a YAML declares but nobody built,
    and per custom DAG file that does not define exactly one DAG, `<name>` (its `<source_id>__<name>`).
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
    for name, files in (custom_dags or {}).items():
        (dags_folder / f"{name}.py").write_text(files["dag"])
        (dags_folder / f"{name}.json").write_text(files["spec"])

    failures = _Failures()
    logging.getLogger().addHandler(failures)
    try:
        bag = BundleDagBag(dag_folder=dags_root or dags_folder, bundle_path=dags_root or dags_folder)
    finally:
        logging.getLogger().removeHandler(failures)

    errors = [f"{file}: {error}" for file, error in bag.import_errors.items()]
    for dag_id, name in declared.items():
        if dag_id not in bag.dags:
            why = failures.by_file.get(str(dags_folder / f"{name}.yaml"), "see the log above")
            errors.append(f"{name}.yaml: DAG {dag_id} was not built: {why}")
    for name in custom_dags or {}:
        path = str((dags_folder / f"{name}.py").absolute())
        ids = sorted(d for d, dag in bag.dags.items() if str(Path(dag.fileloc).absolute()) == path)
        if ids != [name]:
            found = f"DAG {', '.join(ids)}" if ids else "no DAG"
            errors.append(f"{name}.py: defines {found}; a custom DAG defines exactly one DAG, {name}")
    return dict(bag.dags), errors


class _Failures(logging.Handler):
    """dag-factory's `Failed to load dag from <file>` log records, by file: the reason a DAG is missing."""

    def __init__(self):
        super().__init__(logging.ERROR)
        self.by_file: dict[str, str] = {}

    def emit(self, record):
        if record.msg == "Failed to load dag from %s" and record.exc_info:
            self.by_file[str(Path(record.args[0]).absolute())] = repr(record.exc_info[1])


if __name__ == "__main__":
    # Never read the developer's ~/airflow: a throwaway AIRFLOW_HOME, set before Airflow is imported.
    with tempfile.TemporaryDirectory(prefix="airflow_home_") as home:
        os.environ["AIRFLOW_HOME"] = home
        os.environ["AIRFLOW__CORE__LOAD_EXAMPLES"] = "False"
        os.environ["AIRFLOW__LOGGING__LOGGING_LEVEL"] = "WARNING"
        sys.exit(main(sys.argv[1:]))
