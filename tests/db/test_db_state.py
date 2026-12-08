"""bronze_db restores state only from a completed load (docs/db/design.md, "State")."""

from __future__ import annotations

import inspect
from pathlib import Path

import pyarrow.parquet as pq
import pytest
from dlt.destinations.impl.filesystem.filesystem import FilesystemClient
from test_db_incremental import SourceDB, ids

from bronze.db.handler import handler
from bronze.db.state import CompletedLoadStateClient


class Killed(Exception):
    """Stands in for the Lambda dying between dlt's state write and its `_dlt_loads` write."""


def kill_before_load_entry(*_args, **_kwargs):
    raise Killed


@pytest.fixture
def db(tmp_path: Path) -> SourceDB:
    return SourceDB(tmp_path / "source.sqlite")


def state_files(bucket: Path, dataset: str) -> list[Path]:
    return sorted(p.relative_to(bucket) for p in (bucket / dataset / "_dlt_pipeline_state").rglob("*") if p.is_file())


def landed(bucket: Path, dataset: str) -> list[dict]:
    data = sorted((bucket / dataset / "transactions").rglob("*.parquet"))
    return [r for f in data for r in pq.read_table(f).to_pylist()]


def chain(exc: BaseException | None):
    while exc is not None:
        yield exc
        exc = exc.__cause__ or exc.__context__


# The incremental pipeline name, a separate one a parallel backfill could use, and the one the paged-snapshot
# and windowed-backfill state machines get from Terraform (<source_id>__<name>_parallel, the pipeline module's
# parallel_bronze_config; docs/db/design.md): the destination, not the name, decides how state is restored.
@pytest.mark.parametrize(
    "pipeline_name", ["core_banking", "core_banking_backfill", "core_banking__transactions_parallel"]
)
@pytest.mark.parametrize("backend", ["pyarrow", "connectorx"])
def test_a_run_killed_after_its_state_write_is_re_landed(
    db, bucket, pipelines_dir, monkeypatch, pipeline_name, backend
):
    monkeypatch.setenv("DLT_DATA_DIR", pipelines_dir)
    config = {
        "pipeline_name": pipeline_name,
        "dataset_name": "core_banking",
        "bucket_url": bucket.as_uri(),
        "connection": {"dialect": "sqlite", "path": str(db.path)},
        "tables": [
            {
                "name": "transactions",
                "table": "Transactions",
                "primary_key": ["TransactionId"],
                "cursor": {"column": "UpdatedAt", "type": "timestamp", "initial_value": "2026-01-01T00:00:00Z"},
                "backend": backend,
            }
        ],
    }
    db.insert((1, "2026-11-20 08:00:00", "JHB", 100))
    handler({"config": config}, None)

    db.insert((2, "2026-11-21 08:00:00", "CPT", 200))
    with monkeypatch.context() as m:
        m.setattr(FilesystemClient, "_store_load", kill_before_load_entry)
        with pytest.raises(Exception) as crash:
            handler({"config": config}, None)
    assert any(isinstance(e, Killed) for e in chain(crash.value))
    orphan_state = state_files(bucket, "core_banking")
    assert len(orphan_state) == 2  # the killed run wrote its state, but no `_dlt_loads` entry

    r = handler({"config": config}, None)
    assert r["rows"] == {"transactions": 1}  # row 2 again: the cursor came from the completed load
    assert ids(landed(bucket, "core_banking")) == [1, 2, 2]
    assert set(orphan_state) <= set(state_files(bucket, "core_banking"))  # ignored, never deleted


def test_overrides_the_dlt_method_it_means_to():
    """The dlt pin itself (version, write order) is tests/api/test_api_state.py's."""
    assert list(inspect.signature(FilesystemClient.get_stored_state).parameters) == ["self", "pipeline_name"]
    assert CompletedLoadStateClient.get_stored_state is not FilesystemClient.get_stored_state
    assert issubclass(CompletedLoadStateClient, FilesystemClient)
