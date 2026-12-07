"""State is restored only from a completed load (docs/api/design.md, "State from completed loads")."""

import inspect

import dlt
import pytest
from conftest import bronze_rows, event, make_config
from dlt.destinations.impl.filesystem.filesystem import FilesystemClient

from bronze.api import RunRequest, SourceConfig, run_pipeline
from bronze.api.state import CompletedLoadStateClient


class Killed(Exception):
    """Stands in for the Lambda dying between dlt's state write and its `_dlt_loads` write."""


def kill_before_load_entry(*_args, **_kwargs):
    raise Killed


def files(bucket, table) -> list:
    return sorted(p.relative_to(bucket) for p in (bucket / "vendor" / table).rglob("*") if p.is_file())


def test_a_run_killed_after_its_state_write_is_re_landed(bucket, api, pipelines_dir, monkeypatch):
    cfg = SourceConfig.from_dict(make_config(bucket, api.base_url))
    api.upsert(event(1, "2026-11-20T08:00:00Z"))
    run_pipeline(cfg, RunRequest(), pipelines_dir=pipelines_dir)

    api.upsert(event(2, "2026-11-21T08:00:00Z"))
    with monkeypatch.context() as m:
        m.setattr(FilesystemClient, "_store_load", kill_before_load_entry)
        with pytest.raises(Exception) as crash:
            run_pipeline(cfg, RunRequest(), pipelines_dir=pipelines_dir)
    assert any(isinstance(e, Killed) for e in chain(crash.value))
    orphan_state = files(bucket, "_dlt_pipeline_state")
    assert len(orphan_state) == 2  # the killed run wrote its state, but no `_dlt_loads` entry

    r = run_pipeline(cfg, RunRequest(), pipelines_dir=pipelines_dir)
    assert r["rows"] == {"events_raw": 1}  # EV-002 again: the cursor came from the completed load
    assert api.queries[-1]["updated_since"] == "2026-11-20T08:00:00+00:00"
    assert sorted(x["record_id"] for x in bronze_rows(bucket)) == ["EV-001", "EV-002", "EV-002"]
    assert set(orphan_state) <= set(files(bucket, "_dlt_pipeline_state"))  # ignored, never deleted


def test_pins_the_dlt_behaviour_the_override_relies_on(bucket, api, pipelines_dir, monkeypatch):
    """Fails on a dlt upgrade that changes it: re-check bronze/api/state.py (and bronze/db/state.py) then."""
    assert dlt.__version__ == "1.32.0"
    assert list(inspect.signature(FilesystemClient.get_stored_state).parameters) == ["self", "pipeline_name"]
    assert CompletedLoadStateClient.get_stored_state is not FilesystemClient.get_stored_state

    writes, restores = [], []
    for name in ("_store_current_state", "_store_load"):
        original = getattr(FilesystemClient, name)
        monkeypatch.setattr(
            FilesystemClient, name, lambda self, load_id, _o=original, _n=name: (writes.append(_n), _o(self, load_id))[1]
        )
    original_restore = CompletedLoadStateClient.get_stored_state
    monkeypatch.setattr(
        CompletedLoadStateClient,
        "get_stored_state",
        lambda self, pipeline_name: (restores.append(pipeline_name), original_restore(self, pipeline_name))[1],
    )
    cfg = SourceConfig.from_dict(make_config(bucket, api.base_url))
    api.upsert(event(1, "2026-11-20T08:00:00Z"))
    run_pipeline(cfg, RunRequest(), pipelines_dir=pipelines_dir)
    assert writes == ["_store_current_state", "_store_load"]  # state first: the gap the override closes
    assert restores == ["test_events"]  # the run restores state through our client


def chain(exc: BaseException):
    while exc is not None:
        yield exc
        exc = exc.__cause__ or exc.__context__
