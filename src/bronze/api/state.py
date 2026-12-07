"""Restore dlt state only from a completed load (docs/api/design.md, "State from completed loads").

dlt 1.32.0's filesystem client writes the pipeline state file before the
`_dlt_loads` entry (`complete_load`: `_store_current_state`, then `_store_load`)
and restores the newest state file without checking that its load completed.
A run killed between the two writes would leave a state whose cursor covers
rows silver never reads, and the next run would start from it. This client
restores the newest state whose `load_id` has a `status = 0` `_dlt_loads`
entry instead. Other state files are ignored, never deleted.

bronze_db has its own copy (docs/db/design.md D1: no dlt-facing code in
bronze.common). `tests/api/test_api_state.py` pins the dlt behaviour it relies on.
"""

from __future__ import annotations

import json
import logging
import posixpath
from typing import Any

from dlt.common.destination.client import StateInfo
from dlt.common.destination.exceptions import DestinationUndefinedEntity
from dlt.common.destination.reference import DestinationReference
from dlt.common.schema.typing import C_DLT_LOAD_ID
from dlt.destinations import filesystem
from dlt.destinations.impl.filesystem.filesystem import FILENAME_SEPARATOR, FilesystemClient

log = logging.getLogger(__name__)


class CompletedLoadStateClient(FilesystemClient):
    def get_stored_state(self, pipeline_name: str) -> StateInfo | None:
        candidates = sorted(
            ((parts[1], path) for path, parts in self._list_dlt_table_files(self.schema.state_table_name, pipeline_name)),
            reverse=True,  # newest first, compared as dlt compares them (strings)
        )
        if not candidates:
            return None
        entries = self._load_entries()
        for load_id, path in candidates:
            if self._completed(entries.get(load_id, ())):
                return self._read_state(path)
            log.warning("ignoring state %s: load %s has no completed _dlt_loads entry", path, load_id)
        return None

    def _load_entries(self) -> dict[str, list[str]]:
        """`_dlt_loads` file paths by load id (`<schema_name>__<load_id>.jsonl`)."""
        try:
            paths = self.list_table_files(self.schema.loads_table_name)
        except DestinationUndefinedEntity:
            return {}
        entries: dict[str, list[str]] = {}
        for path in paths:
            stem, ext = posixpath.splitext(posixpath.basename(path))
            parts = stem.rsplit(FILENAME_SEPARATOR, maxsplit=1)
            if ext == ".jsonl" and len(parts) == 2:
                entries.setdefault(parts[1], []).append(path)
        return entries

    def _completed(self, paths: list[str]) -> bool:
        return any(json.loads(self.fs_client.read_text(p, encoding="utf-8")).get("status") == 0 for p in paths)

    def _read_state(self, path: str) -> StateInfo:
        """As dlt's own `get_stored_state` reads the file it selects."""
        state: dict[str, Any] = json.loads(self.fs_client.read_text(path, encoding="utf-8"))
        if load_id := state.pop("dlt_load_id", None):  # state written before dlt 0.5
            state[C_DLT_LOAD_ID] = load_id
        return StateInfo(**state)


class bronze_filesystem(filesystem):  # noqa: N801 (dlt names destination factories in lowercase)
    """dlt's filesystem destination with `CompletedLoadStateClient`.

    `destination_type` stays dlt's, so state written before this class existed
    (and after) records the same destination.
    """

    @property
    def client_class(self) -> type[FilesystemClient]:
        return CompletedLoadStateClient

    @property
    def destination_type(self) -> str:
        return DestinationReference.normalize_type(f"{filesystem.__module__}.{filesystem.__qualname__}")
