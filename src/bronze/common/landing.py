"""The landing writer: land one bronze load without dlt, complete the way silver reads it (docs/bronze-contract.md).

For custom ingestion (pyarrow and fsspec only; no dlt, docs/db/design.md D1). `land` writes, in this order:

1. each Arrow table as `<bronze_root>/<source_id>/<table>/year=/month=/day=/mode=/<load_id>.<file_id>.parquet`;
2. the `_dlt_loads` entry that makes the load count (`status = 0`), after every data file is in place;
3. for a db `full` load, the snapshot manifest listing the load (silver ignores an unlisted `full` load), unless
   the load is one of several in a snapshot, whose manifest `write_manifest` writes once they all landed.

A failure before step 2 leaves files no reader counts. Nothing is ever overwritten or deleted.
Check the result with `mise run bronze:check`.

The manifest helpers are also bronze_db's own (`bronze.db.manifest`), so both write one format.
"""

from __future__ import annotations

import json
import posixpath
import time
import uuid
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, date, datetime

import fsspec
import pyarrow as pa
import pyarrow.parquet as pq

from .completeness import KINDS, LOADS, MANIFESTS, MODES, needs_manifest
from .config import partition_date as parse_partition_date
from .layout import LAYOUT


class LandingError(ValueError):
    """`land` was called with an argument the contract does not allow; nothing was written."""


@dataclass(frozen=True)
class Landed:
    """One landed load: its id (for the response's `load_ids`), its data files, and its manifest (db `full`)."""

    load_id: str
    files: list[str]
    manifest: str | None = None


def new_load_id() -> str:
    """Epoch seconds with a fractional part, as dlt writes them: `1795437864.2080688`."""
    return f"{time.time():.7f}"


def new_snapshot_id(now: datetime) -> str:
    """Unique and sortable by time: `20261124T093000Z-<8 hex>`."""
    return f"{now.astimezone(UTC):%Y%m%dT%H%M%SZ}-{uuid.uuid4().hex[:8]}"


def manifest_url(bucket_url: str, dataset: str, table: str, snapshot_id: str) -> str:
    return posixpath.join(bucket_url.rstrip("/"), dataset, MANIFESTS, table, f"{snapshot_id}.json")


def write_manifest(bucket_url: str, dataset: str, table: str, snapshot_id: str, load_ids: Iterable[str]) -> str:
    """Write a snapshot manifest (`{"table", "snapshot_id", "load_ids", "written_at"}`) and return its URL."""
    url = manifest_url(bucket_url, dataset, table, snapshot_id)
    body = {
        "table": table,
        "snapshot_id": snapshot_id,
        "load_ids": list(load_ids),
        "written_at": datetime.now(UTC).isoformat(),
    }
    fs, path = fsspec.core.url_to_fs(url)
    fs.makedirs(posixpath.dirname(path), exist_ok=True)  # local filesystems need it; a no-op on object stores
    fs.pipe_file(path, json.dumps(body, indent=2).encode())
    return url


def land(
    bronze_root: str,
    source_id: str,
    table: str,
    data: pa.Table | pa.RecordBatch | Iterable[pa.Table | pa.RecordBatch],
    *,
    kind: str,
    mode: str,
    partition_date: str | date | None = None,
    compression: str = "zstd",
    manifest: bool = True,
) -> Landed:
    """Land one load of `table` for the event's `{partition_date, mode}`: one Parquet file per Arrow table.

    `data` may be a generator: each table is written as it comes, and if it raises, the load stays incomplete
    (no `_dlt_loads` entry, no manifest) and the error propagates.

    A db `full` load gets a manifest listing it alone. For a snapshot made of several loads, pass
    `manifest=False` to each and call `write_manifest` with all their load ids once every one has landed.

    `bronze_root`, `source_id`, `table` (the pipeline's `name`), `mode` and `partition_date` are the event's;
    `kind` is the data source's (`api` or `db`). The rows must already be the kind's bronze rows
    (docs/bronze-contract.md): the writer checks the layout and the markers, not the columns.
    """
    if kind not in KINDS:
        raise LandingError(f"kind must be one of {KINDS}, got {kind!r}")
    if mode not in MODES:
        raise LandingError(f"mode must be one of {MODES}, got {mode!r}")
    for what, value in (("source_id", source_id), ("table", table)):
        if not value or "/" in value:
            raise LandingError(f"{what} must be a non-empty name without '/', got {value!r}")
    day = partition_date if isinstance(partition_date, date) else parse_partition_date(partition_date, LandingError)
    tables = [data] if isinstance(data, pa.Table | pa.RecordBatch) else data  # streamed: one file at a time

    load_id = new_load_id()
    dataset = f"{bronze_root.rstrip('/')}/{source_id}"
    fs, dataset_path = fsspec.core.url_to_fs(dataset)
    files = []
    for t in tables:
        if isinstance(t, pa.RecordBatch):
            t = pa.Table.from_batches([t])
        name = LAYOUT.format(
            table_name=table, YYYY=f"{day:%Y}", MM=f"{day:%m}", DD=f"{day:%d}", mode=mode,
            load_id=load_id, file_id=uuid.uuid4().hex[:10], ext="parquet",
        )  # fmt: skip
        path = posixpath.join(dataset_path, name)
        fs.makedirs(posixpath.dirname(path), exist_ok=True)
        with fs.open(path, "wb") as f:
            pq.write_table(t, f, compression=compression)
        files.append(fs.unstrip_protocol(path))

    # After the data: the entry is what makes the load count. `<source_id>__<table>__<load_id>.jsonl`
    # ends in `__<load_id>` like dlt's own, so the standard functions' state restore reads it the same way.
    entry = posixpath.join(dataset_path, LOADS, f"{source_id}__{table}__{load_id}.jsonl")
    fs.makedirs(posixpath.dirname(entry), exist_ok=True)
    body = {"load_id": load_id, "schema_name": table, "status": 0, "inserted_at": datetime.now(UTC).isoformat()}
    fs.pipe_file(entry, json.dumps(body).encode())

    written = None
    if manifest and needs_manifest(kind, mode):
        snapshot_id = new_snapshot_id(datetime.now(UTC))
        written = write_manifest(bronze_root, source_id, table, snapshot_id, [load_id])
    return Landed(load_id, files, written)
