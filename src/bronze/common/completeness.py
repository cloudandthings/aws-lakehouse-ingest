"""When a bronze data file counts (docs/bronze-contract.md, Completeness): the rules every reader shares.

silver_glue's readers, the landing writer and `bronze:check` all take the file-name pattern, the marker
folders and the manifest rule from here, so they cannot drift. Standard library only: the Glue zip ships it.
"""

from __future__ import annotations

import re

KINDS = ("api", "db")
MODES = ("incremental", "full", "backfill")

LOAD_ID = re.compile(r"[0-9]+\.[0-9]+")  # epoch seconds, digits on both sides of one dot
FILE_ID = re.compile(r"[A-Za-z0-9_-]+")
# `{load_id}.{file_id}.parquet` at the end of a data file's path: a file that does not match never counts
LOAD_ID_FROM_FILE = r"/([0-9]+\.[0-9]+)\.[^/]+\.parquet$"
_LOAD_ID_FROM_FILE = re.compile(LOAD_ID_FROM_FILE)

LOADS = "_dlt_loads"  # completed loads, below the dataset: one JSON line per load, `status = 0` when complete
MANIFESTS = "_manifests"  # db `full` snapshots, below the dataset: `_manifests/<table>/<snapshot_id>.json`


def load_id_of(path: str) -> str | None:
    """The load id in a data file's path, or None when its name is not `{load_id}.{file_id}.parquet`."""
    match = _LOAD_ID_FROM_FILE.search("/" + path)
    return match.group(1) if match else None


def needs_manifest(kind: str, mode: str) -> bool:
    """A db `full` load counts only when a snapshot manifest lists it; every other load, by its `_dlt_loads` entry."""
    return kind == "db" and mode == "full"


def loads_folder(dataset: str) -> str:
    return f"{dataset.rstrip('/')}/{LOADS}"


def manifests_folder(dataset: str, table: str) -> str:
    return f"{dataset.rstrip('/')}/{MANIFESTS}/{table}"
