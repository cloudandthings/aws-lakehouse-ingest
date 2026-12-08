"""Snapshot manifests: which loads make up one complete `mode=full` snapshot of a table (docs/bronze-contract.md).

A `full` load counts for silver only if a manifest lists it. A single-invocation
full run writes one manifest per table on success; paged snapshots get theirs
from `finalize`, in the same format:

    <bucket_url>/<dataset>/_manifests/<name>/<snapshot_id>.json
    {"table": <name>, "snapshot_id": ..., "load_ids": [...], "written_at": <ISO-8601 UTC>}

The format is written by `bronze.common.landing`, which custom ingestion lands through too.
"""

from __future__ import annotations

from bronze.common.landing import manifest_url, new_snapshot_id, write_manifest

from .config import ConfigError, RunRequest, SourceConfig

__all__ = ["finalize", "manifest_url", "new_snapshot_id", "write_manifest"]


def finalize(cfg: SourceConfig, req: RunRequest) -> dict:
    """`{"mode": "finalize"}`: write the manifest that makes a paged snapshot's loads count for silver."""
    known = [t.name for t in cfg.tables]
    if req.table not in known:
        raise ConfigError(f'mode=finalize: unknown table {req.table!r}; this config has {known}')
    url = write_manifest(cfg.bucket_url, cfg.dataset_name, req.table, req.snapshot_id, req.load_ids)
    return {
        "pipeline_name": cfg.pipeline_name,
        "mode": "finalize",
        "table": req.table,
        "snapshot_id": req.snapshot_id,
        "load_ids": list(req.load_ids),
        "manifest": url,
    }
