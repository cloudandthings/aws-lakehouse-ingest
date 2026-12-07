"""The portable core: `run_pipeline(config, request)`. The Lambda handler is a thin wrapper.

Every invocation is treated as a cold start: the local working directory is
dropped and state is restored from bronze. A warm Lambda container therefore
behaves exactly like a cold one, and a half-finished package left in /tmp by a
failed invocation can never be replayed instead of a fresh extract.
"""

from __future__ import annotations

import logging
import os
from collections import Counter
from datetime import UTC, datetime
from typing import Any

import dlt
from dlt.extract.items_transform import LimitItem

from bronze.common.config import partition_datetime
from bronze.common.layout import LAYOUT

from .config import ConfigError, RunRequest, SourceConfig
from .source import make_resource
from .state import bronze_filesystem

log = logging.getLogger(__name__)


def time_limit_stopped(resource) -> bool:
    """Whether dlt's `add_limit(max_time=...)` stopped this resource's extraction.

    dlt 1.32.0 internals: the LimitItem step is shared with the pipe dlt extracts
    from, and sets `exhausted` when an item arrives past the deadline (it then
    closes the generator). Pinned by tests/api/test_api_modes.py.
    """
    limit = resource._pipe.get_by_type(LimitItem)
    return bool(limit is not None and getattr(limit, "exhausted", False))

def bronze_destination(cfg: SourceConfig, req: RunRequest):
    """Filesystem destination with the bronze layout.

    The date in the path is the run date (`partition_date`) in every mode,
    backfills included, so a run that crosses midnight lands in one folder.
    """
    return bronze_filesystem(
        bucket_url=cfg.bucket_url,
        layout=LAYOUT,
        extra_placeholders={"mode": req.mode},
        current_datetime=partition_datetime(req.partition_date),
    )


def run_pipeline(
    cfg: SourceConfig, req: RunRequest, *, pipelines_dir: str | None = None, max_time_s: float | None = None
) -> dict[str, Any]:
    """Run one invocation. Raises on any failure (cursor state then stays where it was).

    `max_time_s` (the caller's time budget) and `cfg.max_time_s` bound extraction
    for split loading; the smaller wins. It applies in incremental mode only, and
    only when every resource is `sorted_ascending`. Callers loop while the
    result's `cut_short` is true (the budget stopped extraction); a run that
    was not cut short is drained, whatever its row count.
    """
    selected = cfg.resources_for(req)
    if req.mode in ("incremental", "backfill"):
        missing = [r.name for r in selected if r.incremental is None]
        if missing:
            raise ConfigError(
                f"mode={req.mode} needs `incremental` on every resource; missing on {missing}. "
                "Endpoints without a cursor run as mode=full."
            )
    # Parquet codec for the files dlt writes (dlt's default is snappy; zstd is ~4x smaller here)
    os.environ["DATA_WRITER__COMPRESSION"] = cfg.parquet_compression

    run_started = datetime.now(UTC)
    pipe = dlt.pipeline(
        pipeline_name=cfg.pipeline_name,  # STABLE: part of the state identity
        dataset_name=cfg.dataset_name,  # STABLE: part of the state identity
        destination=bronze_destination(cfg, req),
        pipelines_dir=pipelines_dir,
    )
    pipe = pipe.drop()  # every invocation is a cold start: state comes from bronze
    future_cursor_rows: Counter[str] = Counter()
    resources = [make_resource(cfg, rc, req, run_started, future_cursor_rows) for rc in selected]

    limits = [x for x in (max_time_s, cfg.max_time_s) if x is not None]
    limited = False
    if limits and req.mode == "incremental":
        if all(rc.incremental.sorted_ascending for rc in selected):
            resources = [r.add_limit(max_time=min(limits)) for r in resources]
            limited = True
        elif cfg.max_time_s is not None:
            log.warning(
                "max_time_s ignored: split loading needs sorted_ascending on every resource, "
                "otherwise a cut-off run would skip older records on later pages"
            )

    info = pipe.run(resources, loader_file_format="parquet")
    norm = pipe.last_trace.last_normalize_info
    rows = {t: n for t, n in (norm.row_counts if norm else {}).items() if not t.startswith("_dlt")}
    return {
        "pipeline_name": cfg.pipeline_name,
        "mode": req.mode,
        "partition_date": req.partition_date.isoformat(),
        "window_start": req.window_start.isoformat() if req.window_start else None,
        "window_end": req.window_end.isoformat() if req.window_end else None,
        "load_ids": list(info.loads_ids),
        "rows": rows,
        "is_empty": not any(rows.values()),
        "time_limited": limited,
        "cut_short": any(time_limit_stopped(r) for r in resources),
        # rows whose cursor was more than max_future_s past started_at: landed with `error`, null cursor
        "future_cursor_rows": {rc.name: future_cursor_rows[rc.name] for rc in selected if rc.incremental},
        "started_at": run_started.isoformat(),
    }
