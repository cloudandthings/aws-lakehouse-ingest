"""Template for custom ingestion: a Lambda handler that lands one load through the landing writer.

Copy it, replace `fetch_rows`, and point `bronze.custom` at it (function_arn, package, or, as the
body of a state machine task, the same event). The event and response are the contract in
docs/bronze-contract.md "Custom ingestion"; the guide is docs/custom.md.

Ship `src/bronze/common/` in the zip beside this file, with pyarrow and fsspec (and s3fs for S3).
It must not need dlt. Check what you landed with `mise run bronze:check`.
"""

from __future__ import annotations

from collections.abc import Iterator
from datetime import UTC, datetime

import pyarrow as pa

from bronze.common.landing import land

KIND = "db"  # the data source's kind: "db" lands typed columns, "api" lands the 12-column record rows


def fetch_rows(event: dict) -> Iterator[pa.Table]:
    """Yield the rows for this run as Arrow tables (one Parquet file each). Replace this.

    `event["config"]` is `bronze.custom.config`, verbatim: resolve its secret references here.
    A db row is the source's columns with their names and types, plus `_extracted_at`
    (`timestamp[us, UTC]`, the run start). A column's type must never change for this table.
    """
    extracted = datetime.now(UTC)
    yield pa.table(
        {
            "order_id": pa.array([1, 2, 3], pa.int64()),
            "updated_at": pa.array([datetime(2026, 11, 20, 8, 0, i) for i in range(3)], pa.timestamp("us")),
            "_extracted_at": pa.array([extracted] * 3, pa.timestamp("us", tz="UTC")),
        }
    )


def handler(event: dict, context) -> dict:
    if event["mode"] not in ("incremental", "full"):  # a mode you do not support must fail the invocation
        raise ValueError(f"mode {event['mode']!r} is not supported")
    landed = land(
        event["bronze_root"],
        event["source_id"],
        event["table"],
        fetch_rows(event),  # a generator: if it raises midway the load never completes and silver ignores it
        kind=KIND,
        mode=event["mode"],
        partition_date=event["partition_date"],
    )
    # drained: one invocation lands everything. To work in slices, return cut_short=True until done.
    return {"load_ids": [landed.load_id], "time_limited": False, "cut_short": False}
