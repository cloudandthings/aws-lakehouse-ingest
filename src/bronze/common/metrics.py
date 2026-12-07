"""CloudWatch Embedded Metric Format output: one JSON line on stdout per record."""

from __future__ import annotations

import json
import time


def emit(namespace: str, pipeline: str, table: str, **values: int) -> None:
    """Print one EMF record carrying `values` (metric name -> count), dimensioned by pipeline and table."""
    record = {
        "_aws": {
            "Timestamp": int(time.time() * 1000),
            "CloudWatchMetrics": [
                {
                    "Namespace": namespace,
                    "Dimensions": [["pipeline", "table"]],
                    "Metrics": [{"Name": name, "Unit": "Count"} for name in values],
                }
            ],
        },
        "pipeline": pipeline,
        "table": table,
        **values,
    }
    print(json.dumps(record), flush=True)
