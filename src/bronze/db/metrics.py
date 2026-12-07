"""CloudWatch Embedded Metric Format output: one JSON line on stdout per table and metric set."""

from __future__ import annotations

from bronze.common import metrics

NAMESPACE = "bronze_db"


def emit(pipeline: str, table: str, **values: int) -> None:
    """Print one EMF record carrying `values` (metric name -> count), dimensioned by pipeline and table."""
    metrics.emit(NAMESPACE, pipeline, table, **values)
