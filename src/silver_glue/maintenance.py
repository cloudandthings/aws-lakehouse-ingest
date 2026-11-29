"""Glue 6.0 entry point of the `iceberg_maintenance` job (docs/silver/design.md S11, docs/silver/maintenance.md).

Arguments:
    --database                   required: the Glue database whose Iceberg tables are maintained
    --table                      optional: only this table (default: every table in the database)
    --warehouse                  Iceberg warehouse, e.g. s3://lake/silver
    --retain_days                snapshot retention in days (default 7)
    --min_snapshots              snapshots always kept (default 5)
    --orphan_days                orphan files must be older than this many days (default 3)
    --quarantine_retention_days  delete quarantine rows older than this (default: keep forever)
Table properties override the arguments for one table: `history.expire.max-snapshot-age-ms`,
`history.expire.min-snapshots-to-keep` and, on a quarantine table, `silver.quarantine-retention-days`.

A failing table does not stop the others; the job fails at the end listing them.
"""

from __future__ import annotations

import argparse
import logging
from datetime import datetime, timedelta, timezone
from collections.abc import Sequence

from pyspark.sql import SparkSession

from .job import CATALOG, session

log = logging.getLogger("silver_glue")

MAX_AGE_PROPERTY = "history.expire.max-snapshot-age-ms"
MIN_SNAPSHOTS_PROPERTY = "history.expire.min-snapshots-to-keep"
QUARANTINE_RETENTION_PROPERTY = "silver.quarantine-retention-days"
QUARANTINE_SUFFIX = "__quarantine"
QUARANTINED_AT = "_quarantined_at"
DAY_MS = 86_400_000


class MaintenanceFailed(Exception):
    """One or more tables failed; the message lists them."""


def parse_args(argv: Sequence[str] | None) -> argparse.Namespace:
    ap = argparse.ArgumentParser(prog="iceberg_maintenance")
    ap.add_argument("--database", required=True)
    ap.add_argument("--table")
    ap.add_argument("--warehouse", required=True)
    ap.add_argument("--retain_days", type=int, default=7)
    ap.add_argument("--min_snapshots", type=int, default=5)
    ap.add_argument("--orphan_days", type=int, default=3)
    ap.add_argument("--quarantine_retention_days", type=int)
    args, _ = ap.parse_known_args(argv)  # Glue adds its own arguments
    return args


def properties(spark: SparkSession, full: str) -> dict[str, str]:
    return {r["key"]: r["value"] for r in spark.sql(f"SHOW TBLPROPERTIES {full}").collect()}


def ago(**delta: int) -> str:
    """A UTC timestamp literal for `now - delta` (the session time zone is UTC)."""
    return (datetime.now(timezone.utc) - timedelta(**delta)).strftime("%Y-%m-%d %H:%M:%S.%f")


def maintain_table(spark: SparkSession, database: str, table: str, args: argparse.Namespace) -> None:
    full = f"{CATALOG}.{database}.{table}"
    ident = f"{database}.{table}"
    props = properties(spark, full)
    max_age_ms = int(props.get(MAX_AGE_PROPERTY, args.retain_days * DAY_MS))
    min_snapshots = int(props.get(MIN_SNAPSHOTS_PROPERTY, args.min_snapshots))
    retention = props.get(QUARANTINE_RETENTION_PROPERTY, args.quarantine_retention_days)
    if table.endswith(QUARANTINE_SUFFIX) and retention is not None:
        days = int(retention)  # validated first: a bad value fails before any rewrite
    else:
        days = None

    system = f"{CATALOG}.system"
    spark.sql(
        f"CALL {system}.rewrite_data_files(table => '{ident}', "
        "options => map('partial-progress.enabled', 'true'))"
    ).collect()
    spark.sql(f"CALL {system}.rewrite_manifests('{ident}')").collect()
    spark.sql(
        f"CALL {system}.expire_snapshots(table => '{ident}', "
        f"older_than => TIMESTAMP '{ago(milliseconds=max_age_ms)}', "
        f"retain_last => {min_snapshots})"
    ).collect()
    spark.sql(
        f"CALL {system}.remove_orphan_files(table => '{ident}', "
        f"older_than => TIMESTAMP '{ago(days=args.orphan_days)}')"
    ).collect()
    if days is not None:
        spark.sql(f"DELETE FROM {full} WHERE {QUARANTINED_AT} < current_timestamp() - INTERVAL '{days}' DAY")


def main(argv: Sequence[str] | None = None, spark: SparkSession | None = None) -> dict:
    """Maintain the database's tables. Returns `{tables, failed}`; raises MaintenanceFailed if any table failed."""
    args = parse_args(argv)
    spark = spark or session(args.warehouse)
    spark.conf.set("spark.sql.session.timeZone", "UTC")  # the cutoff literals below are UTC
    if args.table:
        tables = [args.table]
    else:
        tables = sorted(r["tableName"] for r in spark.sql(f"SHOW TABLES IN {CATALOG}.{args.database}").collect())
    done, failed = [], {}
    for table in tables:
        ident = f"{args.database}.{table}"
        try:
            maintain_table(spark, args.database, table, args)
            done.append(ident)
            log.info("maintained %s", ident)
        except Exception as e:  # noqa: BLE001 - one table must not stop the others
            failed[ident] = f"{type(e).__name__}: {str(e).splitlines()[0] if str(e) else ''}"
            log.error("maintenance failed for %s: %s", ident, failed[ident])
    if failed:
        raise MaintenanceFailed(f"{len(failed)} of {len(tables)} tables failed: " + "; ".join(f"{k} ({v})" for k, v in failed.items()))
    return {"tables": done, "failed": []}


if __name__ == "__main__":  # pragma: no cover
    import sys

    logging.basicConfig(level=logging.INFO)
    main(sys.argv[1:])
