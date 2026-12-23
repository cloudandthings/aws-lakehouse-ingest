# Silver maintenance: `iceberg_maintenance`

One Glue job, `<name_prefix>-iceberg-maintenance` (module `silver.maintenance`), keeps Iceberg
tables healthy. Managed optimizers are not available in af-south-1, so Airflow runs it weekly
(design: [design.md](design.md#s11-maintenance)):
`lakehouse_platform` renders the DAG `iceberg_maintenance` (schedule `maintenance_schedule`, default
`0 3 * * 0` UTC; extra arguments `maintenance_arguments`;
[terraform/README.md](../../terraform/README.md#the-lakehouse-platform)).
`silver:package` builds its entry script, `maintenance_job.py`, next to `silver_job.py`; both
use `silver_glue.zip`.

## Arguments

| Argument | Meaning | Default |
|---|---|---|
| `--database` | Glue database to maintain (required) | |
| `--warehouse` | Iceberg warehouse, e.g. `s3://lake/silver` (required) | |
| `--table` | Maintain only this table | every table in the database |
| `--retain_days` | Snapshot retention in days | 7 |
| `--min_snapshots` | Snapshots always kept | 5 |
| `--orphan_days` | Orphan files must be older than this many days | 3 |
| `--quarantine_retention_days` | Delete quarantine rows older than this | keep forever |

Glue's own arguments (`--JOB_NAME`, ...) are ignored. The deployed job has `--database` (the
`silver` database) and `--warehouse` as default arguments; the DAG passes `--database` and
`maintenance_arguments`. Gold (another repo) runs the same job with `--database gold`.

## What it does, per table

1. `rewrite_data_files` (bin-pack, `partial-progress.enabled`: a conflict with a concurrent
   write loses one file group, not the run).
2. `rewrite_manifests`.
3. `expire_snapshots`: older than the retention, never below the minimum count.
4. `remove_orphan_files` older than `--orphan_days`.
5. Quarantine tables only (names ending `__quarantine`): delete rows whose `_quarantined_at`
   is older than the retention.

It is not serialised against silver writes; Iceberg's commit retries cover the overlap.

## Per-table overrides

A table property wins over the argument for that table:

| Property | Overrides |
|---|---|
| `history.expire.max-snapshot-age-ms` | `--retain_days` |
| `history.expire.min-snapshots-to-keep` | `--min_snapshots` |
| `silver.quarantine-retention-days` | `--quarantine_retention_days` |

The silver job sets `silver.quarantine-retention-days` on a table's quarantine table from the
config's `quarantine_retention_days` whenever a run has rows to quarantine, so the config is the
usual way to set it. Removing the key from the config leaves the property in place.

## Failures

A failing table does not stop the others. The job logs each failure and, after the last
table, fails with `MaintenanceFailed` naming every failed table (for example a quarantine
retention property that is not an integer).
