"""`silver_glue.maintenance` (the iceberg_maintenance Glue job) on the local Iceberg Hadoop catalog.

Needs pyspark 4.1.1, Java 17+ and the Iceberg runtime jar: `mise run test:spark`.
"""

from __future__ import annotations

import pytest

pytest.importorskip("pyspark", reason="uv sync --group silver")  # maintenance imports Spark at import

from silver_glue import maintenance

pytestmark = pytest.mark.spark


@pytest.fixture
def db(spark, request):
    name = "maint_" + request.node.name.removeprefix("test_")[:30].lower()
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS glue_catalog.{name}")
    return name


def make_table(spark, db, table, appends=6, props=""):
    full = f"glue_catalog.{db}.{table}"
    spark.sql(f"CREATE TABLE {full} (id int, _quarantined_at timestamp) USING iceberg {props}")
    for i in range(appends):  # one small file and one snapshot each
        spark.sql(f"INSERT INTO {full} VALUES ({i}, current_timestamp())")
    return full


def files(spark, full):
    return spark.table(f"{full}.files").count()


def snapshots(spark, full):
    return spark.table(f"{full}.snapshots").count()


def run(spark, db, *extra):
    return maintenance.main(["--database", db, "--warehouse", "ignored", *extra], spark=spark)


def test_expires_old_snapshots_and_compacts_small_files(spark, db):
    full = make_table(spark, db, "t")
    assert (files(spark, full), snapshots(spark, full)) == (6, 6)

    summary = run(spark, db, "--retain_days", "0", "--min_snapshots", "2")

    assert files(spark, full) == 1  # bin-packed
    assert snapshots(spark, full) == 2  # the rewrites joined the 6; all but the newest 2 expired
    assert summary["tables"] == [f"{db}.t"] and summary["failed"] == []
    assert spark.table(full).count() == 6


def test_recent_snapshots_survive_the_default_retention(spark, db):
    full = make_table(spark, db, "t")
    run(spark, db)
    assert snapshots(spark, full) == 8  # 6 appends + two rewrites, all younger than 7 days


def test_table_property_overrides_the_argument(spark, db):
    full = make_table(spark, db, "t", props="TBLPROPERTIES ('history.expire.min-snapshots-to-keep'='4')")
    run(spark, db, "--retain_days", "0", "--min_snapshots", "1")
    assert snapshots(spark, full) == 4


def test_table_limits_the_run_to_one_table(spark, db):
    a = make_table(spark, db, "a")
    b = make_table(spark, db, "b")

    summary = run(spark, db, "--table", "a")

    assert summary["tables"] == [f"{db}.a"]
    assert files(spark, a) == 1 and files(spark, b) == 6


def test_a_failing_table_does_not_stop_the_others_and_is_named(spark, db):
    bad = make_table(spark, db, "a_bad__quarantine", props="TBLPROPERTIES ('silver.quarantine-retention-days'='soon')")
    good = make_table(spark, db, "b_good")

    with pytest.raises(maintenance.MaintenanceFailed, match=f"{db}.a_bad") as e:
        run(spark, db)

    assert f"{db}.b_good" not in str(e.value)
    assert files(spark, good) == 1  # processed after the failure
    assert spark.table(bad).count() == 6


def test_quarantine_rows_older_than_retention_are_deleted(spark, db):
    q = f"glue_catalog.{db}.events__quarantine"
    spark.sql(f"CREATE TABLE {q} (id int, _quarantined_at timestamp) USING iceberg")
    spark.sql(f"INSERT INTO {q} VALUES (1, current_timestamp() - INTERVAL 10 DAYS), (2, current_timestamp())")
    plain = make_table(spark, db, "events", appends=1)
    spark.sql(f"INSERT INTO {plain} VALUES (99, current_timestamp() - INTERVAL 10 DAYS)")

    run(spark, db, "--quarantine_retention_days", "5")

    assert [r.id for r in spark.table(q).collect()] == [2]
    assert spark.table(plain).count() == 2  # only quarantine tables are trimmed


def test_quarantine_property_overrides_the_argument(spark, db):
    q = f"glue_catalog.{db}.events__quarantine"
    spark.sql(f"CREATE TABLE {q} (id int, _quarantined_at timestamp) USING iceberg "
              "TBLPROPERTIES ('silver.quarantine-retention-days'='30')")
    spark.sql(f"INSERT INTO {q} VALUES (1, current_timestamp() - INTERVAL 10 DAYS)")

    run(spark, db, "--quarantine_retention_days", "5")

    assert spark.table(q).count() == 1


def test_quarantine_is_kept_without_any_retention(spark, db):
    q = f"glue_catalog.{db}.events__quarantine"
    spark.sql(f"CREATE TABLE {q} (id int, _quarantined_at timestamp) USING iceberg")
    spark.sql(f"INSERT INTO {q} VALUES (1, current_timestamp() - INTERVAL 400 DAYS)")
    run(spark, db)
    assert spark.table(q).count() == 1
