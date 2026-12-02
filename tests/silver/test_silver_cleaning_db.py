"""silver_glue column cleaning on db columns: `trim` and `case` (docs/silver/design.md S12).

Needs pyspark 4.1.1, Java 17+ and the Iceberg runtime jar: `mise run test:spark`.
"""

from __future__ import annotations

import pytest
from test_silver_glue_db import lake, silver_config  # noqa: F401  (the `lake` fixture runs on both backends)

pytestmark = pytest.mark.spark


def columns(**branch) -> list[dict]:
    return [
        {"name": "id", "source": "TransactionId"},
        {"name": "updated_at", "source": "UpdatedAt"},
        {"name": "branch", "source": "Branch Code", **branch},
        {"name": "amount", "source": "amountCents"},
    ]


def test_trim_and_case_clean_db_columns_including_char_padding(lake):  # noqa: F811
    lake.db.insert(
        (1, "2026-11-20 08:00:00", "JHB       ", 1),  # CHAR(10)-style trailing padding
        (2, "2026-11-20 08:00:01", "  Cape\tTown​ ", 2),
        (3, "2026-11-20 08:00:02", None, 3),
    )
    lake.land()

    lake.silver(silver_config(lake.source_id, columns=columns(trim=True, case="upper")))

    rows = {r["id"]: r["branch"] for r in lake.spark.table(lake.name()).collect()}
    assert rows == {1: "JHB", 2: "CAPE TOWN", 3: None}


def test_a_db_table_without_cleaning_keys_keeps_its_values(lake):  # noqa: F811
    lake.db.insert((1, "2026-11-20 08:00:00", "JHB  ", 1))
    lake.land()

    lake.silver(silver_config(lake.source_id))

    [row] = lake.spark.table(lake.name()).collect()
    assert row["branch"] == "JHB  "


@pytest.mark.parametrize("key", [{"trim": True}, {"case": "lower"}])
def test_cleaning_a_non_string_bronze_column_fails_the_run_naming_it(lake, key):  # noqa: F811
    lake.db.insert((1, "2026-11-20 08:00:00", "JHB", 100))
    lake.land()
    cols = columns()
    cols[3] = {"name": "amount", "source": "amountCents", **key}

    with pytest.raises(Exception, match=r"amount.*amountCents.*(bigint|int64|long)"):
        lake.silver(silver_config(lake.source_id, columns=cols))


def test_expr_on_db_columns_runs_after_trim_and_on_the_text_of_non_string_columns(lake):  # noqa: F811
    lake.db.insert((1, "2026-11-20 08:00:00", "  jhb  ", 1050), (2, "2026-11-20 08:00:01", "CPT", 7))
    lake.land()
    cols = columns(trim=True, expr="'br-' || branch")
    cols[3] = {"name": "amount", "source": "amountCents", "type": "int", "expr": "amount - 50"}

    lake.silver(silver_config(lake.source_id, columns=cols))

    rows = {r["id"]: (r["branch"], r["amount"]) for r in lake.spark.table(lake.name()).collect()}
    assert rows == {1: ("br-jhb", 1000), 2: ("br-CPT", -43)}  # -43: the text "7" minus 50, cast
