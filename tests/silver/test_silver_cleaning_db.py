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

    from silver.readers import CleaningTypeError

    with pytest.raises(CleaningTypeError, match=r"amount.*amountCents.*(bigint|int64|long)"):
        lake.silver(silver_config(lake.source_id, columns=cols))


def sentinel_columns(**ts) -> list[dict]:
    return [
        {"name": "id", "source": "TransactionId"},
        {"name": "updated_at", "source": "UpdatedAt"},
        {"name": "branch", "source": "Branch Code", "trim": True, "null_if": ["N/A"], "map": {"JHB": "Johannesburg"}},
        {"name": "amount", "source": "amountCents", "null_if": ["-1"]},  # an integer column: matched as text
        {"name": "seen", "source": "UpdatedAt", **ts},
    ]


def test_db_sentinels_match_the_string_form_of_integer_and_timestamp_columns(lake):  # noqa: F811
    lake.db.insert(
        (1, "2026-11-20 08:00:00", " n/a ", -1),
        (2, "9999-12-31 00:00:00", "JHB", 5),
        (3, "2026-11-20 08:00:02", "CPT", 6),
    )
    lake.land()

    cols = sentinel_columns(null_if=["9999-12-31 00:00:00"])
    lake.silver(silver_config(lake.source_id, columns=cols))

    rows = {r["id"]: r for r in lake.spark.table(lake.name()).collect()}
    assert rows[1]["amount"] is None and rows[2]["amount"] == 5  # integer stays an integer
    assert rows[2]["seen"] is None and rows[1]["seen"] is not None
    assert (rows[2]["branch"], rows[3]["branch"]) == ("Johannesburg", "CPT")  # mapped; unmapped passes through
    assert rows[1]["branch"] == "n/a"  # trim, but case was not set, so "N/A" does not match
    assert all(r["_rescued_data"] is None for r in rows.values())


def test_db_cast_failure_after_cleaning_is_rescued_with_the_raw_value_and_a_sentinel_is_not(lake):  # noqa: F811
    lake.db.insert(
        (1, "2026-11-20 08:00:00", " N/A ", 1),
        (2, "2026-11-20 08:00:01", " 12x ", 2),
        (3, "2026-11-20 08:00:02", " 7 ", 3),
    )
    lake.land()
    cols = columns(trim=True, null_if=["N/A"], type="int")

    lake.silver(silver_config(lake.source_id, columns=cols))

    rows = {r["id"]: r for r in lake.spark.table(lake.name()).collect()}
    assert (rows[1]["branch"], rows[1]["_rescued_data"]) == (None, None)
    assert (rows[2]["branch"], rows[2]["_rescued_data"]) == (None, '{"branch":" 12x "}')
    assert (rows[3]["branch"], rows[3]["_rescued_data"]) == (7, None)


def test_expr_on_db_columns_runs_after_trim_and_on_the_text_of_non_string_columns(lake):  # noqa: F811
    lake.db.insert((1, "2026-11-20 08:00:00", "  jhb  ", 1050), (2, "2026-11-20 08:00:01", "CPT", 7))
    lake.land()
    cols = columns(trim=True, expr="'br-' || branch")
    cols[3] = {"name": "amount", "source": "amountCents", "type": "int", "expr": "amount - 50"}

    lake.silver(silver_config(lake.source_id, columns=cols))

    rows = {r["id"]: (r["branch"], r["amount"]) for r in lake.spark.table(lake.name()).collect()}
    assert rows == {1: ("br-jhb", 1000), 2: ("br-CPT", -43)}  # -43: the text "7" minus 50, cast


def test_table_string_cleaning_covers_string_and_untyped_string_columns_but_not_others(lake):  # noqa: F811
    lake.db.insert(
        (1, "2026-11-20 08:00:00", "  jhb ", 1),
        (2, "2026-11-20 08:00:01", " N/A ", 2),
    )
    lake.land()
    cols = [
        {"name": "id", "source": "TransactionId", "type": "string"},  # typed string, from an integer column
        {"name": "updated_at", "source": "UpdatedAt"},
        {"name": "branch", "source": "Branch Code"},  # untyped, bronze string
        {"name": "raw_branch", "source": "Branch Code", "trim": False},  # column override of trim
        {"name": "amount", "source": "amountCents"},  # untyped, bronze integer: must not fail on trim
    ]

    lake.silver(
        silver_config(
            lake.source_id, columns=cols, string_cleaning={"trim": True, "case": "upper", "null_if": ["N/A"]}
        )
    )

    rows = {r["id"]: r for r in lake.spark.table(lake.name()).collect()}
    assert (rows["1"]["branch"], rows["2"]["branch"]) == ("JHB", None)
    assert rows["1"]["raw_branch"] == "  JHB "  # case still applies; trim was turned off
    assert rows["2"]["raw_branch"] == " N/A "  # the sentinel does not match untrimmed
    assert (rows["1"]["amount"], rows["2"]["amount"]) == (1, 2)  # integers untouched
