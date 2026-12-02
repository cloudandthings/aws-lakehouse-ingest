"""silver_glue column cleaning on api columns: `trim` and `case` (docs/silver/design.md S12).

Needs pyspark 4.1.1, Java 17+ and the Iceberg runtime jar: `mise run test:spark`.
"""

from __future__ import annotations

import json
from decimal import Decimal

import pytest
from test_silver_glue import Lake, silver_config

pytestmark = pytest.mark.spark
TS = "2026-11-20T08:00:00Z"


@pytest.fixture
def lakes(request, spark, iceberg_warehouse, bucket, api, tmp_path, monkeypatch):
    """Lakes over one bronze bucket; each `source_id` is its own bronze dataset and silver table."""
    stem = ("clean_" + request.node.name.removeprefix("test_")[:30].lower()).rstrip("_")
    return lambda suffix="": Lake(spark, bucket, iceberg_warehouse, api, tmp_path, monkeypatch, stem + suffix)


def record(i: int, **fields) -> bytes:
    return json.dumps({"id": f"EV-{i}", "updatedAt": TS, **fields}).encode()


def test_a_table_without_cleaning_keys_keeps_its_rows_and_row_hash(lakes):
    """Values and `_row_hash` pinned from the readers before cleaning existed."""
    lake = lakes()
    lake.land(
        record(1, status="  open  ", detail={"amount": {"value": "10.50", "currency": "zar"}}),
        record(2, status="Op\u00a0en\tnow", detail={"amount": {"value": 3, "currency": "ZAR"}}),
    )

    lake.silver(silver_config(lake.source_id, write_mode="scd2"))

    got = {k: (r["status"], str(r["amount"]), r["currency"], r["_row_hash"]) for k, r in lake.rows().items()}
    assert got == {
        "EV-1": ("  open  ", "10.50", "zar", "a4493286ae5ff8a812e195a063fee04889c5db9ace6ed47d1b3de29507a86645"),
        "EV-2": ("Op\u00a0en\tnow", "3.00", "ZAR", "b1d5a39a382ba53714a22413f31e37369e8dba284d632d732a6ce5cda8c49b68"),
    }


TRIMMED = {
    "EV-1": ("  open  ", "open"),  # leading and trailing spaces
    "EV-2": ("open    now", "open now"),  # a run of spaces
    "EV-3": (" open now　", "open now"),  # NBSP and other Unicode spaces
    "EV-4": ("\topen\t\tnow\n", "open now"),  # tab and newline
    "EV-5": ("open\r\nnow later", "open now later"),  # CR LF and the line separator
    "EV-6": ("﻿open", "open"),  # BOM
    "EV-7": ("op​en‌ ‍now", "open now"),  # zero-width characters
    "EV-8": ("open\u0007 \u0000\u001b now\u0085", "open now"),  # control characters
    "EV-9": ("  \t ", ""),  # only whitespace: empty, not null
}


def test_trim_and_case_clean_api_columns_in_silver(lakes):
    lake = lakes()
    lake.land(
        *[record(int(k[3:]), status=raw, code=raw) for k, (raw, _) in TRIMMED.items()],
        record(10, status="  Mixed École  ", code="  Mixed École  "),
    )
    cfg = silver_config(
        lake.source_id,
        columns=[
            {"name": "id", "path": "$.id", "type": "string"},
            {"name": "status", "path": "$.status", "type": "string", "trim": True},
            {"name": "code", "path": "$.code", "type": "string", "trim": True, "case": "upper"},
            {"name": "lower", "path": "$.code", "type": "string", "case": "lower"},
            {"name": "updated_at", "path": "$.updatedAt", "type": "timestamp"},
        ],
    )

    lake.silver(cfg)

    rows = lake.rows()
    assert {k: rows[k]["status"] for k in TRIMMED} == {k: clean for k, (_, clean) in TRIMMED.items()}
    assert rows["EV-2"]["code"] == "OPEN NOW" and rows["EV-10"]["code"] == "MIXED ÉCOLE"
    assert rows["EV-10"]["lower"] == "  mixed école  "  # case alone does not trim
    assert all(r["_rescued_data"] is None for r in rows.values())


NUMBERS = [
    "0", "-0", "1", "-2.5", "0.1", "10.005", "1e2", "1.5E-7", "0.30000000000000004",
    "3.14159265358979323846264338327950288", "12345678901234567.125", "9223372036854775808",
    "1234567890123456789012345678901234567890", "1.7976931348623157e308", "4.9e-324", "1e400", '"7.25"', "true",
]  # fmt: skip
NUMBER_TYPES = {"dbl": "double", "flt": "float", "dec": "decimal(18,2)", "wide": "decimal(38,10)"}
INTEGER_TYPES = {"n": "int", "big": "bigint"}


def numbers_landed(lakes, types: dict[str, str]):
    """The same numbers in two tables: read directly as `type`, and as text first (an api column with `trim`)."""
    records = [f'{{"id": "EV-{i}", "updatedAt": "{TS}", "x": {n}}}'.encode() for i, n in enumerate(NUMBERS)]
    out = []
    for suffix, cleaning in (("_direct", {}), ("_text", {"trim": True})):
        lake = lakes(suffix)
        lake.land(*records)
        columns = [{"name": name, "path": "$.x", "type": t, **cleaning} for name, t in types.items()]
        id_and_cursor = [silver_config("x")["columns"][i] for i in (0, 4)]
        lake.silver(silver_config(lake.source_id, columns=[*id_and_cursor, *columns]))
        rows = lake.rows()
        out.append({NUMBERS[int(k[3:])]: {c: rows[k][c] for c in [*types, "_rescued_data"]} for k in rows})
    return out


def test_an_api_number_read_as_text_then_cast_equals_the_direct_extraction(lakes):
    direct, text = numbers_landed(lakes, NUMBER_TYPES)
    assert len(direct) == len(NUMBERS)
    numbers = [n for n in NUMBERS if n != "true"]  # a JSON boolean is no number: the variant cast makes it 1
    assert {n: text[n] for n in numbers} == {n: direct[n] for n in numbers}
    assert direct["1e400"]["dbl"] == float("inf") and direct['"7.25"']["dec"] == Decimal("7.25")
    assert (direct["true"]["dbl"], text["true"]["dbl"]) == (1.0, None)


def test_an_api_number_the_variant_cast_would_truncate_is_rescued_when_read_as_text(lakes):
    """The decided difference (ticket 02): Spark's text cast is stricter than its variant cast."""
    direct, text = numbers_landed(lakes, INTEGER_TYPES)
    differ = {n: (direct[n], text[n]) for n in NUMBERS if direct[n] != text[n]}
    assert {n: (d["n"], d["big"]) for n, (d, _) in differ.items()} == {
        "-2.5": (-2, -2),
        "0.1": (0, 0),
        "10.005": (10, 10),
        "1e2": (100, 100),
        "1.5E-7": (0, 0),
        "0.30000000000000004": (0, 0),
        "3.14159265358979323846264338327950288": (3, 3),
        "12345678901234567.125": (None, 12345678901234567),
        "4.9e-324": (0, 0),
        "true": (1, 1),
    }
    assert all(t["n"] is None and t["big"] is None and t["_rescued_data"] for _, t in differ.values())
    assert text["1e2"]["_rescued_data"] == '{"n":"100.0","big":"100.0"}'


def test_an_api_number_cast_to_boolean_or_timestamp_is_rescued_when_read_as_text(lakes):
    direct, text = numbers_landed(lakes, {"flag": "boolean", "at": "timestamp"})
    assert direct["10.005"]["flag"] is True and direct["10.005"]["at"] is not None  # epoch seconds
    assert (text["10.005"]["flag"], text["10.005"]["at"]) == (None, None)
    assert text["10.005"]["_rescued_data"] == '{"flag":"10.005","at":"10.005"}'


def sentinel_config(lake, **ov):
    return silver_config(
        lake.source_id,
        columns=[
            {"name": "id", "path": "$.id", "type": "string"},
            {"name": "status", "path": "$.status", "type": "string", "trim": True, "case": "lower",
             "null_if": ["n/a", ""], "map": {"o": "open", "c": "closed"}},
            {"name": "active", "path": "$.active", "type": "boolean", "map": {"Y": "true", "N": "false"}},
            {"name": "qty", "path": "$.qty", "type": "int", "null_if": ["-1"]},
            {"name": "updated_at", "path": "$.updatedAt", "type": "timestamp"},
        ],
        **ov,
    )  # fmt: skip


def test_sentinels_become_null_and_mapped_values_are_replaced_after_trim_and_case(lakes):
    lake = lakes()
    lake.land(
        record(1, status=" N/A ", active="Y", qty=-1),
        record(2, status="  ", active="N", qty=4),  # empty after trim: a sentinel
        record(3, status="O", active="maybe", qty="-1"),  # mapped after case; "maybe" is unmapped
        record(4, status="Pending", active=True, qty=None),  # unmapped passes through
    )

    lake.silver(sentinel_config(lake))

    rows = lake.rows()
    assert {k: r["status"] for k, r in rows.items()} == {"EV-1": None, "EV-2": None, "EV-3": "open", "EV-4": "pending"}
    assert {k: r["active"] for k, r in rows.items()} == {"EV-1": True, "EV-2": False, "EV-3": None, "EV-4": True}
    assert {k: r["qty"] for k, r in rows.items()} == {"EV-1": None, "EV-2": 4, "EV-3": None, "EV-4": None}


def test_a_failed_cast_after_cleaning_is_rescued_raw_and_a_sentinel_is_not(lakes):
    lake = lakes()
    lake.land(record(1, status="x", active="maybe", qty=-1), record(2, status="x", active="Y", qty=" 3x "))

    lake.silver(sentinel_config(lake))

    rows = lake.rows()
    assert json.loads(rows["EV-1"]["_rescued_data"]) == {"active": '"maybe"'}  # the raw JSON text; qty -1 is a sentinel
    assert json.loads(rows["EV-2"]["_rescued_data"]) == {"qty": '" 3x "'}  # raw, not the cleaned text


def test_expr_parses_a_currency_string_into_a_decimal_after_the_earlier_steps(lakes):
    lake = lakes()
    lake.land(
        record(1, price="R 1,234.50"),
        record(2, price="  r 99  "),  # `expr` sees the value after trim and case: lower case "r", no padding
        record(3, price=None),
    )
    cfg = silver_config(
        lake.source_id,
        columns=[
            {"name": "id", "path": "$.id", "type": "string"},
            {
                "name": "price", "path": "$.price", "type": "decimal(18,2)", "trim": True, "case": "lower",
                "expr": "regexp_replace(regexp_replace(price, ',', ''), '^r ', '')",
            },
            {"name": "raw_price", "path": "$.price", "type": "string"},
            {"name": "updated_at", "path": "$.updatedAt", "type": "timestamp"},
        ],
    )  # fmt: skip

    lake.silver(cfg)

    rows = lake.rows()
    assert [rows[k]["price"] for k in ("EV-1", "EV-2", "EV-3")] == [Decimal("1234.50"), Decimal("99.00"), None]
    assert all(r["_rescued_data"] is None for r in rows.values())


def test_an_expr_result_failing_the_cast_is_rescued_with_the_raw_value(lakes):
    lake = lakes()
    lake.land(record(1, price="R abc"))
    cols = [
        {"name": "id", "path": "$.id", "type": "string"},
        {"name": "price", "path": "$.price", "type": "decimal(18,2)", "expr": "regexp_replace(price, '^R ', '')"},
        {"name": "updated_at", "path": "$.updatedAt", "type": "timestamp"},
    ]

    lake.silver(silver_config(lake.source_id, columns=cols))

    assert lake.rows()["EV-1"]["_rescued_data"] == '{"price":"\\"R abc\\""}'  # api: the raw variant as JSON


def test_an_expr_that_raises_under_ansi_fails_the_run(lakes):
    lake = lakes()
    lake.land(record(1, price="R 10"))
    cols = [
        {"name": "id", "path": "$.id", "type": "string"},
        {"name": "price", "path": "$.price", "type": "string", "expr": "cast(price as int)"},
        {"name": "updated_at", "path": "$.updatedAt", "type": "timestamp"},
    ]

    with pytest.raises(Exception, match=r"CAST_INVALID_INPUT|cannot be cast"):
        lake.silver(silver_config(lake.source_id, columns=cols))


def test_expr_sees_the_value_after_null_if_and_map(lakes):
    lake = lakes()
    lake.land(record(1, price="X"), record(2, price="none"), record(3, price="5"))
    cols = [
        {"name": "id", "path": "$.id", "type": "string"},
        {
            "name": "price", "path": "$.price", "type": "string",
            "null_if": ["none"], "map": {"X": "10"}, "expr": "coalesce(price, 'was-null') || '!'",
        },
        {"name": "updated_at", "path": "$.updatedAt", "type": "timestamp"},
    ]  # fmt: skip

    lake.silver(silver_config(lake.source_id, columns=cols))

    rows = lake.rows()
    assert [rows[k]["price"] for k in ("EV-1", "EV-2", "EV-3")] == ["10!", "was-null!", "5!"]


def test_table_string_cleaning_applies_to_string_columns_only_and_a_column_overrides_key_by_key(lakes):
    lake = lakes()
    lake.land(
        record(1, status="  Open ", code="  n/a ", note=" n/a ", qty="n/a"),
        record(2, status=" CLOSED", code=" ok ", note=" ok ", qty="6"),
    )
    cfg = silver_config(
        lake.source_id,
        string_cleaning={"trim": True, "case": "lower", "null_if": ["n/a"]},
        columns=[
            {"name": "id", "path": "$.id", "type": "string", "case": None},  # table case "lower" is overridden
            {"name": "status", "path": "$.status", "type": "string"},
            {"name": "code", "path": "$.code", "type": "string", "null_if": []},  # no sentinels
            {"name": "note", "path": "$.note", "type": "string", "trim": False},  # no trim: " n/a " is not a sentinel
            {"name": "qty", "path": "$.qty", "type": "int"},  # not a string: the table's null_if "n/a" does not apply, so the cast fails and it is rescued
            {"name": "updated_at", "path": "$.updatedAt", "type": "timestamp"},
        ],
    )

    lake.silver(cfg)

    rows = lake.rows()
    assert rows["EV-1"]["id"] == "EV-1"  # the id's own case: None beats the table's "lower"
    assert (rows["EV-1"]["status"], rows["EV-2"]["status"]) == ("open", "closed")
    assert (rows["EV-1"]["code"], rows["EV-2"]["code"]) == ("n/a", "ok")
    assert (rows["EV-1"]["note"], rows["EV-2"]["note"]) == (" n/a ", " ok ")
    assert rows["EV-2"]["qty"] == 6 and rows["EV-1"]["qty"] is None
    assert rows["EV-1"]["_rescued_data"] is not None and rows["EV-2"]["_rescued_data"] is None
