"""silver_glue config rules that need no Spark."""

from __future__ import annotations

from datetime import date

import pytest

from silver.config import ConfigError, SilverConfig

BASE = {
    "source_id": "vendor",
    "table": "orders",
    "kind": "api",
    "columns": [
        {"name": "id", "path": "$.id", "type": "string"},
        {"name": "changed", "path": "$.changed", "type": "timestamp"},
    ],
    "key": ["id"],
    "cursor": "changed",
}


def test_derived_columns_are_silver_columns():
    cfg = SilverConfig.from_dict(BASE | {"derived": [{"name": "id_upper", "expr": "upper(id)"}]})
    assert cfg.column_names == ["id", "changed", "id_upper"]


@pytest.mark.parametrize("override", [{"key": ["k"]}, {"cursor": "k"}])
def test_key_and_cursor_cannot_be_derived(override):
    with pytest.raises(ConfigError, match="derived"):
        SilverConfig.from_dict(BASE | {"derived": [{"name": "k", "expr": "upper(id)"}]} | override)


def test_bronze_partition_is_the_folder_bronze_writes_for_the_run():
    from datetime import date

    cfg = SilverConfig.from_dict(BASE)
    assert cfg.bronze_dataset("s3://lake/bronze/") == "s3://lake/bronze/vendor"
    assert (
        cfg.bronze_partition("s3://lake/bronze/", "full", date(2026, 1, 5))
        == "s3://lake/bronze/vendor/orders/year=2026/month=01/day=05/mode=full"
    )


def _api_column(**cleaning) -> dict:
    return BASE | {"columns": [{"name": "id", "path": "$.id", "type": "string", **cleaning}, BASE["columns"][1]]}


def test_api_column_cleaning_keys_are_read():
    cfg = SilverConfig.from_dict(_api_column(trim=True, case="upper"))
    assert (cfg.columns[0].trim, cfg.columns[0].case) == (True, "upper")
    assert (cfg.columns[1].trim, cfg.columns[1].case) == (False, None)  # no cleaning by default


@pytest.mark.parametrize(
    ("cleaning", "message"),
    [
        ({"trim": "yes"}, "trim"),
        ({"trim": 1}, "trim"),
        ({"case": "title"}, "case"),
        ({"case": "LOWER"}, "case"),
        ({"case": ""}, "case"),
    ],
)
def test_bad_cleaning_keys_are_rejected(cleaning, message):
    with pytest.raises(ConfigError, match=message):
        SilverConfig.from_dict(_api_column(**cleaning))


def test_null_if_and_map_are_read_on_both_kinds():
    cfg = SilverConfig.from_dict(_api_column(null_if=["", "N/A"], map={"Y": "true", "N": "false"}))
    assert (list(cfg.columns[0].null_if), cfg.columns[0].map) == (["", "N/A"], {"Y": "true", "N": "false"})
    assert (len(cfg.columns[1].null_if), cfg.columns[1].map) == (0, {})  # none by default
    db = BASE | {
        "kind": "db",
        "columns": [
            {"name": "id", "source": "Id", "null_if": ["-1"], "map": {"a": "b"}},
            {"name": "changed", "source": "Changed"},
        ],
    }
    assert SilverConfig.from_dict(db).columns[0].null_if == ["-1"]


@pytest.mark.parametrize(
    ("cleaning", "message"),
    [
        ({"null_if": "N/A"}, "null_if"),
        ({"null_if": [1]}, "null_if"),
        ({"null_if": [None]}, "null_if"),
        ({"null_if": ["a", "a"]}, "null_if"),
        ({"map": ["a"]}, "map"),
        ({"map": {"Y": True}}, "map"),
        ({"map": {"Y": 1}}, "map"),
        ({"map": {"Y": None}}, "map"),
    ],
)
def test_bad_null_if_and_map_are_rejected(cleaning, message):
    with pytest.raises(ConfigError, match=message):
        SilverConfig.from_dict(_api_column(**cleaning))


def test_column_expr_is_read_on_api_and_db_columns():
    cfg = SilverConfig.from_dict(_api_column(expr="upper(id)"))
    assert (cfg.columns[0].expr, cfg.columns[1].expr) == ("upper(id)", None)
    column = {"name": "a", "source": "A", "expr": "a"}
    db = {"source_id": "s", "table": "t", "kind": "db", "key": ["a"], "columns": [column]}
    assert SilverConfig.from_dict(db).columns[0].expr == "a"


@pytest.mark.parametrize("expr", ["", "  ", 5, True])
def test_a_bad_column_expr_is_rejected(expr):
    with pytest.raises(ConfigError, match="expr"):
        SilverConfig.from_dict(_api_column(expr=expr))


@pytest.mark.parametrize(
    "expr",
    ["id || changed", "concat(`changed`, id)", "coalesce(id, CHANGED)", "CASE WHEN changed = 'x' THEN id END"],
)
def test_a_column_expr_naming_another_column_is_rejected(expr):
    with pytest.raises(ConfigError, match=r"expr.*other column.*changed"):
        SilverConfig.from_dict(_api_column(expr=expr))


@pytest.mark.parametrize(
    "expr", ["upper(id)", "regexp_replace(id, 'changed', '')", "id || 'changed'", "length(id) > 3 AND id != \"x\""]
)
def test_a_column_expr_naming_only_itself_is_accepted(expr):
    SilverConfig.from_dict(_api_column(expr=expr))


def test_a_db_column_expr_may_not_name_another_columns_source():
    db = {
        "source_id": "s", "table": "t", "kind": "db", "key": ["a"],
        "columns": [{"name": "a", "source": "A", "expr": "a || `Branch Code`"}, {"name": "b", "source": "Branch Code"}],
    }  # fmt: skip
    with pytest.raises(ConfigError, match="Branch Code"):
        SilverConfig.from_dict(db)


def _column(kind: str, type_: str | None, **keys) -> dict:
    """A config whose first column is an api or db column of `type_` with the given cleaning keys."""
    if kind == "api":
        column = {"name": "at", "path": "$.at", "type": type_, **keys}
    else:
        column = {"name": "at", "source": "At", **({"type": type_} if type_ else {}), **keys}
    other = {"name": "id", "path": "$.id", "type": "string"} if kind == "api" else {"name": "id", "source": "Id"}
    return {"source_id": "vendor", "table": "orders", "kind": kind, "columns": [other, column], "key": ["id"]}


TIME_KEYS_VALID = [
    ("date", {"format": "dd/MM/yyyy"}),
    ("timestamp", {"format": "dd/MM/yyyy HH:mm"}),
    ("timestamp", {"format": "epoch_s"}),
    ("timestamp", {"format": "epoch_ms"}),
    ("date", {"format": "epoch_s"}),
    ("timestamp", {"source_timezone": "Africa/Johannesburg"}),
    ("timestamp", {"source_timezone": "Europe/London", "format": "dd/MM/yyyy HH:mm"}),
    ("timestamp", {"source_timezone": "Africa/Johannesburg", "ignore_stated_offset": True}),
    ("timestamp", {"source_timezone": "UTC", "ignore_stated_offset": False}),
    ("timestamp", {"ignore_stated_offset": False}),
    ("string", {"format": None, "source_timezone": None}),
]

TIME_KEYS_INVALID = [
    ("string", {"format": "dd/MM/yyyy"}, "format"),  # only on date and timestamp
    ("decimal(18,2)", {"format": "epoch_s"}, "format"),
    (None, {"format": "dd/MM/yyyy"}, "format"),  # db without type
    ("timestamp", {"format": ""}, "format"),
    ("timestamp", {"format": 5}, "format"),
    ("date", {"source_timezone": "Africa/Johannesburg"}, "source_timezone"),  # only on timestamp
    ("string", {"source_timezone": "Africa/Johannesburg"}, "source_timezone"),
    ("timestamp", {"source_timezone": "Mars/Olympus"}, "IANA"),
    ("timestamp", {"source_timezone": "+02:00"}, "IANA"),
    ("timestamp", {"source_timezone": ""}, "source_timezone"),
    ("timestamp", {"source_timezone": 2}, "source_timezone"),
    ("timestamp", {"ignore_stated_offset": True}, "ignore_stated_offset"),  # only with source_timezone
    ("timestamp", {"source_timezone": "UTC", "ignore_stated_offset": "yes"}, "ignore_stated_offset"),
    ("timestamp", {"format": "epoch_s", "source_timezone": "Africa/Johannesburg"}, "epoch"),  # epochs are UTC
    ("timestamp", {"format": "epoch_ms", "source_timezone": "UTC", "ignore_stated_offset": True}, "epoch"),
]


@pytest.mark.parametrize("kind", ["api", "db"])
@pytest.mark.parametrize(("type_", "keys"), TIME_KEYS_VALID, ids=lambda x: repr(x)[:40])
def test_format_and_source_timezone_are_accepted_on_both_kinds(kind, type_, keys):
    cfg = SilverConfig.from_dict(_column(kind, type_, **keys))
    at = cfg.columns[1]
    expected = (keys.get("format"), keys.get("source_timezone"), keys.get("ignore_stated_offset", False))
    assert (at.format, at.source_timezone, at.ignore_stated_offset) == expected


@pytest.mark.parametrize("kind", ["api", "db"])
@pytest.mark.parametrize(("type_", "keys", "message"), TIME_KEYS_INVALID, ids=lambda x: repr(x)[:40])
def test_format_and_source_timezone_pairings_are_enforced(kind, type_, keys, message):
    if kind == "api" and type_ is None:
        pytest.skip("an api column always has a type")
    with pytest.raises(ConfigError, match=message):
        SilverConfig.from_dict(_column(kind, type_, **keys))


def test_time_keys_default_to_off():
    at = SilverConfig.from_dict(_column("db", "timestamp")).columns[1]
    assert (at.format, at.source_timezone, at.ignore_stated_offset, at.cleans) == (None, None, False, False)


def test_string_cleaning_is_applied_to_string_columns_and_a_column_overrides_key_by_key():
    cols = [
        {"name": "id", "path": "$.id", "type": "string", "trim": False},
        {"name": "changed", "path": "$.changed", "type": "timestamp"},
        {"name": "note", "path": "$.note", "type": "string", "null_if": []},
        {"name": "code", "path": "$.code", "type": "string"},
    ]
    cfg = SilverConfig.from_dict(
        BASE | {"columns": cols, "string_cleaning": {"trim": True, "case": "upper", "null_if": ["N/A"]}}
    )
    id_, changed, note, code = cfg.columns
    assert (id_.trim, id_.case, id_.null_if) == (False, "upper", ["N/A"])  # its own trim wins
    assert (changed.trim, changed.case, changed.null_if) == (False, None, ())  # not a string: untouched
    assert (note.trim, note.null_if) == (True, [])  # its own empty null_if wins
    assert (code.trim, code.case, code.null_if) == (True, "upper", ["N/A"])


def test_string_cleaning_accepts_only_its_four_keys_and_validates_them():
    with pytest.raises(ConfigError, match=r"string_cleaning.*expr"):
        SilverConfig.from_dict(BASE | {"string_cleaning": {"expr": "upper(x)"}})
    with pytest.raises(ConfigError, match=r"string_cleaning\.case"):
        SilverConfig.from_dict(BASE | {"string_cleaning": {"case": "title"}})
    with pytest.raises(ConfigError, match="string_cleaning"):
        SilverConfig.from_dict(BASE | {"string_cleaning": ["trim"]})


@pytest.mark.parametrize("timeout_min", [1, 2880])
def test_glue_timeout_accepts_one_minute_to_48_hours(timeout_min):
    assert SilverConfig.from_dict(BASE | {"glue": {"timeout_min": timeout_min}}).glue.timeout_min == timeout_min


@pytest.mark.parametrize("timeout_min", [0, 2881])
def test_glue_timeout_beyond_one_minute_to_48_hours_is_rejected(timeout_min):
    """The silver task waits the run's whole timeout (docs/orchestration/design.md O17); Glue's maximum is 2880."""
    with pytest.raises(ConfigError, match=r"glue\.timeout_min.*2880"):
        SilverConfig.from_dict(BASE | {"glue": {"timeout_min": timeout_min}})


# The keys form (docs/silver/design.md S13): a keys pipeline's silver tombstones another table's missing keys
KEYS = {
    "source_id": "core_banking",
    "table": "accounts_keys",  # the keys pipeline's own bronze table
    "kind": "db",
    "deletes_of": "accounts",  # the target: silver.core_banking__accounts
    "columns": [{"name": "account_no", "source": "AccountNo", "trim": True, "case": "upper"}],
    "key": ["account_no"],
    "snapshot_guard": 0.8,
}


def test_the_keys_form_names_its_target_and_carries_only_its_key_columns():
    cfg = SilverConfig.from_dict(KEYS)
    assert (cfg.deletes_of, cfg.deletes_from, cfg.write_mode) == ("accounts", "keys", "scd2")
    assert cfg.silver_table == "core_banking__accounts"  # the target's table, not one of its own
    assert cfg.bronze_partition("s3://lake/bronze", "full", date(2026, 1, 5)) == (
        "s3://lake/bronze/core_banking/accounts_keys/year=2026/month=01/day=05/mode=full"
    )
    assert (cfg.columns[0].case, cfg.snapshot_guard) == ("upper", 0.8)


@pytest.mark.parametrize(
    ("override", "message"),
    [
        ({"columns": [*KEYS["columns"], {"name": "name", "source": "Name"}]}, r"only key columns.*\['name'\]"),
        ({"derived": [{"name": "upper_no", "expr": "upper(account_no)"}]}, r"deletes_of.*\['derived'\]"),
        ({"filter": "account_no <> 'X'"}, r"deletes_of.*\['filter'\]"),
        ({"soft_delete": "account_no = 'X'"}, r"deletes_of.*\['soft_delete'\]"),
        ({"partition_by": ["bucket(4, account_no)"]}, r"deletes_of.*\['partition_by'\]"),
        ({"cursor": "account_no"}, r"deletes_of.*\['cursor'\]"),
        ({"hash_exclude": ["account_no"]}, r"deletes_of.*\['hash_exclude'\]"),
        ({"history_partition": "months"}, r"deletes_of.*\['history_partition'\]"),
        ({"quarantine_retention_days": 7}, r"deletes_of.*\['quarantine_retention_days'\]"),
        ({"write_mode": "scd1"}, "write_mode scd2"),
        ({"kind": "api", "columns": [{"name": "account_no", "path": "$.no", "type": "string"}]}, "kind db"),
        ({"deletes_from": "feed"}, "deletes_from must be one of"),  # the deletes feed is a later variant
        ({"deletes_of": "accounts_keys"}, "its own table"),
        ({"deletes_of": "Accounts"}, "deletes_of must match"),
    ],
    ids=lambda v: next(iter(v)) if isinstance(v, dict) else "",
)
def test_the_keys_form_rejects_what_a_keys_snapshot_cannot_feed(override, message):
    with pytest.raises(ConfigError, match=message):
        SilverConfig.from_dict(KEYS | override)


def test_deletes_from_needs_deletes_of():
    with pytest.raises(ConfigError, match="deletes_of"):
        SilverConfig.from_dict(BASE | {"deletes_from": "keys"})
