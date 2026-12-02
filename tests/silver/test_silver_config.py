"""silver_glue config rules that need no Spark."""

from __future__ import annotations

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
