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
