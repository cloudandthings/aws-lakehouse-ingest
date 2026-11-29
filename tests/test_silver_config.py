"""silver_glue config rules that need no Spark."""

from __future__ import annotations

import pytest

from silver_glue.config import ConfigError, SilverConfig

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
