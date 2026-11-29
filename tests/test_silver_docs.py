"""The silver operator docs (`docs/silver/`) document every key silver_glue's config accepts.

A key added to `silver_glue/config.py` without an entry in `docs/silver/configuration.md` fails here.
"""

from __future__ import annotations

from dataclasses import fields
from pathlib import Path

import pytest

from silver_glue import config

DOC = (Path(__file__).resolve().parent.parent / "docs" / "silver" / "configuration.md").read_text()

CONFIG_CLASSES = (config.SilverConfig, config.ApiColumn, config.DbColumn, config.Derived, config.GlueSizing)


@pytest.mark.parametrize("cls", CONFIG_CLASSES, ids=lambda c: c.__name__)
def test_every_config_key_is_documented(cls):
    missing = [f.name for f in fields(cls) if f"`{f.name}`" not in DOC]
    assert not missing, f"{cls.__name__} keys missing from docs/silver/configuration.md: {missing}"


def test_every_write_mode_and_kind_is_documented():
    values = (*config.KINDS, *config.WRITE_MODES, *config.HISTORY_PARTITIONS, *config.MODES)
    assert not [v for v in values if f"`{v}`" not in DOC]
