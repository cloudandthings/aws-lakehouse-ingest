"""The silver operator docs (`docs/silver/`) document every key silver_glue's config accepts.

A key added to `src/silver/config.py` without an entry in `docs/silver/configuration.md` fails here.
"""

from __future__ import annotations

from dataclasses import fields
from pathlib import Path

import pytest

from silver import config

DOC = (Path(__file__).resolve().parents[2] / "docs" / "silver" / "configuration.md").read_text()

CONFIG_CLASSES = (config.SilverConfig, config.ApiColumn, config.DbColumn, config.Derived, config.GlueSizing)


@pytest.mark.parametrize("cls", CONFIG_CLASSES, ids=lambda c: c.__name__)
def test_every_config_key_is_documented(cls):
    missing = [f.name for f in fields(cls) if f.init and f"`{f.name}`" not in DOC]
    assert not missing, f"{cls.__name__} keys missing from docs/silver/configuration.md: {missing}"


def test_every_enum_value_is_documented():
    values = (
        *config.KINDS, *config.WRITE_MODES, *config.CASES, *config.EPOCHS, *config.STRING_CLEANING_KEYS,
        *config.HISTORY_PARTITIONS, *config.MODES, *config.DELETES_FROM,
    )  # fmt: skip
    assert not [v for v in values if f"`{v}`" not in DOC]


def test_every_maintenance_argument_and_property_is_documented():
    pytest.importorskip("pyspark")  # maintenance imports Spark
    from silver import maintenance, quarantine

    doc = (Path(__file__).resolve().parents[2] / "docs" / "silver" / "maintenance.md").read_text()
    args = maintenance.parse_args(["--database", "d", "--warehouse", "w"])
    missing = [f"--{k}" for k in vars(args) if f"`--{k}`" not in doc]
    m = maintenance
    props = (m.MAX_AGE_PROPERTY, m.MIN_SNAPSHOTS_PROPERTY, quarantine.RETENTION_PROPERTY)
    missing += [p for p in props if f"`{p}`" not in doc]
    assert not missing, f"missing from docs/silver/maintenance.md: {missing}"
