"""terraform/: the files the Terraform reads stay in step with the code, offline (no terraform binary)."""

from __future__ import annotations

import json
from pathlib import Path

from bronze.db.config import SourceConfig as DbSourceConfig

ROOT = Path(__file__).resolve().parents[2]
TEMPLATE = ROOT / "terraform/modules/_internal/bronze_db/templates/db_snapshot.asl.json.tftpl"
EXAMPLE_ASL = ROOT / "config/examples/stepfunctions/db_snapshot.asl.json"
EXAMPLE_ARN = "arn:aws:lambda:eu-west-1:123456789012:function:bronze-db-core-banking-snapshot"


def test_snapshot_template_matches_example_asl():
    """The module's state machine is config/examples/stepfunctions/db_snapshot.asl.json with two variables.

    tests/db/test_db_asl.py drives the example against the real handler, so keeping the
    template identical keeps the deployed state machine covered by that test.
    """
    rendered = TEMPLATE.read_text().replace("${function_arn}", EXAMPLE_ARN).replace("${max_concurrency}", "4")
    assert json.loads(rendered) == json.loads(EXAMPLE_ASL.read_text())


BACKFILL_TEMPLATE = ROOT / "terraform/modules/_internal/bronze_db/templates/db_backfill.asl.json.tftpl"
BACKFILL_EXAMPLE = ROOT / "config/examples/stepfunctions/db_backfill.asl.json"


def test_backfill_template_matches_example_asl():
    """The module's windowed backfill state machine is config/examples/stepfunctions/db_backfill.asl.json
    with two variables."""
    rendered = BACKFILL_TEMPLATE.read_text().replace("${function_arn}", EXAMPLE_ARN).replace("${max_concurrency}", "4")
    assert json.loads(rendered) == json.loads(BACKFILL_EXAMPLE.read_text())


def test_backfill_template_has_no_other_interpolations():
    text = BACKFILL_TEMPLATE.read_text()
    for var in ("${function_arn}", "${max_concurrency}"):
        text = text.replace(var, "")
    assert "${" not in text and "%{" not in text


def test_template_has_no_other_interpolations():
    text = TEMPLATE.read_text()
    for var in ("${function_arn}", "${max_concurrency}"):
        text = text.replace(var, "")
    assert "${" not in text and "%{" not in text


def test_db_example_config_is_valid():
    """The Terraform db example uploads this config; it must pass bronze_db's strict validation."""
    data = json.loads((ROOT / "config/examples/db/core_banking.json").read_text())
    config = DbSourceConfig.from_dict(data)
    assert config.pipeline_name == "core_banking"
