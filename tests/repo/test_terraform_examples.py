"""terraform/: the state machine templates take only the two variables the bronze_db module passes, offline
(no terraform binary). tests/db/test_db_asl.py renders the same templates and runs them against the handler."""

from __future__ import annotations

from pathlib import Path

import pytest

TEMPLATES = Path(__file__).resolve().parents[2] / "terraform/modules/_internal/bronze_db/templates"


@pytest.mark.parametrize("template", ["db_snapshot.asl.json.tftpl", "db_backfill.asl.json.tftpl"])
def test_template_has_no_other_interpolations(template):
    text = (TEMPLATES / template).read_text()
    for var in ("${function_arn}", "${max_concurrency}"):
        text = text.replace(var, "")
    text = text.replace("%{ if forward_config }", "").replace("%{ endif }", "")  # the one directive
    assert "${" not in text and "%{" not in text
