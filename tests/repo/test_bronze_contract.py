"""docs/bronze-contract.md "Custom ingestion" states every rule a custom function must follow.

A custom function is the operator's own code: the documented contract, the landing writer and `bronze:check`
are all it has, so a rule missing from the section is a rule nobody follows.
"""

from __future__ import annotations

import os
import re
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]


def custom_ingestion_section() -> str:
    text = (ROOT / "docs" / "bronze-contract.md").read_text()
    match = re.search(r"^## Custom ingestion\n(.*?)(?=^## |\Z)", text, re.M | re.S)
    assert match, 'docs/bronze-contract.md has no "## Custom ingestion" section'
    return match.group(1)


def test_the_section_opens_with_the_boundary():
    """Custom code is for authentication or pagination only, and lands what the standard function would."""
    first_paragraph = flat(custom_ingestion_section().strip().split("\n\n")[0])
    assert "authentication" in first_paragraph and "pagination" in first_paragraph
    assert "exactly what the standard function" in first_paragraph


def flat(text: str) -> str:
    """Prose as one line, lower case, bold markers dropped: the docs wrap lines anywhere."""
    return " ".join(text.replace("**", "").split()).lower()


@pytest.mark.parametrize(
    "term",
    [
        # paths and file names
        "<bronze_root>/<source_id>/<name>/year=YYYY/month=MM/day=DD/mode=<mode>/<load_id>.<file_id>.parquet",
        "partition_date",
        # load_id format
        "load_id",
        # completeness
        "_dlt_loads",
        "status",
        # row schema per kind
        "payload",
        "_extracted_at",
        "naive",
        # db full manifests
        "_manifests/<name>/",
        # append-only, at-least-once
        "append-only",
        "at-least-once",
        # event in, response out
        "bronze_root",
        "window_start",
        "cut_short",
        "time_limited",
        "load_ids",
        # state ownership
        "state",
        # the boundary again where the rules end
        "secret references",
        # the tooling that follows the rules
        "bronze.common.landing",
        "mise run bronze:check",
    ],
)
def test_the_section_states_the_rule(term):
    assert term.lower() in flat(custom_ingestion_section())


def test_bronze_common_never_imports_dlt():
    """docs/db/design.md D1: bronze.common (the landing writer included) runs without dlt, in custom zips and Glue."""
    code = (
        "import pkgutil, importlib, sys, bronze.common as c\n"
        "for m in pkgutil.iter_modules(c.__path__): importlib.import_module(f'bronze.common.{m.name}')\n"
        "print(sorted(n for n in sys.modules if n == 'dlt' or n.startswith('dlt.')))"
    )
    env = {**os.environ, "PYTHONPATH": str(ROOT / "src")}
    r = subprocess.run([sys.executable, "-c", code], env=env, capture_output=True, text=True, cwd=ROOT)
    assert r.returncode == 0, r.stderr
    assert r.stdout.strip() == "[]"
