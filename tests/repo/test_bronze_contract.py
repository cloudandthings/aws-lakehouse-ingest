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


def test_the_section_has_no_authentication_or_pagination_boundary():
    """Custom ingestion is for anything the standard function cannot do, migrated code included."""
    text = flat(custom_ingestion_section())
    assert "only for authentication or pagination" not in text
    assert "exactly what the standard function" not in text


def test_the_section_splits_must_from_should():
    text = custom_ingestion_section()
    must = re.search(r"^### Must\n(.*?)(?=^### |\Z)", text, re.M | re.S)
    should = re.search(r"^### Should\n(.*?)(?=^### |\Z)", text, re.M | re.S)
    assert must and should, "Custom ingestion needs '### Must' and '### Should' subsections"
    for term in ("path", "load_id", "file name", "_dlt_loads", "append-only", "manifest", "column"):
        assert term in flat(must.group(1)), term
    for term in ("provenance", "verbatim"):
        assert term in flat(should.group(1)), term


def test_the_section_lists_the_three_runtimes():
    text = flat(custom_ingestion_section())
    for term in ("function_arn", "state_machine_arn", "package"):
        assert term in text


def test_the_guide_is_linked_and_names_the_escape_hatches():
    guide = (ROOT / "docs" / "custom.md").read_text()
    assert "](custom.md)" in (ROOT / "docs" / "README.md").read_text()
    for term in ("custom ingestion", "custom silver", "custom dag", "bronze:check", "kind", "templates/custom"):
        assert term in flat(guide), term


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
