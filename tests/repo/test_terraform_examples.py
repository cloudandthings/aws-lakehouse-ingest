"""terraform/, offline (no terraform binary): the state machine templates take only the two variables the
bronze_db module passes (tests/db/test_db_asl.py renders the same templates and runs them against the
handler), and every example forces a region and a remote backend on whoever copies it."""

from __future__ import annotations

import re
from pathlib import Path

import pytest

TERRAFORM = Path(__file__).resolve().parents[2] / "terraform"
TEMPLATES = TERRAFORM / "modules/_internal/bronze_db/templates"
EXAMPLES = sorted(d for d in (TERRAFORM / "examples").iterdir() if any(d.glob("*.tf")))


def _hcl(path: Path) -> str:
    """The file without its comment lines (enough for these files: no block comments)."""
    return "\n".join(line for line in path.read_text().splitlines() if not line.lstrip().startswith(("#", "//")))


def _block(text: str, header: str) -> str:
    """The body of the first top-level-style block whose header matches, up to its closing brace."""
    match = re.search(header + r"\s*\{", text)
    assert match, f"no block {header!r}"
    depth, start = 1, match.end()
    for i in range(start, len(text)):
        depth += {"{": 1, "}": -1}.get(text[i], 0)
        if depth == 0:
            return text[start:i]
    raise AssertionError(f"unclosed block {header!r}")


@pytest.mark.parametrize("template", ["db_snapshot.asl.json.tftpl", "db_backfill.asl.json.tftpl"])
def test_template_has_no_other_interpolations(template):
    text = (TEMPLATES / template).read_text()
    for var in ("${function_arn}", "${max_concurrency}"):
        text = text.replace(var, "")
    assert "${" not in text and "%{" not in text


def test_examples_found():
    assert {d.name for d in EXAMPLES} >= {"api", "db"}


@pytest.mark.parametrize("example", EXAMPLES, ids=lambda d: d.name)
def test_example_region_has_no_default(example):
    """A copied example must not silently deploy to a default region (data residency, e.g. POPIA)."""
    body = _block(_hcl(example / "variables.tf"), r'variable\s+"region"')
    assert not re.search(r"^\s*default\s*=", body, re.MULTILINE)


@pytest.mark.parametrize("example", EXAMPLES, ids=lambda d: d.name)
def test_example_has_s3_backend(example):
    """State is remote and locked: an uncommented S3 backend, so init fails until it is filled in."""
    backend = _block(_block(_hcl(example / "versions.tf"), r"terraform"), r'backend\s+"s3"')
    assert re.search(r"^\s*use_lockfile\s*=\s*true", backend, re.MULTILINE)
