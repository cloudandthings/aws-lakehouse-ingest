"""Doc index and Terraform references stay in line with the repo."""

from __future__ import annotations

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
DOCS = ROOT / "docs"
TF = ROOT / "terraform"


def test_docs_guide_lists_every_doc():
    guide = (DOCS / "README.md").read_text()
    missing = [
        str(p.relative_to(DOCS))
        for p in sorted(DOCS.rglob("*.md"))
        if p.name != "README.md" and f"]({p.relative_to(DOCS)})" not in guide
    ]
    assert not missing, f"not listed in docs/README.md: {missing}"


def _variables() -> set[str]:
    names = set()
    for f in (TF / "modules").rglob("variables.tf"):
        names |= set(re.findall(r'^variable\s+"(\w+)"', f.read_text(), re.M))
    return names


def test_terraform_variables_named_in_docs_exist():
    declared = _variables()
    texts = [(TF / "README.md").read_text(), (DOCS / "deployment.md").read_text()]
    mentioned = set()
    for text in texts:
        mentioned |= set(re.findall(r"`((?:create|existing)_\w+)`", text))
        mentioned |= set(re.findall(r"`(\w+_\w+) = (?:true|false)`", text))
    section = (TF / "README.md").read_text().split("## Pipelines:")[1].split("###")[0]
    for line in section.splitlines():
        m = re.match(r"\| ((?:`\w+`(?:, )?)+) \|", line)
        if m:
            mentioned |= set(re.findall(r"`(\w+)`", m.group(1)))
    mentioned -= {"Input"}
    assert mentioned, "found no variables to check"
    missing = sorted(mentioned - declared)
    assert not missing, f"documented but not declared in any module: {missing}"


def test_iam_roles_are_gated_by_a_create_input():
    for f in (TF / "modules").rglob("*.tf"):
        for m in re.finditer(r'resource "aws_iam_role" "\w+" \{\s*(count|for_each)\s*=\s*([^\n]+)', f.read_text()):
            assert "create" in m.group(2) or "glue_roles" in m.group(2), f"{f}: ungated IAM role"
