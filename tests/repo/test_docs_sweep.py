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


def _slug(heading: str) -> str:
    """GitHub's anchor for a Markdown heading."""
    return re.sub(r"[^\w\- ]", "", heading.strip().lower()).replace(" ", "-")


def test_superseded_decisions_point_to_the_decision_that_replaces_them():
    """A design doc marks a decision it replaces with `Superseded by [O16](#o16-...)` (or
    `Superseded in part by`). The link must resolve to a decision heading in the same file whose
    number is the one the link names, so a reader of the old decision always reaches the new one."""
    links = 0
    for f in sorted(DOCS.rglob("design.md")):
        text = f.read_text()
        headings = {_slug(h): h for h in re.findall(r"^#+ (.+)$", text, re.M)}
        for m in re.finditer(r"Superseded (?:in part )?by \[(\w+)\]\(#([\w-]+)\)", text):
            links += 1
            number, anchor = m.groups()
            where = f"{f.relative_to(ROOT)}: superseded by {number}"
            assert anchor in headings, f"{where}: no heading for #{anchor}"
            assert headings[anchor].startswith(f"{number}. "), f"{where}: #{anchor} is {headings[anchor]!r}"
    assert links, "found no superseded decision: the pattern no longer matches"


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
    readme = (TF / "README.md").read_text()
    for heading in ("### `data_source`", "### `pipeline`"):
        section = readme.split(heading)[1].split("###")[0]
        for line in section.splitlines():
            m = re.match(r"\| ((?:`\w+`(?:, )?)+) \|", line)
            if m:
                mentioned |= set(re.findall(r"`(\w+)`", m.group(1)))
    mentioned -= {"Input"}
    assert mentioned, "found no variables to check"
    missing = sorted(mentioned - declared)
    assert not missing, f"documented but not declared in any module: {missing}"


def test_airflow_policy_outputs_named_in_docs_exist():
    """A renamed policy output (`maintenance_airflow_policy_json` became
    `platform_airflow_policy_json`) must not live on in the docs: the IAM repo attaches what they
    name."""
    declared = set()
    for f in (TF / "modules").rglob("outputs.tf"):
        declared |= set(re.findall(r'^output\s+"(\w+)"', f.read_text(), re.M))
    texts = [ROOT / "README.md", TF / "README.md", *DOCS.rglob("*.md")]
    mentioned = {
        (name, str(p.relative_to(ROOT)))
        for p in texts
        if "background" not in p.parts
        for name in re.findall(r"`(\w+_policy_json)`", p.read_text())
    }
    assert mentioned, "found no policy outputs in the docs: the pattern no longer matches"
    missing = sorted((n, f) for n, f in mentioned if n not in declared)
    assert not missing, f"documented but not output by any module: {missing}"


def _local_definition(module_text: str, name: str) -> str:
    """The text of `name = ...` in a locals block: its first line and every line up to the next
    attribute at the same indent (or the block's end)."""
    m = re.search(rf"^([ \t]*){name}\s*=.*$", module_text, re.M)
    if not m:
        return ""
    indent = m.group(1)
    lines = [m.group(0)]
    for line in module_text[m.end() + 1 :].splitlines():
        if re.match(rf"{indent}(\w+\s*=|\}})", line) or not line.startswith(indent):
            break
        lines.append(line)
    return "\n".join(lines)


def test_iam_roles_are_gated_by_a_create_input():
    """IAM roles are off by default (the IAM repo owns them): every aws_iam_role a module declares
    is created only through a create input. Its count or for_each must read a `var.create*`
    input, directly (lambda_function's create_function_role, states_role's create) or through a
    local built from them (lakehouse_platform's glue_roles, from create_glue_role and
    create_maintenance_role)."""
    roles = 0
    for f in (TF / "modules").rglob("*.tf"):
        if ".terraform" in f.parts:
            continue
        module_text = "\n".join(p.read_text() for p in f.parent.glob("*.tf"))
        for m in re.finditer(r'resource "aws_iam_role" "(\w+)" \{\n(.*?)^\}', f.read_text(), re.M | re.S):
            roles += 1
            where = f"{f.relative_to(ROOT)}: aws_iam_role.{m.group(1)}"
            gate = re.search(r"^\s*(?:count|for_each)\s*=\s*(.+)$", m.group(2), re.M)
            assert gate, f"{where} has no count or for_each: it is always created"
            expr = gate.group(1)
            sources = [expr] + [_local_definition(module_text, n) for n in re.findall(r"\blocal\.(\w+)", expr)]
            gated = any(re.search(r"\bvar\.create\w*", s) for s in sources)
            assert gated, f"{where} is not gated by a create input: {expr}"
    assert roles >= 3, "found too few IAM roles: the pattern no longer matches"
