"""The silver mise tasks: `silver:package` (Glue zip) and `silver:args` (Glue arguments)."""

from __future__ import annotations

import base64
import json
import os
import subprocess
import sys
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
TASKS = ROOT / ".mise" / "tasks" / "silver"


def run(task: str, *args: str, **env: str):
    e = {**os.environ, "MISE_PROJECT_ROOT": str(ROOT), **env}
    # mise injects usage_* variables; the tasks are run through `mise run` in real use
    return subprocess.run(["mise", "run", f"silver:{task}", *args], cwd=ROOT, env=e, capture_output=True, text=True)


def test_args_prints_glue_arguments(tmp_path):
    cfg = {"source_id": "v", "table": "t", "kind": "db", "columns": [{"name": "a", "source": "a"}], "key": ["a"]}
    p = tmp_path / "c.json"
    p.write_text(json.dumps(cfg))
    r = run("args", str(p), "--mode", "full", "--partition-date", "2026-01-02")
    assert r.returncode == 0, r.stderr
    toks = r.stdout.split()
    assert toks[toks.index("--mode") + 1] == "full"
    assert toks[toks.index("--partition_date") + 1] == "2026-01-02"
    assert json.loads(base64.b64decode(toks[toks.index("--pipeline_config") + 1])) == cfg


def test_package_zip_is_importable(tmp_path):
    out = tmp_path / "build"
    r = run("package", "--out", str(out))
    assert r.returncode == 0, r.stderr
    z = out / "silver_glue.zip"
    names = zipfile.ZipFile(z).namelist()
    assert "silver_glue/job.py" in names and "bronze_common/__init__.py" in names
    assert not any("__pycache__" in n for n in names)
    assert (out / "silver_job.py").exists()
    maint = (out / "maintenance_job.py").read_text()
    assert "from silver_glue.maintenance import main" in maint
    assert "silver_glue/maintenance.py" in names
    cmd = [sys.executable, "-I", "-c", "import silver_glue"]
    ok = subprocess.run(cmd, env={"PYTHONPATH": str(z)}, capture_output=True, text=True)
    assert ok.returncode == 0, ok.stderr
