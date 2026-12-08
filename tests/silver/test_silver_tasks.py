"""The silver mise tasks: `silver:package` (Glue zip) and `silver:args` (Glue arguments)."""

from __future__ import annotations

import base64
import json
import os
import subprocess
import sys
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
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
    assert {"silver/job.py", "bronze/__init__.py", "bronze/common/__init__.py"} <= set(names)
    assert not any(n.startswith(("bronze/api/", "bronze/db/")) for n in names)
    assert not any("__pycache__" in n for n in names)
    assert (out / "silver_job.py").exists()
    maint = (out / "maintenance_job.py").read_text()
    assert "from silver.maintenance import main" in maint
    assert "silver/maintenance.py" in names
    cmd = [sys.executable, "-I", "-c", "import silver, bronze.common.config"]
    ok = subprocess.run(cmd, env={"PYTHONPATH": str(z)}, capture_output=True, text=True)
    assert ok.returncode == 0, ok.stderr


def test_package_zip_is_deterministic(tmp_path):
    import hashlib
    import time

    def build(name):
        out = tmp_path / name
        r = run("package", "--out", str(out))
        assert r.returncode == 0, r.stderr
        return hashlib.sha256((out / "silver_glue.zip").read_bytes()).hexdigest()

    first = build("a")
    time.sleep(2)
    (ROOT / "src" / "silver" / "job.py").touch()
    assert build("b") == first
