"""The delivery mise tasks (release:build, deploy:plan, deploy:apply, deploy:bootstrap) through their
--dry-run output: which var and backend files, in which order, against which environment's registry.
Nothing here touches AWS, Terraform or Docker."""

from __future__ import annotations

import re
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
TASKS = ROOT / ".mise/tasks"
TAG = "2026-12-08-abc1234"


def dry_run(task: str, *args: str, check: bool = True) -> subprocess.CompletedProcess:
    script = TASKS / task
    return subprocess.run(
        [str(script), "--dry-run", *args],
        cwd=ROOT,
        env={"PATH": "/usr/bin:/bin", "MISE_PROJECT_ROOT": str(ROOT), "usage_dry_run": "true", **_usage(args)},
        capture_output=True,
        text=True,
        check=check,
    )


def _usage(args: tuple[str, ...]) -> dict[str, str]:
    """mise passes flags to a file task as usage_* variables; reproduce that for a direct call."""
    out = {}
    it = iter(args)
    for a in it:
        if a.startswith("--") and a != "--dry-run":
            name = a[2:].replace("-", "_")
            out[f"usage_{name}"] = "true" if a in ("--auto-approve",) else next(it)
    return out


def lines(result) -> list[str]:
    return [line for line in result.stdout.splitlines() if line.startswith("+ ")]


def index(cmds: list[str], needle: str) -> int:
    hits = [i for i, c in enumerate(cmds) if needle in c]
    assert hits, f"{needle!r} not in {cmds}"
    return hits[0]


@pytest.mark.parametrize("env", ["dev", "prod"])
def test_plan_inits_with_the_backend_then_plans_with_the_var_file(env):
    cmds = lines(dry_run("deploy/plan", "--env", env, "--tag", TAG))
    init = index(cmds, "terraform -chdir=terraform init")
    plan = index(cmds, "terraform -chdir=terraform plan")
    assert init < plan
    assert f"-backend-config=env/{env}.s3.tfbackend" in cmds[init]
    assert f"-var-file=env/{env}.tfvars" in cmds[plan]
    assert f"-var=image_tag={TAG}" in cmds[plan]
    assert index(cmds, "silver:package") < init
    other = "prod" if env == "dev" else "dev"
    assert not any(f"env/{other}." in c for c in cmds)


def test_apply_applies_with_the_var_file_and_asks_unless_auto_approved():
    cmds = lines(dry_run("deploy/apply", "--env", "prod", "--tag", TAG))
    apply = cmds[index(cmds, "terraform -chdir=terraform apply")]
    assert "-var-file=env/prod.tfvars" in apply and f"-var=image_tag={TAG}" in apply
    assert "-auto-approve" not in apply
    assert "-backend-config=env/prod.s3.tfbackend" in cmds[index(cmds, " init ")]
    auto = lines(dry_run("deploy/apply", "--env", "prod", "--tag", TAG, "--auto-approve"))
    assert "-auto-approve" in auto[index(auto, "terraform -chdir=terraform apply")]


def test_release_build_checks_locks_packages_then_pushes_to_the_environments_registry():
    cmds = lines(dry_run("release/build", "--env", "dev", "--tag", TAG))
    lock, package, init, push = (
        index(cmds, "lock:check"),
        index(cmds, "silver:package"),
        index(cmds, " init "),
        index(cmds, "docker:push"),
    )
    assert lock < package < push and init < push
    assert "-backend-config=env/dev.s3.tfbackend" in cmds[init]
    # the registry comes from that environment's own state, never from a flag or another account
    assert "terraform -chdir=terraform output -raw api_repository_url" in cmds[push]
    assert "terraform -chdir=terraform output -raw db_repository_url" in cmds[push]
    assert re.search(rf"--tag {TAG}\b", cmds[push])


def test_bootstrap_applies_the_platform_alone_then_builds_then_applies_everything():
    cmds = lines(dry_run("deploy/bootstrap", "--env", "dev", "--tag", TAG))
    platform = index(cmds, "-target=module.platform")
    build = index(cmds, "release:build")
    full = index(cmds, "deploy:apply")
    assert index(cmds, "silver:package") < platform < build < full
    assert "-var-file=env/dev.tfvars" in cmds[platform]
    assert "--env dev" in cmds[build] and f"--tag {TAG}" in cmds[build]
    assert "--env dev" in cmds[full] and f"--tag {TAG}" in cmds[full] and "-target" not in cmds[full]


@pytest.mark.parametrize("task", ["deploy/plan", "deploy/apply", "deploy/bootstrap", "release/build"])
def test_an_unknown_environment_is_refused(task):
    result = dry_run(task, "--env", "nowhere", "--tag", TAG, check=False)
    assert result.returncode != 0 and "nowhere" in result.stderr


def test_base_images_are_pinned_by_digest_and_installs_require_hashes():
    for name in ("api", "db"):
        text = (ROOT / f"src/images/bronze-{name}/Dockerfile").read_text()
        froms = [line for line in text.splitlines() if line.startswith("FROM ")]
        assert froms and all(re.search(r"@sha256:[0-9a-f]{64}$", f) for f in froms)
        assert "--require-hashes" in text
