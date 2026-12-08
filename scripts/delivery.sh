# Sourced by the release:* and deploy:* mise tasks (docs/orchestration/design.md O20).
# Needs MISE_PROJECT_ROOT, and usage_env / usage_tag / usage_dry_run as the tasks declare them.

TF=(terraform -chdir=terraform)
MISE_TASK_NAME="${MISE_TASK_NAME:-delivery}"

# run: print the command; execute it unless --dry-run.
run() {
  echo "+ $*"
  if [[ "${usage_dry_run:-false}" != "true" ]]; then "$@"; fi
}

# check_env: the environment must have both its var file and its backend file.
check_env() {
  local env="${usage_env:-}"
  if [[ -z "$env" ]]; then
    echo "$MISE_TASK_NAME: --env is required" >&2
    exit 2
  fi
  if [[ ! "$env" =~ ^[a-z0-9][a-z0-9-]*$ || ! -f "$MISE_PROJECT_ROOT/terraform/env/$env.tfvars" \
    || ! -f "$MISE_PROJECT_ROOT/terraform/env/$env.s3.tfbackend" ]]; then
    echo "$MISE_TASK_NAME: unknown environment '$env': terraform/env/$env.tfvars and terraform/env/$env.s3.tfbackend must exist" >&2
    exit 2
  fi
}

# image_tag: --tag, else <commit date>-<short sha> (the same rule as docker:push); a tag names a
# commit, so uncommitted changes need an explicit --tag.
image_tag() {
  if [[ -n "${usage_tag:-}" ]]; then
    echo "$usage_tag"
  elif [[ -n "$(git status --porcelain)" ]]; then
    echo "$MISE_TASK_NAME: the work tree has uncommitted changes; commit them, or pass --tag" >&2
    exit 2
  else
    echo "$(TZ=UTC0 git log -1 --format=%cd --date=format-local:%Y-%m-%d)-$(git rev-parse --short HEAD)"
  fi
}

# tf_init: the environment's own state, from its backend file.
tf_init() {
  run "${TF[@]}" init -input=false -reconfigure "-backend-config=env/$usage_env.s3.tfbackend"
}
