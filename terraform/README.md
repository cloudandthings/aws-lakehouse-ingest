# Terraform

Reusable modules and runnable examples that deploy api_bronze and db_bronze as the
operator docs describe them ([docs/deployment.md](../docs/deployment.md)). They have
been planned against a mocked AWS provider only; like the rest of the project, they have
**not been applied to a real account yet** ([docs/open-items.md](../docs/open-items.md) item 1).

```
modules/
  lake_platform/       once per environment: lake bucket (bronze/, silver/, artifacts/), ECR repositories,
                       Glue database silver, Glue role(s), shared silver and iceberg_maintenance jobs
  api_bronze_source/   one API source: function (config in CONFIG_JSON) + schedules + alarms
  db_bronze_source/    one database source: same, in a VPC, + optional paged-snapshot state machine
  bronze_function/     internal: what the two source modules share
examples/
  api_bronze/          vendor_orders (split-loading loop), vendor_countries (daily full), vendor_orders_backfill
  db_bronze/           core_banking (incremental loop + daily full of the snapshot table), core_banking_snapshot
```

## The lake platform

`lake_platform` is instantiated once per environment and its outputs feed the sources
(`bronze_root` is every source's `bucket_url`; `warehouse`, `database_name`, the job names
and role ARNs are for silver). Each component is **created or brought in**: a
`create_<x>` flag or an `existing_<x>_name`/`_arn`, exactly one of the two (both or neither
fails `plan`), with the same outputs either way:

| Component | Create | Bring |
|---|---|---|
| Lake bucket | `create_bucket` | `existing_bucket_name` |
| ECR repositories | `create_api_repository`, `create_db_repository` | `existing_api_repository_name`, `existing_db_repository_name` |
| Glue database `silver` | `create_database` | `existing_database_name` (must be `silver`) |
| Glue role | `create_glue_role` | `existing_glue_role_arn` |
| Maintenance role (default: the Glue role) | `create_maintenance_role` | `existing_maintenance_role_arn` |

Created resources are named from `name_prefix` (the database is always `silver`). The
silver and maintenance Glue jobs are create only (`create_silver_job`,
`create_maintenance_job`); while either is on, set `glue_artifacts_dir` to the
`mise run silver:package` output, which is uploaded to `artifacts/glue/`. Prefixes are
variables (`bronze_prefix`, `silver_prefix`, `artifacts_prefix`); `kms_key_arn` is optional.

Lifecycle, versioning and encryption are set **only on a bucket the module creates**: an
existing bucket's lifecycle configuration would be replaced whole. The rules are in
[docs/deployment.md](../docs/deployment.md#lake-bucket-lifecycle) and in the output
`lifecycle_rules`, to merge where that bucket is managed. A role the module did not create
gets nothing attached; what it must allow is in
[docs/deployment.md](../docs/deployment.md#permissions-an-existing-role-must-have).

The examples use the platform for bronze only (jobs off).

## What a source module encodes

A source is a config document plus a function. Pass the config as decoded JSON; the
module passes it to the function in the `CONFIG_JSON` environment variable (output
`config_json`, to validate before apply) and derives from it:

| From the config | Becomes |
|---|---|
| `bucket_url` + `dataset_name` | S3 list/read/write/delete on `<bucket_url>/<dataset_name>/` (data, `_dlt_loads`, `_dlt_pipeline_state`, db `_manifests`) |
| `quarantine_url` (default `bucket_url`) + `pipeline_name` | api: the same on `<quarantine_url>/_quarantine/<pipeline_name>/` |
| `{"secret_id": ...}` under `client.auth`/`client.headers` (api) or `connection` (db) | `secretsmanager:GetSecretValue` on those secrets; add nested ones with `extra_secret_ids` |
| `resources[*].incremental.sorted_ascending` (api) | `loop = true` is rejected unless every resource the event runs (its `tables`, else all) is sorted |
| `tables[*].name` (db) | one alarm per table for each EMF metric (`PreflightFailed`, `ConnectorXFailed`, `BackendChanged`) |
| `connection.port` (db) | the security group's egress to the database |

The module output `grants` shows what was derived. The S3 action set is a first guess:
confirm it on the first real-S3 run.

Lambda allows 4 KB of environment variables in total, so a precondition fails `plan` when
the config does not fit beside `SAFETY_MARGIN_S` and `LOG_LEVEL` (measured conservatively:
the whole variable map as JSON, in UTF-8 bytes). Shorten the config: drop defaults, keep
long values in secrets.

**Roles** are created or brought in, like the platform's components: `create_function_role`
or `existing_function_role_arn`, and `create_state_machine_role` or
`existing_state_machine_role_arn` (one role for all the source's state machines), exactly
one of each pair. A role the module did not create gets nothing attached: `grants` is then
what it must allow ([docs/deployment.md](../docs/deployment.md#permissions-an-existing-role-must-have)).
The outputs `role_name`, `role_arn` and `state_machine_role_arn` are the same either way.

Defaults (module variables): `orchestrator = "aws"`, 900 s timeout (`timeout_s`), `SAFETY_MARGIN_S` 120
(`safety_margin_s`), reserved concurrency 1 (override with `null` only for a function
whose config has its own `pipeline_name`). Fixed by the modules: container image,
Lambda's own async retries off (a failed run lands nothing and holds the
cursor; the next scheduled run retries), `Errors` alarm, a failure alarm on every state
machine, and on api sources a `BrokenPageError` log-metric alarm. db functions are x86_64 in a VPC; their subnets need a
path to S3 and Secrets Manager (VPC endpoints or NAT).

**Schedules** (`schedules = { name = { expression, event, loop } }`) use EventBridge
Scheduler. `event` defaults to `{"source_id": ...}`. `loop = true` runs the event through
a state machine that re-invokes while `is_empty` is false, capped by
`max_loop_iterations` (reaching it fails the execution, which alarms). Only incremental
events may loop: a full or backfill run returns `is_empty: false` whenever it lands rows.
The loop fixes `partition_date` once (the event's own, else the UTC date the execution
started) and passes it to every invocation. Start it with `{"event": <Lambda event>}`.

**`orchestrator`**: `"aws"` creates the schedules; `"airflow"` creates none (and no
scheduler role), so two orchestrators never both run a source. A looping schedule still
creates the drain-loop state machine, for Airflow to start. Output `schedule_arns` lists
what was created.

**Paged snapshots** (db, `snapshot_state_machine = true`): the state machine is
`examples/db_snapshot.asl.json` rendered with the function ARN; `tests/test_terraform_examples.py`
keeps the two identical. Start an execution with
`{"source_id": "...", "table": "...", "page_size": N}` and optionally `"partition_date"`;
every page lands under the plan's date.

**Windowed backfills** (db, `backfill_state_machine = true`): `examples/db_backfill.asl.json`
rendered with the function ARN (same identity test). Start an execution with
`{"source_id": "...", "table": "...", "windows": N}` and optionally `"partition_date"`;
every window lands under that one date. Same rules as snapshots: a function with its own
`pipeline_name` and `reserved_concurrency = null`; `backfill_max_concurrency` bounds the load.

## Deploying an example

A function cannot be created before its image exists in ECR, so the first apply is two-phase:

```sh
cd terraform/examples/api_bronze
cp terraform.tfvars.example terraform.tfvars        # edit; uncomment the backend in versions.tf
terraform init
terraform apply -target=module.platform             # ECR, lake bucket, Glue database and role

repo=$(terraform output -raw api_repository_url)
tag=$(git rev-parse --short HEAD)
mise run docker:build -t "$repo:$tag"               # -p linux/amd64 for x86_64 functions
aws ecr get-login-password | docker login --username AWS --password-stdin "${repo%%/*}"
docker push "$repo:$tag"

terraform apply -var image_tag="$tag"               # everything else
```

The db example is the same with `db_repository_url` and `mise run docker:build --db`.
Repositories are immutable-tagged, so every build needs a new tag. Changing a config is a
`terraform apply` (it updates the function's `CONFIG_JSON`; the next run uses it). Never
change `pipeline_name`, `dataset_name` or `bucket_url` of a running source: that restarts
it from `initial_value`.

## Checks

```sh
mise run tf            # all of the below
mise run tf:fmt        # terraform fmt -check (--fix rewrites)
mise run tf:validate   # init -backend=false + validate, every module and example
mise run tf:test       # terraform test: plan against a mocked AWS provider, asserts + validation guards
mise run tf:lint       # tflint, terraform + AWS rulesets (terraform/.tflint.hcl)
```

They need the Terraform registry and GitHub (tflint plugin) but no AWS credentials, so
they are not part of the offline `mise run check`.
