# How the Terraform fits together

A short orientation to `terraform/`: what each module is for, what a data source and a pipeline turn into,
and how a change gets from a file to a running pipeline. For every input and output, see
[terraform/README.md](../terraform/README.md). For the reasons behind the design, see
[orchestration/design.md](orchestration/design.md). For worked examples to open file by
file, see [terraform/examples/api/](../terraform/examples/api/platform.tf) (a REST API data source)
and [terraform/examples/db/](../terraform/examples/db/platform.tf) (a Postgres data source); the
comment at the top of each `platform.tf` gives the reading order.

## The one idea

**Terraform is the source of truth for every pipeline.** You describe an access path to a source
system once, in a `data_source` block, and each table in its own `pipeline` block, all in HCL: the
table's bronze ingestion, its silver config and when it runs. There are no config files to keep
beside them. Terraform then:

1. creates the AWS resources (Lambda, IAM, state machines, Glue jobs, alarms), and
2. **renders the documents the runtimes read**:

| Document | Rendered from | Delivered as | Read by |
|---|---|---|---|
| Bronze config, one per table | the data source's `client` / `connection` and the pipeline's `bronze.standard` | Inline in the `config` of each event its DAG sends | `bronze_api` / `bronze_db` `config.py` |
| Silver config, one per table | the pipeline's `silver` | Base64 in the DAG, passed as the Glue `--pipeline_config` argument | `silver_glue` |
| DAGs | `<source_id>__<name>` (main), `<source_id>__<name>__<key>` per extra schedule |
| DAG file | `dags/<source_id>__<name>.yaml` |
| Airflow pool | `ingest__<source_id>` (`max_concurrency` slots: ingestions at once against the data source) |
| Airflow silver pool | `silver__<source_id>__<name>` (1 slot, held while deferred: one silver writer per table; the pipeline's `silver_pool` output; a keys pipeline's task uses its target's) |
| dlt pipeline name | `<source_id>__<name>` (derived) |
| Lambda | `bronze-api-<source_id>` / `bronze-db-<source_id>` (underscores become dashes); a custom `package` deploys `ingest-<source_id>-<name>` |

**Never change a pipeline's `name`, the data source's `source_id` or the lake's bucket of a running
pipeline.** dlt keys its cursor state on them, so a change silently restarts the source from
`initial_value`.

## What a DAG does

A pipeline's main DAG runs on its `schedule` (extra schedules start it through trigger DAGs; a
run already active queues the next):

1. **`ingest_needed`** skips ingestion for a past `run_date`, so a re-run of an old date only
   re-runs silver.
2. **`ingest`** invokes the Lambda (a custom pipeline may instead name its own `state_machine_arn` with `timeout_min`: `ingest` starts it with the same event as its input, deferred, in the ingest pool, and a succeeded execution is a finished ingestion; `loop` is rejected beside it) with the run's mode, dates and the pipeline's bronze config. With
   `loop`, `ingest_loop` starts the drain-loop state machine and waits for it; a db pipeline may
   instead start the paged-snapshot (`ingest_snapshot`) or windowed-backfill (`ingest_windows`)
   state machine. `ingest_route` picks among them from the run's params. All take a slot in the
   data source's pool.
3. **`silver__<name>`** runs the Glue job (the shared one, or the pipeline's own), reading that run's
   bronze partition. It publishes an Airflow Asset that downstream (gold) DAGs can trigger on.

The main DAG's params (`mode`, window, `run_date`, `force_ingest`, `loop`, `page_size`, `windows`)
serve backfills, ad-hoc full reloads and re-runs as manual runs of the same DAG.

To add tasks of your own (a sensor, an approval gate), give the pipeline a **custom DAG**:
`dag = { custom = "${path.module}/dags/<source_id>__<name>.py" }`. Terraform uploads your Python
file instead of the generated YAML, with the pipeline's spec beside it, and
`lake_airflow.pipeline_tasks` rebuilds the steps above from the spec so you only add yours
([orchestration/airflow.md](orchestration/airflow.md#a-custom-dag); the api example's `products`
does it).

Airflow is the only scheduler: nothing else runs a source on a schedule
([orchestration O7](orchestration/design.md#o7-who-triggers-runs-airflow-only)).

## Environments and state

`terraform/` is the one root module, for every environment ([orchestration O20](orchestration/design.md#o20-one-terraform-root-one-file-per-data-source-environments-as-var-files)):
`versions.tf`, `providers.tf`, `backend.tf`, `variables.tf`, `platform.tf` (the `lakehouse_platform`
block) and, as you add them, one `<data source>.tf` per data source holding its `data_source` and
`pipeline` blocks. It ships with the platform and no data sources; `modules/` and `examples/`
are subfolders the root does not load. An environment is two files, not a folder:

| File | Holds |
|---|---|
| `env/<env>.tfvars` | The values that differ: `region`, `assume_role_arn` (the provider's `assume_role`), the brought-in role ARNs, `dag_bucket` and `dag_prefix`, networking, secret ARNs, image digests, `schedules_enabled` |
| `env/<env>.s3.tfbackend` | The environment's state: `bucket`, `key`, `region` of its S3 backend (`use_lockfile = true`) |

```sh
terraform -chdir=terraform init -reconfigure -backend-config=env/dev.s3.tfbackend
terraform -chdir=terraform plan -var-file=env/dev.tfvars
```

Every source file exists once, so environments cannot drift: a source's blocks are the same in
every environment, and what differs is a Terraform variable used in the block
(`base_url = var.shopfront_base_url`) or a secret (for example a database host). Schedules,
pipelines and silver configs never differ. `env/dev.tfvars` and `env/prod.tfvars` ship with
placeholders; replace them with the client's values.

- **`region` has no default.** It decides where all lake data lives, so set it in the var file
  to a region the client's data residency rules allow (under POPIA, for example, `af-south-1`
  keeps South African personal information in the country).
- **State is remote and partial.** `backend.tf` names only the `s3` backend; the bucket, key and
  region come from the `.s3.tfbackend` file at init, so `terraform init` fails on the
  placeholders until they are real. The `mise run tf:*` checks initialise with `-backend=false`
  and need neither.
- **`schedules_enabled = false`** (dev) creates every generated DAG, the pipelines' main and trigger
  DAGs and the maintenance DAG, paused (`is_paused_upon_creation`), so nothing runs on a schedule until
  someone unpauses it. It only sets the state at creation: Airflow keeps a DAG's later pause state,
  and manual runs work either way.

`examples/api` and `examples/db` are not environments: they are runnable references of one
data source file each, planned offline by their tests, with their own backend placeholders.
Copy a source's file from them into `terraform/`.

## Deploying

Images are built and pushed outside Terraform, by `mise run docker:push`; Terraform only looks
the pushed tag up and pins each function to its digest
([orchestration/design.md](orchestration/design.md) O18).

The first apply has two phases, because a Lambda needs its image in ECR and ECR is created by
the platform:

1. `terraform apply -target=module.platform`
2. `mise run docker:push --api-repo <api_repository_url>` (`--db-repo <db_repository_url>` for
   the db image). It prints the tag.
3. `terraform apply -var image_tag=<tag>`.

`mise run deploy:bootstrap --env <env>` runs these three steps. Later, a code change is
`mise run release:build --env <env>` then `mise run deploy:apply --env <env>`; an HCL change is
`deploy:plan` and `deploy:apply`. The tasks are in
[deployment.md](deployment.md#delivery-tasks), the full commands in
[terraform/README.md](../terraform/README.md#deploying).

### After apply: outside Terraform

- Create the secrets the connections reference.
- Allow each db data source's security groups in its database's ingress.
- A brought-in role: attach the data source's `function_role_policy_json` (and `function_role_managed_policy_arns`) and `state_machine_role_policy_json`, and the lake's `glue_role_policy_json` and `maintenance_role_policy_json`, each trusting the principal output beside it; a looping custom pipeline adds its `custom_ingest_drain_loop_policy_json` to the state machine role. The lake's KMS
  key is included (created roles get it through `lake = module.platform`;
  [deployment.md](deployment.md#permissions-an-existing-role-must-have)).
- A custom ingestion `package` runs on a role you bring (`bronze.custom.package.role_arn`): grant it the pipeline's `custom_ingest_role_policy_json` output (the example's `custom_ingest_role_policies`).
- In Airflow:
  - Pass `dag_bucket` to `lakehouse_platform` so it uploads `src/orchestration/` with each release ([orchestration/airflow.md](orchestration/airflow.md)).
  - Create each output `pools` entry (the slots it gives).
  - Attach each `airflow_policies` entry (a `data_source`'s or `pipeline`'s `airflow_policy_json`, and `lakehouse_platform`'s `platform_airflow_policy_json` for the shared silver and maintenance jobs) to the Airflow role.
- Run a new database pipeline once with `{"mode": "validate"}`.

The IAM and Airflow repos are told what to do from each data source's `handoff` output and the
order of work on [handoff.md](handoff.md).

## Day-to-day changes

| Change | What to do |
|---|---|
| Add a table | Add a `pipeline` block for it (bronze, silver, schedule); apply |
| Find rows a source hard-deletes | Add a keys pipeline for the table: a `pipeline` block with `name`, `keys_of = module.<pipeline>` and a `full` schedule (weekly); apply ([below](#a-keys-pipeline-hard-deletes)) |
| Change when something runs | Edit the pipeline's `schedule` or `extra_schedules`; apply |
| Add a task to a pipeline's DAG | Give the pipeline `dag = { custom = ... }`, a Python file around the standard tasks ([orchestration/airflow.md](orchestration/airflow.md#a-custom-dag)); `mise run tf:configs`; apply |
| Size or time a custom silver job | Set `silver.custom`'s optional `glue_version`, `worker_type`, `number_of_workers`, `timeout_min`, `connections` or `max_concurrency` (defaults: the lake's Glue defaults, 60 minutes, 2 runs); the DAG waits for `timeout_min`. A `--extra-py-files` in its `arguments` is appended after `silver_glue.zip` |
| Change silver columns | Edit the pipeline's `silver`; apply. The next silver run uses it ([silver/configuration.md](silver/configuration.md) covers schema evolution) |
| Ingest with your own code | Set `bronze = { custom = { ... } }`: `function_arn` (a Lambda you deploy), `state_machine_arn` (a state machine you deploy, with `timeout_min`), or `package = { zip_path, zip_sha256, handler, runtime, role_arn, memory_mb?, architecture?, environment?, vpc? }` (the pipeline deploys the zip as `ingest-<source_id>-<name>`); `timeout_s` at most 900. The `refunds_export` pipeline in [terraform/examples/api](../terraform/examples/api/shopfront.tf) shows a package; the guide is [custom.md](custom.md) and the contract [bronze-contract.md](bronze-contract.md#custom-ingestion) |
| Add a data source | Add a `<source_id>.tf` file with its `data_source` block and its pipelines; apply; then do the [after-apply](#after-apply-outside-terraform) steps for it |
| Reset a table's cursor | Use a new pipeline `name` ([deployment.md](deployment.md#operations)); never delete bronze objects |
| New code version | Build and push an image with a new tag; apply with that tag |

## A keys pipeline: hard deletes

A source that deletes rows and records nothing about it leaves no trace for incremental or full
runs: the row just stops appearing. A **keys pipeline** finds those rows by comparing a cheap
snapshot of the table's keys with silver ([silver/design.md S13](silver/design.md#s13-hard-deletes-from-a-keys-snapshot-through-a-keys-pipeline)).
It is a `pipeline` block that names its target and a schedule, and nothing else:

```hcl
module "inventory_warehouses_keys" {
  source   = "../../modules/pipeline"
  keys_of  = module.inventory_warehouses
  name     = "warehouses_keys"
  schedule = { cron = "0 3 * * 0", mode = "full" }
}
```

Everything else is derived from the target, so the two cannot disagree:

- **Data source and ingest pool**: the target's.
- **Bronze**: a standard db table entry with the target's `table`, `schema`, `where`, `backend` and
  `primary_key`, and `columns` set to the source columns behind the target's silver `key`. It has no
  cursor, so every run is a `full` landing of the keys.
- **Silver**: the [keys form](silver/configuration.md#the-keys-form-deletes_of) (`deletes_of` is the
  target): the target's key columns with their cleaning, and its `snapshot_guard`. It tombstones every
  key live in the target's silver table and missing from the snapshot. It creates no table of its own.
- **Silver pool**: the silver task runs in the target's pool `silver__<source_id>__<target>`, so the two
  pipelines never write that table at once. The keys pipeline's own `silver_pool` output is null.

`data_source`, `bronze` and `silver` beside `keys_of` are errors. The target must be a standard db
ingestion with a table (not a `query`, not `bronze.custom`), with shared-job silver in write mode `scd2`
(not `silver.custom`), and without an integer cursor; each rule is a validation on `keys_of` that names
the reason. Its schedules and `extra_schedules` accept only mode `full`, with no `page_size`, `windows`
or `loop`. A key that is recreated comes back through the target's own incremental run.

## Checking without AWS

None of these need AWS credentials:

```sh
mise run tf            # everything below
mise run tf:test       # plans every module and example against a mocked AWS provider, with assertions
mise run tf:configs    # renders each example, validates configs with the real config.py,
                       # and loads the DAG YAML and custom DAGs into a local Airflow DagBag
mise run tf:lint       # tflint
```

A key the module rejects or a silver config `config.py` would reject fails here, before any `apply`.

## Where to read more

| Question | Document |
|---|---|
| Every module input and output | [terraform/README.md](../terraform/README.md) |
| What the bronze config keys mean | [api/configuration.md](api/configuration.md), [db/configuration.md](db/configuration.md) |
| What the silver config keys mean | [silver/configuration.md](silver/configuration.md) |
| Function sizing, alarms, operations | [deployment.md](deployment.md) |
| Airflow side: params, re-runs, pools | [orchestration/airflow.md](orchestration/airflow.md) |
| Why it is designed this way | [orchestration/design.md](orchestration/design.md) (O1 to O16) |
| What has not been proven on real AWS yet | [open-items.md](open-items.md) |
