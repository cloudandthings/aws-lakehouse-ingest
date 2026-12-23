# Hand-off: what the IAM and Airflow repos provide

This repo does not own the IAM roles or Airflow. This page is the one place that lists what the IAM
team and the Airflow platform team do, once and for each new data source or pipeline. The detail
lives in [deployment.md](deployment.md#create-or-bring-each-component) (roles),
[orchestration/airflow.md](orchestration/airflow.md) (scaffolding, pools) and
[../terraform/README.md](../terraform/README.md) (modules); this page links to them instead of
repeating them.

## What a data source gives you: `handoff`

Every `data_source` module outputs `handoff`, one object holding what the other repos need for that
data source:

| Key | Holds | For |
|---|---|---|
| `function_role` | `policy_json`, `managed_policy_arns` (the AWS VPC access policy, db only), `trust_principal` | the IAM team: the shared function's role |
| `state_machine_role` | `policy_json`, `trust_principal` | the IAM team: the state machines' role |
| `pool` | `name` (`ingest__<source_id>`), `slots` (`-1` is unlimited), `include_deferred` | the Airflow team: the ingest pool |
| `airflow_policy_json` | the policy the Airflow role needs to start this data source's function and state machines | the IAM team: the Airflow role |
| `secret_ids` | the Secrets Manager ids the function reads; they must exist before the first run | whoever owns secrets |
| `security_group_ids` | the function's security groups (db only); allow them in the database's ingress | the database team |

Policies are null and the lists empty for a data source without a connection. Expose it from the
data source's file so the outputs of a new data source are one copy-pasted block:

```hcl
output "inventory_handoff" {
  value = module.inventory.handoff
}
```

Per pipeline, `custom_ingest_role_policy_json`, `custom_ingest_drain_loop_policy_json` and the
pipeline's own `airflow_policy_json` are separate outputs. The root (`terraform/outputs.tf`) outputs
the platform's `glue_role_policy_json` and `glue_role_trust_principal`,
`maintenance_role_policy_json` and `maintenance_role_trust_principal`, and
`platform_airflow_policy_json`, beside the ECR repository URLs.

## Order of work

1. **IAM repo:** create the roles (the platform's Glue and maintenance roles, each data source's
   function and state machine roles, a custom function's role) with their trust principals, and
   give the deployer the permissions below.
2. **This repo:** `terraform apply` (`mise run deploy:bootstrap --env <env>` the first time). The
   roles' ARNs go in as `existing_*_role_arn`. The client's CI/CD pipeline calls the delivery tasks
   (`release:build`, `deploy:plan`, `deploy:apply`, `deploy:bootstrap`:
   [deployment.md](deployment.md#delivery-tasks)).
3. **IAM repo:** attach the policy JSON outputs to the roles, and the Airflow policies to the Airflow
   role.
4. **Airflow repo:** sync the DAG prefix, then import the pools.
5. **First run:** a db pipeline starts with `{"mode": "validate"}`, then unpause the DAG. Nobody
   runs anything before step 4: a task whose pool does not exist waits without an error.

## The deployer

The principal that runs `terraform apply` needs, beyond the services the modules build:

| Need | Why |
|---|---|
| `iam:PassRole` on every brought-in role (function, state machine, Glue, maintenance, a custom function's) | Lambda, Step Functions and Glue are created with a role the deployer passes |
| `AWSLambdaVPCAccessExecutionRole` attached to a db function role **before the first apply** | Lambda checks the role can create network interfaces when it creates a function in a VPC; the apply fails otherwise. It is in `handoff.function_role.managed_policy_arns` |
| S3 write on the DAG bucket's prefix | Terraform uploads the scaffolding, the DAG YAML and `pools.json` files |

## Once only

The Airflow platform provides:

- Airflow 3.2 with `apache-airflow-providers-amazon` 9.41.0 or later and `dag-factory==1.1.0`
  installed.
- AWS access for the workers: the Airflow role with the `airflow_policy_json` outputs attached, and
  `platform_airflow_policy_json`.
- A DAG folder that syncs `dag_bucket`/`dag_prefix`, which may be a subfolder of a shared DAG
  folder ([orchestration/airflow.md](orchestration/airflow.md#deploying-the-scaffolding)). The
  scaffolding (`lake_dags.py`, `lake_airflow.py`, `defaults.yml`) is uploaded by `lakehouse_platform`.
- The pools, imported from the `*.pools.json` files beside the DAGs (file by file, or merged with
  `jq -s add *.pools.json > pools.json`); import again after a `max_concurrency` change
  ([orchestration/airflow.md](orchestration/airflow.md)).

The IAM repo provides the roles in step 1 above and the trust principals in
[deployment.md](deployment.md#create-or-bring-each-component).

## For each new data source

1. Add one `.tf` file with the `data_source` block and its pipelines
   ([terraform.md](terraform.md), `terraform/examples/`).
2. IAM: create the function and state machine roles from `handoff.function_role` and
   `handoff.state_machine_role` (policy, trust principal, managed policies), and add
   `handoff.airflow_policy_json` to the Airflow role.
3. Secrets: create every id in `handoff.secret_ids`.
4. Database: allow `handoff.security_group_ids` in its ingress.
5. Apply, then import the new `ingest__<source_id>.pools.json`.

## For each new pipeline

1. Add the `pipeline` block to the data source's file.
2. Apply, then import its `silver__<source_id>__<name>.pools.json` (a keys pipeline has none).
3. A pipeline with custom ingestion from a zip: grant `custom_ingest_role_policy_json` to its role;
   when its schedule loops, add `custom_ingest_drain_loop_policy_json` to the state machine role.
   A custom Glue job or custom ingestion: add the pipeline's `airflow_policy_json` to the Airflow
   role.
4. A db pipeline: run `{"mode": "validate"}` before unpausing.
