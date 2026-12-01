output "function_name" {
  description = "Lambda function name."
  value       = local.bronze.function_name
}

output "function_arn" {
  description = "Lambda function ARN."
  value       = local.bronze.function_arn
}

output "role_arn" {
  description = "Function execution role ARN, created or brought in."
  value       = local.bronze.role_arn
}

output "state_machine_role_arn" {
  description = "Role of the source's state machines, created or brought in."
  value       = local.bronze.state_machine_role_arn
}

output "loop_state_machine_arn" {
  description = "Drain-loop state machine ARN (null without an incremental resource or cursor table)."
  value       = local.bronze.loop_state_machine_arn
}

output "config_json" {
  description = "The (main) function's rendered bronze config, as it receives it in CONFIG_JSON. Validate before apply."
  value       = local.bronze.config_json
}

output "grants" {
  description = "What the function role was granted, derived from the config."
  value       = local.bronze.grants
}

output "silver_configs" {
  description = "Rendered silver config per table (JSON), as the Glue job gets it base64 in --pipeline_config. Validate before apply."
  value       = module.silver.pipeline_configs
}

output "silver_jobs" {
  description = "Glue job per silver table."
  value       = module.silver.job_names
}

output "dag_yaml" {
  description = "The rendered dag-factory YAML (null when there is no DAG: no group and no incremental table)."
  value       = module.dags.dag_yaml
}

output "dag_ids" {
  description = "DAG ids in the YAML."
  value       = module.dags.dag_ids
}

output "dag_s3_uri" {
  description = "Where the YAML was written."
  value       = module.dags.dag_s3_uri
}

output "pool" {
  description = "Airflow pool of this source's silver tasks: create it with 1 slot."
  value       = module.dags.pool
}

output "airflow_policy_json" {
  description = "IAM policy document (JSON) for the Airflow role, which lives outside this repo: lambda:InvokeFunction, states:StartExecution/DescribeExecution and the Glue job-run actions on exactly this pipeline's resources."
  value       = module.dags.airflow_policy_json
}

output "custom_job" {
  description = "The pipeline's custom silver Glue job: name, arn, role_arn, glue_version, worker_type, number_of_workers, timeout, max_retries, max_concurrent_runs, security_configuration, command_name, python_version, script_location, default_arguments (null without custom_job)."
  value       = module.silver.custom_job
}

# --- kind db only (null for api) ------------------------------------------------------

output "security_group_id" {
  description = "The function's security group (and the parallel function's: parallel_security_group_id): allow it in the database's ingress."
  value       = one(module.bronze_db[*].security_group_id)
}

output "parallel_function_name" {
  description = "The parallel function (paged snapshots, windowed backfills; null when neither is configured)."
  value       = one(module.bronze_db[*].parallel_function_name)
}

output "parallel_security_group_id" {
  description = "The parallel function's security group (null without one): allow it in the database's ingress."
  value       = one(module.bronze_db[*].parallel_security_group_id)
}

output "parallel_config_json" {
  description = "The parallel function's rendered config (its own pipeline_name, <pipeline_name>_parallel). Validate before apply."
  value       = one(module.bronze_db[*].parallel_config_json)
}

output "snapshot_state_machine_arn" {
  description = "Paged-snapshot state machine (null without a page_size group)."
  value       = local.snapshot_state_machine_arn
}

output "backfill_state_machine_arn" {
  description = "Windowed-backfill state machine (null unless db.backfill_state_machine). The manual DAG starts it (mode backfill with windows); by hand, start it with {\"source_id\", \"table\", \"windows\", \"partition_date\"}, then re-run silver with the manual DAG (mode backfill, that run_date)."
  value       = local.backfill_state_machine_arn
}
