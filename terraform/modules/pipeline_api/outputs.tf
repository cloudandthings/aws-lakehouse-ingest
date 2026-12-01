output "function_name" {
  description = "Lambda function name."
  value       = module.source.function_name
}

output "function_arn" {
  description = "Lambda function ARN."
  value       = module.source.function_arn
}

output "role_arn" {
  description = "Function execution role ARN, created or brought in."
  value       = module.source.role_arn
}

output "state_machine_role_arn" {
  description = "Role of the source's state machines, created or brought in."
  value       = module.source.state_machine_role_arn
}

output "loop_state_machine_arn" {
  description = "Drain-loop state machine ARN (null when no group loops)."
  value       = module.source.loop_state_machine_arn
}

output "schedule_arns" {
  description = "EventBridge Scheduler schedule ARN per group (orchestrator = aws only)."
  value       = module.source.schedule_arns
}

output "config_json" {
  description = "The rendered bronze config, as the function receives it in CONFIG_JSON. Validate before apply."
  value       = module.source.config_json
}

output "grants" {
  description = "What the function role was granted, derived from the config."
  value       = module.source.grants
}

output "silver_configs" {
  description = "Rendered silver config per table (JSON), as the Glue job gets it base64 in --pipeline_config. Validate before apply."
  value       = module.dags.silver_configs
}

output "silver_jobs" {
  description = "Glue job per silver table."
  value       = module.dags.silver_jobs
}

output "dag_yaml" {
  description = "The rendered dag-factory YAML (null with orchestrator = aws)."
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
  value       = module.dags.custom_job
}
