output "silver_configs" {
  description = "Rendered silver config per bronze table (JSON), as the Glue job gets it base64 in --pipeline_config."
  value       = local.silver_configs
}

output "silver_jobs" {
  description = "Glue job per silver table: the shared job, or the pipeline's custom job."
  value       = local.silver_job
}

output "dag_yaml" {
  description = "The rendered dag-factory YAML (null when there is no DAG: no group and no manual DAG)."
  value       = local.dag_yaml
}

output "dag_ids" {
  description = "DAG ids in the YAML."
  value       = local.render ? sort(keys(local.dags)) : []
}

output "dag_s3_uri" {
  description = "Where the YAML was written (null without dag_bucket or without a DAG)."
  value       = length(aws_s3_object.dag) == 0 ? null : "s3://${var.dag_bucket}/${local.dag_key}"
}

output "pool" {
  description = "The Airflow pool every silver task of this source runs in: create it with 1 slot."
  value       = local.pool
}

output "airflow_policy_json" {
  description = "IAM policy for the Airflow role: invoke this pipeline's Lambda, start and watch its state machines, run its Glue jobs (null without a DAG)."
  value       = local.render ? local.airflow_policy_json : null
}

output "custom_job" {
  description = "The pipeline's custom silver Glue job (null without custom_job)."
  value = one([for j in module.custom_job : {
    name                   = j.name
    arn                    = j.arn
    role_arn               = j.role_arn
    glue_version           = j.glue_version
    worker_type            = j.worker_type
    number_of_workers      = j.number_of_workers
    timeout                = j.timeout
    max_retries            = j.max_retries
    max_concurrent_runs    = j.max_concurrent_runs
    security_configuration = j.security_configuration
    command_name           = j.command.name
    python_version         = j.command.python_version
    script_location        = j.command.script_location
    default_arguments      = j.default_arguments
  }])
}
