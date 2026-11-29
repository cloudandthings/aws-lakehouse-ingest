output "silver_configs" {
  description = "Rendered silver config per bronze table (JSON), as the Glue job gets it base64 in --pipeline_config."
  value       = local.silver_configs
}

output "silver_jobs" {
  description = "Glue job per silver table: the shared job, or the pipeline's custom job."
  value       = local.silver_job
}

output "dag_yaml" {
  description = "The rendered dag-factory YAML (null with orchestrator = aws)."
  value       = local.dag_yaml
}

output "dag_ids" {
  description = "DAG ids in the YAML."
  value       = local.dag_yaml == null ? [] : sort(keys(local.dags))
}

output "dag_s3_uri" {
  description = "Where the YAML was written (null without dag_bucket or with orchestrator = aws)."
  value       = length(aws_s3_object.dag) == 0 ? null : "s3://${var.dag_bucket}/${local.dag_key}"
}

output "pool" {
  description = "The Airflow pool every silver task of this source runs in: create it with 1 slot."
  value       = local.pool
}

output "airflow_policy_json" {
  description = "IAM policy for the Airflow role: invoke this pipeline's Lambda, start and watch its state machines, run its Glue jobs (null with orchestrator = aws)."
  value       = local.dag_yaml == null ? null : local.airflow_policy_json
}

output "custom_job" {
  description = "The pipeline's custom silver Glue job (null without custom_job)."
  value = one([for j in aws_glue_job.custom : {
    name              = j.name
    arn               = j.arn
    role_arn          = j.role_arn
    glue_version      = j.glue_version
    script_location   = j.command[0].script_location
    default_arguments = j.default_arguments
  }])
}
