output "dag_yaml" {
  description = "The rendered dag-factory YAML."
  value       = local.dag_yaml
}

output "dag_ids" {
  description = "DAG ids in the YAML."
  value       = sort(keys(local.dags))
}

output "dag_key" {
  description = "S3 key of the DAG YAML: <dag_prefix>/<source_id>__<name>.yaml."
  value       = local.dag_key
}

output "dag_s3_uri" {
  description = "Where the YAML was written (null without dag_bucket)."
  value       = length(aws_s3_object.dag) == 0 ? null : "s3://${var.dag_bucket}/${local.dag_key}"
}

output "airflow_policy_json" {
  description = "IAM policy for the Airflow role: invoke this pipeline's Lambda, start and watch its state machines, run its Glue jobs."
  value       = local.airflow_policy_json
}
