output "dag_yaml" {
  description = "The rendered dag-factory YAML (null when there is no DAG: no group and no manual DAG)."
  value       = local.dag_yaml
}

output "dag_ids" {
  description = "DAG ids in the YAML."
  value       = local.render ? sort(keys(local.dags)) : []
}

output "dag_key" {
  description = "S3 key of the DAG YAML: <dag_prefix>/<source_id>.yaml, or a pipeline's <dag_prefix>/<source_id>__<name>.yaml (null without a DAG)."
  value       = local.render ? local.dag_key : null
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
