output "dag_yaml" {
  description = "The rendered dag-factory YAML (null with a custom DAG)."
  value       = local.dag_yaml
}

output "dag_ids" {
  description = "DAG ids in the DAG file: the YAML's, or the custom DAG's one <source_id>__<name> (tf:configs checks it)."
  value       = local.custom_dag ? [local.pipeline_dag_id] : sort(keys(local.pipeline_dags))
}

output "dag_key" {
  description = "S3 key of the DAG file: <dag_prefix>/<source_id>__<name>.yaml, or .py for a custom DAG."
  value       = local.dag_key
}

output "dag_s3_uri" {
  description = "Where the DAG file was written (null without dag_bucket)."
  value       = length(concat(aws_s3_object.dag, aws_s3_object.custom_dag)) == 0 ? null : "s3://${var.dag_bucket}/${local.dag_key}"
}

output "spec_json" {
  description = "The pipeline's spec (O19): its main DAG's settings, tasks, pools and asset, which the YAML is built from and a custom DAG reads."
  value       = local.spec_json
}

output "spec_key" {
  description = "S3 key of the spec beside a custom DAG: <dag_prefix>/<source_id>__<name>.json (null without a custom DAG)."
  value       = local.spec_key
}

output "spec_s3_uri" {
  description = "Where the spec was written (null without a custom DAG or dag_bucket)."
  value       = length(aws_s3_object.spec) == 0 ? null : "s3://${var.dag_bucket}/${local.spec_key}"
}

output "airflow_policy_json" {
  description = "IAM policy for the Airflow role: invoke this pipeline's Lambda, start and watch its state machines, run its Glue jobs."
  value       = local.airflow_policy_json
}
