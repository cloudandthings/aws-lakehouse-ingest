output "bronze_config" {
  description = "The rendered bronze config (JSON) of a standard pipeline, as its DAG sends it inline in the event's config: secret references unresolved. Validate before apply."
  value       = jsonencode(local.bronze_config)
}

output "silver_config" {
  description = "The rendered silver config (JSON), as the Glue job gets it base64 in --pipeline_config (null without silver). Validate before apply."
  value       = local.silver_config == null ? null : jsonencode(local.silver_config)
}

output "schedule" {
  description = "The main DAG's schedule, defaults filled in (null: manual runs only)."
  value       = local.schedule
}

output "dag_bucket" {
  description = "Bucket of the pipeline's DAG file (null: output only), the data source's unless overridden."
  value       = local.dag_bucket
}

output "dag_prefix" {
  description = "Key prefix of the pipeline's DAG file, the data source's unless overridden."
  value       = local.dag_prefix
}

output "airflow" {
  description = "The pipeline's DAG settings: the data source's, with the pipeline's overrides; tags merged."
  value       = local.airflow
}

output "tags" {
  description = "The pipeline's tags: the data source's, with the pipeline's merged over them."
  value       = local.tags
}
