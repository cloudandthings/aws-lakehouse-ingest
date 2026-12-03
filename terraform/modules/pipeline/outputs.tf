output "bronze_config" {
  description = "The rendered bronze config (JSON) of a standard pipeline, as its DAG sends it inline in the event's config: secret references unresolved. Validate before apply."
  value       = jsonencode(local.bronze_config)
}

output "silver_config" {
  description = "The rendered silver config (JSON), as the Glue job gets it base64 in --pipeline_config (null without silver). Validate before apply."
  value       = local.silver_config == null ? null : jsonencode(local.silver_config)
}
