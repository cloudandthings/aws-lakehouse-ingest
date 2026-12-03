output "bronze_config" {
  description = "The rendered bronze config (JSON) of a standard pipeline, as its DAG sends it inline in the event's config: secret references unresolved. Validate before apply."
  value       = jsonencode(local.bronze_config)
}
