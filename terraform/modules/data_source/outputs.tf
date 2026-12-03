# A pipeline takes the whole module as its data_source (data_source = module.<source_id>):
# these outputs are the object it reads.

output "source_id" {
  description = "Data source id: the bronze dataset folder and the prefix of its pipelines' names."
  value       = var.source_id
}

output "kind" {
  description = "api or db."
  value       = var.kind
}

output "source_system_name" {
  description = "The source system (default source_id): the pipelines' source_system:<name> tag."
  value       = local.source_system_name
}

output "lake" {
  description = "The lake_platform outputs, as passed in."
  value       = var.lake
}

output "client" {
  description = "kind api: the client the pipelines render into their bronze configs (secret references unresolved). Null without one."
  value       = var.client
}

output "function" {
  description = "The shared bronze function: name, arn, role_arn, timeout_s, memory_mb, architecture, reserved_concurrency. Null without a connection (custom-ingestion pipelines only)."
  value = local.bronze == null ? null : {
    name                 = local.bronze.function_name
    arn                  = local.bronze.function_arn
    role_arn             = local.bronze.role_arn
    timeout_s            = local.bronze.timeout_s
    memory_mb            = local.bronze.memory_mb
    architecture         = local.bronze.architecture
    reserved_concurrency = local.bronze.reserved_concurrency
  }
}
