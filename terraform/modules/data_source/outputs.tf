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

output "drain_loop" {
  description = "The shared drain-loop state machine (split loading; a pipeline with loop = true starts it with its event): arn, role_arn. Null without a connection."
  value = local.bronze == null ? null : {
    arn      = local.bronze.loop_state_machine_arn
    role_arn = local.bronze.state_machine_role_arn
  }
}

output "state_machine_role_arn" {
  description = "Role of the data source's state machines, created or brought in (null without a connection)."
  value       = try(local.bronze.state_machine_role_arn, null)
}

output "grants" {
  description = "What the shared function's role was granted, from the data source: S3 prefixes (<bronze_root>/<source_id> and the quarantine folders of its pipelines, <bronze_root>/_quarantine/<source_id>__*) and secret ids. Null without a connection."
  value       = try(local.bronze.grants, null)
}

output "max_concurrency" {
  description = "How many ingestions may run against the data source at once (null: unlimited)."
  value       = var.max_concurrency
}

output "pool" {
  description = "The Airflow pool every pipeline's ingest task runs in: name ingest__<source_id>, slots (max_concurrency; -1, Airflow's unlimited, for null), include_deferred (a deferred drain loop holds its slot). Create it in Airflow with these settings."
  value = {
    name             = "ingest__${var.source_id}"
    slots            = coalesce(var.max_concurrency, -1)
    include_deferred = true
  }
}

output "dag_bucket" {
  description = "Default DAG bucket of the pipelines (null: output only)."
  value       = var.dag_bucket
}

output "dag_prefix" {
  description = "Default key prefix of the pipelines' DAG files."
  value       = var.dag_prefix
}

output "airflow" {
  description = "Default DAG settings of the pipelines (defaults filled in)."
  value       = var.airflow
}

output "tags" {
  description = "Default tags of the pipelines (theirs merge over these)."
  value       = var.tags
}

output "airflow_policy_json" {
  description = "IAM policy document (JSON) for the Airflow role, which lives outside this repo: lambda:InvokeFunction on the shared function, states:StartExecution on the shared drain loop and states:DescribeExecution on its executions. Null without a connection (nothing to call)."
  value       = local.airflow_policy_json
}
