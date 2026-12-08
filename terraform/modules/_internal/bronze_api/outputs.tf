output "function_name" {
  description = "Lambda function name."
  value       = module.function.function_name
}

output "function_arn" {
  description = "Lambda function ARN."
  value       = module.function.function_arn
}

output "memory_mb" {
  description = "Function memory (MB)."
  value       = module.function.memory_mb
}

output "architecture" {
  description = "Instruction set the function runs on (arm64 or x86_64)."
  value       = module.function.architecture
}

output "role_name" {
  description = "Function execution role name, created or brought in."
  value       = module.function.role_name
}

output "role_arn" {
  description = "Function execution role ARN, created or brought in."
  value       = module.function.role_arn
}

output "state_machine_role_arn" {
  description = "Role of the source's state machines, created or brought in (null when created and no state machine exists)."
  value       = local.state_machine_role_arn
}

output "state_machine_role_name" {
  description = "Name of the states role when this module created it (null when brought in or not created): a custom-ingestion pipeline attaches its invoke grant to it."
  value       = module.states_role.role_name
}

output "loop_state_machine_arn" {
  description = "Drain-loop state machine ARN."
  value       = module.drain_loop.state_machine_arn
}

output "grants" {
  description = "What the function role was granted, derived from the data source: S3 prefixes (list/read/write/delete), secret ids and KMS keys (kms:Decrypt, kms:GenerateDataKey)."
  value = {
    s3_data_urls = local.s3_data_urls
    secret_ids   = local.secret_ids
    kms_key_arns = var.kms_key_arns
  }
}

output "quarantine_uri" {
  description = "Where this source's broken pages are written (a data source's: one folder per pipeline, <source_id>__<name>)."
  value       = "${local.quarantine_url}/_quarantine/${local.quarantine_folder}/"
}

output "reserved_concurrency" {
  description = "The function's reserved concurrency (null: unreserved)."
  value       = var.reserved_concurrency
}

output "timeout_s" {
  description = "Function timeout (s)."
  value       = var.function.timeout_s
}

output "function_role_policy_json" {
  description = "Policy document of the function role: the one a created role has attached, output whether or not the role is created."
  value       = module.function.role_policy_json
}

output "function_role_managed_policy_arns" {
  description = "Managed policies a created function role gets beside the document (the VPC access policy for a VPC function)."
  value       = module.function.role_managed_policy_arns
}

output "state_machine_role_policy_json" {
  description = "Policy document of the states role: the one a created role has attached, output whether or not the role is created."
  value       = module.states_role.role_policy_json
}
