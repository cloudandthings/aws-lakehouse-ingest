output "function_name" {
  description = "Lambda function name."
  value       = module.function.function_name
}

output "function_arn" {
  description = "Lambda function ARN."
  value       = module.function.function_arn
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
  value       = module.function.state_machine_role_arn
}

output "security_group_id" {
  description = "The function's security group: allow it in the database's ingress."
  value       = aws_security_group.function.id
}

output "schedule_arns" {
  description = "EventBridge Scheduler schedule ARN per schedule name (empty with orchestrator = airflow)."
  value       = module.function.schedule_arns
}

output "loop_state_machine_arn" {
  description = "Split-loading state machine ARN (null when no schedule loops)."
  value       = module.function.loop_state_machine_arn
}

output "snapshot_state_machine_arn" {
  description = "Paged-snapshot state machine ARN (null unless snapshot_state_machine)."
  value       = try(aws_sfn_state_machine.snapshot[0].arn, null)
}

output "grants" {
  description = "What the function role was granted, derived from the config: S3 prefixes (list/read/write/delete) and secret ids."
  value = {
    s3_data_urls = local.s3_data_urls
    secret_ids   = local.secret_ids
  }
}

output "config_json" {
  description = "The rendered config, as the function receives it in CONFIG_JSON. Validate before apply."
  value       = module.function.config_json
}

output "backfill_state_machine_arn" {
  description = "Windowed-backfill state machine ARN (null unless backfill_state_machine)."
  value       = try(aws_sfn_state_machine.backfill[0].arn, null)
}
