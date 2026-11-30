output "function_name" {
  description = "Lambda function name."
  value       = aws_lambda_function.this.function_name
}

output "function_arn" {
  description = "Lambda function ARN."
  value       = aws_lambda_function.this.arn
}

output "role_name" {
  description = "Function execution role name, created or brought in (attach extra policies here)."
  value       = var.create_function_role ? aws_iam_role.function[0].name : element(split("/", var.existing_function_role_arn), length(split("/", var.existing_function_role_arn)) - 1)
}

output "role_arn" {
  description = "Function execution role ARN, created or brought in."
  value       = local.function_role_arn
}

output "state_machine_role_arn" {
  description = "Role of the source's state machines, created or brought in (null when the module creates it and no state machine needs it)."
  value       = local.state_machine_role_arn
}

output "log_group_name" {
  description = "Function log group."
  value       = aws_cloudwatch_log_group.this.name
}

output "loop_state_machine_arn" {
  description = "Split-loading state machine ARN (null when no schedule loops)."
  value       = try(aws_sfn_state_machine.loop[0].arn, null)
}

output "config_json" {
  description = "The rendered config, as passed in CONFIG_JSON."
  value       = local.config_json
}

output "schedule_arns" {
  description = "EventBridge Scheduler schedule ARN per schedule name (empty with orchestrator = airflow)."
  value       = { for k, s in aws_scheduler_schedule.this : k => s.arn }
}
