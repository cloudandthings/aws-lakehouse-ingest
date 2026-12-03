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
  description = "Function execution role ARN, created or brought in. A created role's ARN is known only once its policies are attached, so a second function passed it as existing_function_role_arn is created after them."
  value       = local.function_role_arn

  depends_on = [
    aws_iam_role_policy.function,
    aws_iam_role_policy_attachment.vpc,
  ]
}

output "log_group_name" {
  description = "Function log group."
  value       = aws_cloudwatch_log_group.this.name
}

output "config_json" {
  description = "The rendered config, as passed in CONFIG_JSON (null without a config)."
  value       = local.config_json
}

output "memory_mb" {
  description = "Function memory (MB)."
  value       = aws_lambda_function.this.memory_size
}

output "architecture" {
  description = "Instruction set the function runs on (arm64 or x86_64)."
  value       = one(aws_lambda_function.this.architectures)
}

output "vpc_config" {
  description = "Subnets and security groups the function runs in (null outside a VPC)."
  value       = var.vpc_config
}

output "reserved_concurrency" {
  description = "The function's reserved concurrency (null: unreserved)."
  value       = aws_lambda_function.this.reserved_concurrent_executions == -1 ? null : aws_lambda_function.this.reserved_concurrent_executions
}
