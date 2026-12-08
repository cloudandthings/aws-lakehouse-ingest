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

output "role_policy_json" {
  description = "The policy document of the function's role (logs, the data prefixes, secrets, keys), the same one a created role has attached, output whether or not the role is created."
  value       = data.aws_iam_policy_document.function.json
}

output "role_managed_policy_arns" {
  description = "Managed policies a created role gets beside the document (the VPC access policy for a VPC function), for the IAM repo to attach to a role it manages."
  value       = var.vpc_config != null ? ["arn:${local.partition}:iam::aws:policy/service-role/AWSLambdaVPCAccessExecutionRole"] : []
}

output "role_trust_principal" {
  description = "Service principal the function role's trust policy names (sts:AssumeRole)."
  value       = "lambda.amazonaws.com"
}

output "function_arn_static" {
  description = "The function's ARN built from its name, equal to function_arn but known at plan: what the policy documents (a states role's invoke grant) are built from."
  value       = local.function_arn_static
}
