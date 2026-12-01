output "role_arn" {
  description = "The role ARN, created or brought in (null when neither)."
  value       = var.create ? aws_iam_role.this[0].arn : var.existing_role_arn
}

output "role_name" {
  description = "The created role's name (null when brought in or not created)."
  value       = one(aws_iam_role.this[*].name)
}

output "invoked_resources" {
  description = "What a created role may invoke (lambda:InvokeFunction): each function and its versions and aliases."
  value       = one(data.aws_iam_policy_document.invoke_function.statement).resources
}
