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

output "role_name" {
  description = "Function execution role name (both functions), created or brought in."
  value       = module.function.role_name
}

output "role_arn" {
  description = "Function execution role ARN (both functions), created or brought in."
  value       = module.function.role_arn
}

output "state_machine_role_arn" {
  description = "Role of the source's state machines (drain loop, paged snapshot, windowed backfill), created or brought in (null when created and no state machine exists)."
  value       = local.state_machine_role_arn
}

output "state_machine_role_name" {
  description = "Name of the states role when this module created it (null when brought in or not created): a custom-ingestion pipeline attaches its invoke grant to it."
  value       = module.states_role.role_name
}

output "security_group_id" {
  description = "The function's security group (and the parallel function's: parallel_security_group_id): allow it in the database's ingress."
  value       = aws_security_group.function["main"].id
}

output "vpc_config" {
  description = "The function's subnets and security groups."
  value       = module.function.vpc_config
}

output "parallel_vpc_config" {
  description = "The parallel function's subnets and security groups (null without one)."
  value       = one(module.parallel[*].vpc_config)
}

output "timeout_s" {
  description = "Function timeout (s), both functions."
  value       = var.function.timeout_s
}

output "architecture" {
  description = "Instruction set the functions run on (x86_64: the db image is amd64 only)."
  value       = module.function.architecture
}

output "reserved_concurrency" {
  description = "The main function's reserved concurrency (null: unreserved)."
  value       = module.function.reserved_concurrency
}

output "parallel_reserved_concurrency" {
  description = "The parallel function's reserved concurrency: always null (unreserved), as is a function without one."
  value       = one(module.parallel[*].reserved_concurrency)
}

output "parallel_function_name" {
  description = "The parallel function (paged snapshots, windowed backfills; null when neither is configured)."
  value       = one(module.parallel[*].function_name)
}

output "parallel_function_arn" {
  description = "The parallel function's ARN (null without one). Only its state machines invoke it."
  value       = one(module.parallel[*].function_arn)
}

output "parallel_security_group_id" {
  description = "The parallel function's security group (null without one): allow it in the database's ingress."
  value       = try(aws_security_group.function["parallel"].id, null)
}

output "loop_state_machine_arn" {
  description = "Drain-loop state machine ARN ."
  value       = module.drain_loop.state_machine_arn
}

output "snapshot_state_machine_arn" {
  description = "Paged-snapshot state machine ARN, on the parallel function (null unless snapshot_state_machine)."
  value       = try(aws_sfn_state_machine.snapshot[0].arn, null)
}

output "grants" {
  description = "What the function role was granted, derived from the data source: S3 prefixes (list/read/write/delete), secret ids and KMS keys (kms:Decrypt, kms:GenerateDataKey)."
  value = {
    s3_data_urls = local.s3_data_urls
    secret_ids   = local.secret_ids
    kms_key_arns = var.kms_key_arns
  }
}

output "snapshot_definition" {
  description = "The paged-snapshot state machine's definition (ASL JSON; null unless snapshot_state_machine)."
  value       = try(aws_sfn_state_machine.snapshot[0].definition, null)
}

output "backfill_definition" {
  description = "The windowed-backfill state machine's definition (ASL JSON; null unless backfill_state_machine)."
  value       = try(aws_sfn_state_machine.backfill[0].definition, null)
}

output "backfill_state_machine_arn" {
  description = "Windowed-backfill state machine ARN, on the parallel function (null unless backfill_state_machine)."
  value       = try(aws_sfn_state_machine.backfill[0].arn, null)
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
