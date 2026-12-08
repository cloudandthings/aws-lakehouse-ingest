output "api_repository_url" {
  description = "ECR repository for the bronze_api image: `mise run docker:push --api-repo`."
  value       = module.platform.api_repository_url
}

output "db_repository_url" {
  description = "ECR repository for the bronze_db image: `mise run docker:push --db-repo`."
  value       = module.platform.db_repository_url
}

output "platform_airflow_policy_json" {
  description = "What the Airflow role needs for the platform's Glue jobs (for the IAM repo)."
  value       = module.platform.platform_airflow_policy_json
}

output "glue_role_policy_json" {
  description = "IAM policy (JSON) of the silver Glue role, for the IAM repo to attach to a role it manages."
  value       = module.platform.glue_role_policy_json
}

output "glue_role_trust_principal" {
  description = "Service principal the silver Glue role's trust policy names (sts:AssumeRole)."
  value       = module.platform.glue_role_trust_principal
}

output "maintenance_role_policy_json" {
  description = "IAM policy (JSON) of a separate iceberg_maintenance role (as the Glue role's, without reading bronze/)."
  value       = module.platform.maintenance_role_policy_json
}

output "maintenance_role_trust_principal" {
  description = "Service principal the maintenance Glue role's trust policy names (sts:AssumeRole)."
  value       = module.platform.maintenance_role_trust_principal
}
