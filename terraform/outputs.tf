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
