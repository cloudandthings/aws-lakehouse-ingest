output "api_repository_url" {
  description = "ECR repository URL for the api_bronze image."
  value       = local.repository_url["api"]
}

output "api_repository_arn" {
  description = "ECR repository ARN for the api_bronze image."
  value       = local.repository_arn["api"]
}

output "db_repository_url" {
  description = "ECR repository URL for the db_bronze image."
  value       = local.repository_url["db"]
}

output "db_repository_arn" {
  description = "ECR repository ARN for the db_bronze image."
  value       = local.repository_arn["db"]
}

output "bucket" {
  description = "Lake bucket name."
  value       = local.bucket
}

output "bronze_root" {
  description = "s3://<bucket>/<bronze_prefix>: every source's bucket_url and the silver job's --bronze_root."
  value       = "s3://${local.bucket}/${var.bronze_prefix}"
}

output "warehouse" {
  description = "s3://<bucket>/<silver_prefix>: the Iceberg warehouse (--warehouse)."
  value       = "s3://${local.bucket}/${var.silver_prefix}"
}

output "artifacts_root" {
  description = "s3://<bucket>/<artifacts_prefix>: Glue job scripts and silver_glue.zip."
  value       = "s3://${local.bucket}/${var.artifacts_prefix}"
}

output "lifecycle_rules" {
  description = "The lifecycle rules the lake bucket needs, one per prefix, as data (an existing bucket gets none applied: merge them where its lifecycle is managed). The bucket must also be versioned."
  value       = local.lifecycle_rules
}

output "database_name" {
  description = "Glue database of the silver tables (`silver`)."
  value       = local.database_name
}

output "glue_role_arn" {
  description = "Role of the silver Glue job (and of pipelines' custom silver jobs)."
  value       = local.glue_role_arn
}

output "maintenance_role_arn" {
  description = "Role of the iceberg_maintenance job (the Glue role unless separated)."
  value       = local.maintenance_role_arn
}
