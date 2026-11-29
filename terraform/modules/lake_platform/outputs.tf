output "api_repository_url" {
  description = "ECR repository URL for the api_bronze image (null when not created)."
  value       = try(aws_ecr_repository.this["api"].repository_url, null)
}

output "db_repository_url" {
  description = "ECR repository URL for the db_bronze image (null when not created)."
  value       = try(aws_ecr_repository.this["db"].repository_url, null)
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
