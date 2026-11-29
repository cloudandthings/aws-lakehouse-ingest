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
  value       = local.bronze_root
}

output "warehouse" {
  description = "s3://<bucket>/<silver_prefix>: the Iceberg warehouse (--warehouse)."
  value       = local.warehouse
}

output "artifacts_root" {
  description = "s3://<bucket>/<artifacts_prefix>: Glue job scripts and silver_glue.zip."
  value       = local.artifacts_root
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

output "silver_job_name" {
  description = "Shared silver Glue job (null when create_silver_job is false)."
  value       = one(aws_glue_job.silver[*].name)
}

output "maintenance_job_name" {
  description = "iceberg_maintenance Glue job (null when create_maintenance_job is false)."
  value       = one(aws_glue_job.maintenance[*].name)
}

output "glue_security_configuration" {
  description = "Glue security configuration using kms_key_arn, for custom silver jobs (null without a key)."
  value       = local.security_configuration
}

output "spark_conf" {
  description = "The jobs' --conf value (Iceberg extensions and glue_catalog), for custom silver jobs."
  value       = local.spark_conf
}

output "silver_glue_zip" {
  description = "S3 URI of silver_glue.zip (--extra-py-files for custom silver jobs; null when no job is on)."
  value       = length(local.artifacts) == 0 ? null : local.artifact_uri["silver_glue.zip"]
}
