output "api_repository_url" {
  description = "ECR repository URL for the bronze_api image."
  value       = local.repository_url["api"]
}

output "api_repository_name" {
  description = "ECR repository name for the bronze_api image: look its pushed tag up with data \"aws_ecr_image\" to pin functions to a digest."
  value       = local.repository_name["api"]
}

output "api_repository_arn" {
  description = "ECR repository ARN for the bronze_api image."
  value       = local.repository_arn["api"]
}

output "db_repository_url" {
  description = "ECR repository URL for the bronze_db image."
  value       = local.repository_url["db"]
}

output "db_repository_name" {
  description = "ECR repository name for the bronze_db image: look its pushed tag up with data \"aws_ecr_image\" to pin functions to a digest."
  value       = local.repository_name["db"]
}

output "db_repository_arn" {
  description = "ECR repository ARN for the bronze_db image."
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
  value       = one(module.silver_job[*].name)
}

output "maintenance_job_name" {
  description = "iceberg_maintenance Glue job (null when create_maintenance_job is false)."
  value       = one(module.maintenance_job[*].name)
}

output "schedules_enabled" {
  description = "Whether the generated DAGs (the pipelines' and the maintenance DAG) are created unpaused; false creates them paused (is_paused_upon_creation). A data source given lake = module.<platform> passes it to its pipelines."
  value       = var.schedules_enabled
}

output "kms_key_arn" {
  description = "The lake's customer managed key (null: SSE-S3). A data source given lake = module.<platform> grants it to its shared functions."
  value       = var.kms_key_arn
}

output "glue_security_configuration" {
  description = "Glue security configuration using kms_key_arn, for every Glue job built from the lake (null without a key)."
  value       = local.security_configuration
}

output "glue_job_defaults" {
  description = "Settings every Glue job built from the lake shares (_internal/glue_job): glue_version, worker_type, number_of_workers, command, python_version."
  value       = local.glue_job_defaults
}

output "common_arguments" {
  description = "Default arguments every silver-reading Glue job shares (--extra-py-files silver_glue.zip, Iceberg, --conf, --warehouse, logging); each job adds its own (--bronze_root, --database...)."
  value       = local.common_arguments
}

output "spark_conf" {
  description = "The jobs' --conf value (Iceberg extensions and glue_catalog), for custom silver jobs."
  value       = local.spark_conf
}

output "silver_glue_zip" {
  description = "S3 URI of silver_glue.zip (--extra-py-files for custom silver jobs; null when no job is on)."
  value       = length(local.artifacts) == 0 ? null : local.artifact_uri["silver_glue.zip"]
}

output "maintenance_dag_yaml" {
  description = "The rendered dag-factory YAML of the weekly maintenance DAG (null when the DAG or the maintenance job is off)."
  value       = local.maintenance_dag_yaml
}

output "maintenance_dag_id" {
  description = "Id of the maintenance DAG (null when off)."
  value       = local.maintenance_dag ? local.maintenance_dag_id : null
}

output "maintenance_dag_s3_uri" {
  description = "Where the maintenance DAG YAML was written (null without dag_bucket or when off)."
  value       = length(aws_s3_object.maintenance_dag) == 0 ? null : "s3://${var.dag_bucket}/${local.maintenance_dag_key}"
}

output "platform_airflow_policy_json" {
  description = "IAM policy for the Airflow role: run the shared silver job and the maintenance job, one statement for each that exists (null when neither does)."
  value       = local.platform_airflow_policy_json
}

output "glue_role_policy_json" {
  description = "IAM policy (JSON) of the silver Glue role: exactly the document a created role gets (reads bronze/ and artifacts/, writes silver/, the Glue catalog, logs, metrics, the lake key), output whether or not the role is created, for the IAM repo to attach to a role it manages."
  value       = data.aws_iam_policy_document.glue["silver"].json
}

output "glue_role_trust_principal" {
  description = "Service principal the silver Glue role's trust policy names (sts:AssumeRole)."
  value       = "glue.amazonaws.com"
}

output "maintenance_role_policy_json" {
  description = "IAM policy (JSON) of a separate iceberg_maintenance role: exactly the document create_maintenance_role gives it (as the Glue role's, without reading bronze/), output whether or not that role is created."
  value       = data.aws_iam_policy_document.glue["maintenance"].json
}

output "maintenance_role_trust_principal" {
  description = "Service principal the maintenance Glue role's trust policy names (sts:AssumeRole)."
  value       = "glue.amazonaws.com"
}
