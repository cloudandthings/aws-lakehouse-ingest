variable "name_prefix" {
  description = "Prefix for the names of created resources (bucket, ECR repositories, Glue roles and jobs)."
  type        = string
}

variable "create_bucket" {
  description = "Create the lake bucket <name_prefix>-lake. False: set existing_bucket_name."
  type        = bool
  default     = true

  validation {
    condition     = var.create_bucket != (var.existing_bucket_name != null)
    error_message = "Set exactly one of create_bucket = true or existing_bucket_name."
  }
}

variable "existing_bucket_name" {
  description = "Use this existing bucket as the lake bucket (with create_bucket = false). Part of every source's bucket_url, which is part of its dlt state identity: never change it under running sources."
  type        = string
  default     = null
}

variable "bronze_prefix" {
  description = "Key prefix of bronze (dlt) data in the lake bucket."
  type        = string
  default     = "bronze"
}

variable "silver_prefix" {
  description = "Key prefix of the silver Iceberg warehouse in the lake bucket."
  type        = string
  default     = "silver"
}

variable "artifacts_prefix" {
  description = "Key prefix of the Glue job scripts and silver_glue.zip in the lake bucket."
  type        = string
  default     = "artifacts"
}

variable "create_database" {
  description = "Create the Glue database `silver`. False: set existing_database_name."
  type        = bool
  default     = true

  validation {
    condition     = var.create_database != (var.existing_database_name != null)
    error_message = "Set exactly one of create_database = true or existing_database_name."
  }
}

variable "existing_database_name" {
  description = "Existing Glue database for silver (with create_database = false). Must be `silver`: the silver job writes to glue_catalog.silver."
  type        = string
  default     = null

  validation {
    condition     = var.existing_database_name == null || var.existing_database_name == "silver"
    error_message = "existing_database_name must be \"silver\": silver.job writes to that database."
  }
}

variable "create_glue_role" {
  description = "Create the Glue role <name_prefix>-silver-glue for the silver job (and the maintenance job unless it has its own). Default false (roles are owned by the IAM repo): pass existing_glue_role_arn instead."
  type        = bool
  default     = false

  validation {
    condition     = var.create_glue_role != (var.existing_glue_role_arn != null)
    error_message = "Set exactly one of create_glue_role = true or existing_glue_role_arn."
  }
}

variable "existing_glue_role_arn" {
  description = "Existing role for the Glue jobs (with create_glue_role = false). Nothing is attached to it: docs/deployment.md lists what it must allow."
  type        = string
  default     = null
}

variable "create_maintenance_role" {
  description = "Give the maintenance job its own created role, <name_prefix>-iceberg-maintenance. Default: it shares the Glue role."
  type        = bool
  default     = false

  validation {
    condition     = !(var.create_maintenance_role && var.existing_maintenance_role_arn != null)
    error_message = "Set at most one of create_maintenance_role = true or existing_maintenance_role_arn."
  }
}

variable "existing_maintenance_role_arn" {
  description = "Existing role for the maintenance job only. Default: it shares the Glue role."
  type        = string
  default     = null
}

variable "create_silver_job" {
  description = "Create the shared silver Glue job <name_prefix>-silver (create only: it runs this repo's code)."
  type        = bool
  default     = true
}

variable "create_maintenance_job" {
  description = "Create the iceberg_maintenance Glue job <name_prefix>-iceberg-maintenance (create only)."
  type        = bool
  default     = true
}

variable "create_maintenance_dag" {
  description = "Render the weekly maintenance DAG iceberg_maintenance (create only; only while create_maintenance_job is on)."
  type        = bool
  default     = true
}

variable "maintenance_schedule" {
  description = "Cron schedule (UTC) of the maintenance DAG."
  type        = string
  default     = "0 3 * * 0"
}

variable "maintenance_arguments" {
  description = "Extra iceberg_maintenance arguments for the DAG's run, e.g. { \"--retain_days\" = \"14\" } (docs/silver/maintenance.md). --database is always the silver database."
  type        = map(string)
  default     = {}
}

variable "dag_bucket" {
  description = "Bucket the maintenance DAG YAML and the Airflow scaffolding (lake_dags.py, lake_airflow.py, defaults.yml) are written to, the one the pipelines write their DAGs to (null: the YAML is output only, no scaffolding uploaded)."
  type        = string
  default     = null
}

variable "dag_prefix" {
  description = "Key prefix of the maintenance DAG YAML and the scaffolding: <dag_prefix>/iceberg_maintenance.yaml, <dag_prefix>/lake_dags.py. May be a subfolder of a shared DAG folder."
  type        = string
  default     = "dags"
}

variable "airflow_scaffolding_dir" {
  description = "Directory holding the scaffolding files uploaded to dag_bucket. Null: src/orchestration/ of this repository."
  type        = string
  default     = null
}

variable "airflow" {
  description = "Maintenance DAG settings, as the pipelines' airflow variable."
  type = object({
    start_date  = optional(string, "2026-01-01")
    tags        = optional(list(string), [])
    aws_conn_id = optional(string)
  })
  default = {}
}

variable "schedules_enabled" {
  description = "false creates every generated DAG (the maintenance DAG here, the pipelines' through the lake output) paused (is_paused_upon_creation): for dev, where nothing should run on a schedule until someone unpauses it. It only sets the state at creation; Airflow keeps a DAG's later pause state."
  type        = bool
  default     = true
}

variable "glue_artifacts_dir" {
  description = "Directory holding `mise run silver:package` output (silver_glue.zip, silver_job.py, maintenance_job.py), uploaded to <artifacts_prefix>/glue/. Required while a job is on. Relative paths resolve against the directory Terraform runs in: prefer path.root-based or absolute paths."
  type        = string
  default     = null

  validation {
    condition     = var.glue_artifacts_dir != null || !(var.create_silver_job || var.create_maintenance_job)
    error_message = "glue_artifacts_dir is required while create_silver_job or create_maintenance_job is on: run `mise run silver:package` and point it at the output."
  }
}

variable "silver_job_max_concurrent_runs" {
  description = "Concurrent runs of the shared silver job: every pipeline's tables run in parallel through it."
  type        = number
  default     = 20
}

variable "noncurrent_version_days" {
  description = "Days a created bucket keeps noncurrent object versions (the artifacts/ rollback window; elsewhere, objects dlt or Iceberg already deleted)."
  type        = number
  default     = 30
}

variable "kms_key_arn" {
  description = "Customer managed KMS key. Null uses SSE-S3. Encrypts a created bucket and created ECR repositories, is granted to created Glue roles and backs the Glue security configuration. Output as kms_key_arn: every data_source given lake = this module grants its functions kms:Decrypt and kms:GenerateDataKey on it."
  type        = string
  default     = null
}

variable "create_api_repository" {
  description = "Create the ECR repository <name_prefix>-bronze-api for the bronze_api image (src/images/bronze-api/Dockerfile). False: set existing_api_repository_name."
  type        = bool
  default     = true

  validation {
    condition     = var.create_api_repository != (var.existing_api_repository_name != null)
    error_message = "Set exactly one of create_api_repository = true or existing_api_repository_name."
  }
}

variable "existing_api_repository_name" {
  description = "Existing ECR repository for the bronze_api image (with create_api_repository = false)."
  type        = string
  default     = null
}

variable "create_db_repository" {
  description = "Create the ECR repository <name_prefix>-bronze-db for the bronze_db image (src/images/bronze-db/Dockerfile). False: set existing_db_repository_name."
  type        = bool
  default     = true

  validation {
    condition     = var.create_db_repository != (var.existing_db_repository_name != null)
    error_message = "Set exactly one of create_db_repository = true or existing_db_repository_name."
  }
}

variable "existing_db_repository_name" {
  description = "Existing ECR repository for the bronze_db image (with create_db_repository = false)."
  type        = string
  default     = null
}

variable "ecr_keep_images" {
  description = "How many images each created ECR repository keeps. Keep enough to roll back."
  type        = number
  default     = 20
}

variable "force_destroy" {
  description = "Allow destroying non-empty buckets and repositories. Keep false for anything but a sandbox: the lake bucket holds the dlt cursor state and the silver tables."
  type        = bool
  default     = false
}

variable "tags" {
  description = "Tags for every resource."
  type        = map(string)
  default     = {}
}
