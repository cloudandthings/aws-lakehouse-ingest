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

variable "noncurrent_version_days" {
  description = "Days a created bucket keeps noncurrent object versions (the artifacts/ rollback window; elsewhere, objects dlt or Iceberg already deleted)."
  type        = number
  default     = 30
}

variable "kms_key_arn" {
  description = "Customer managed KMS key. Null uses SSE-S3. Encrypts a created bucket and created ECR repositories, is granted to created Glue roles and backs the Glue security configuration. Grant every function kms:Decrypt and kms:GenerateDataKey on it."
  type        = string
  default     = null
}

variable "create_api_repository" {
  description = "Create the ECR repository for the api_bronze image (docker/Dockerfile.api)."
  type        = bool
  default     = true
}

variable "create_db_repository" {
  description = "Create the ECR repository for the db_bronze image (docker/Dockerfile.db)."
  type        = bool
  default     = true
}

variable "ecr_keep_images" {
  description = "How many images each ECR repository keeps. Keep enough to roll back."
  type        = number
  default     = 20
}

variable "force_destroy" {
  description = "Allow destroying non-empty buckets and repositories. Keep false for anything but a sandbox: the bronze bucket holds the dlt cursor state."
  type        = bool
  default     = false
}

variable "tags" {
  description = "Tags for every resource."
  type        = map(string)
  default     = {}
}
