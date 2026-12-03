# Building block: one container-image Lambda function with its log group, error alarm and
# event invoke config, and its role when create_function_role is true. The callers (the bronze
# components) derive the S3 grants and secrets from the source config and set the defaults.

variable "function_name" {
  description = "Lambda function name; also names the created role, the log group and the error alarm."
  type        = string
}

variable "config" {
  description = "The source config document (decoded JSON). Passed as-is in CONFIG_JSON; the handler validates it. With the other variables it must fit Lambda's 4 KB environment. Null: no CONFIG_JSON (a data source's shared function, whose config travels in each event)."
  type        = any
  default     = null
}

variable "image_uri" {
  description = "Container image URI (ECR), built from deploy/docker/Dockerfile.api or deploy/docker/Dockerfile.db."
  type        = string
}

variable "architecture" {
  description = "arm64 or x86_64. Must match the image's platform."
  type        = string

  validation {
    condition     = contains(["arm64", "x86_64"], var.architecture)
    error_message = "architecture must be arm64 or x86_64."
  }
}

variable "memory_mb" {
  description = "Function memory. Size from a measured run on the largest page/table."
  type        = number
}

variable "ephemeral_storage_mb" {
  description = "/tmp size: dlt buffers files there before upload."
  type        = number
}

variable "timeout_s" {
  description = "Function timeout."
  type        = number

  validation {
    condition     = var.timeout_s >= 60 && var.timeout_s <= 900
    error_message = "timeout_s must be between 60 and 900."
  }
}

variable "safety_margin_s" {
  description = "SAFETY_MARGIN_S: seconds kept free before the timeout."
  type        = number

  validation {
    condition     = var.timeout_s > var.safety_margin_s + 60
    error_message = "timeout_s must exceed safety_margin_s + 60, or split loading has no budget (the minimum budget is 60 s)."
  }
}

variable "reserved_concurrency" {
  description = "Reserved concurrency. 1 for any function running incremental loads (two concurrent runs of one pipeline both read state and the last writer wins). Null leaves the function unreserved."
  type        = number
  nullable    = true
}

variable "log_level" {
  description = "LOG_LEVEL."
  type        = string
}

variable "log_retention_days" {
  description = "CloudWatch log retention."
  type        = number
}

variable "extra_environment" {
  description = "Additional environment variables."
  type        = map(string)
  default     = {}
}

variable "vpc_config" {
  description = "Subnets and security groups when the function runs in a VPC."
  type = object({
    subnet_ids         = list(string)
    security_group_ids = list(string)
  })
  default = null
}

variable "s3_data_urls" {
  description = "s3://bucket/prefix URLs the function lists, reads, writes and deletes under."
  type        = list(string)

  validation {
    condition     = alltrue([for u in var.s3_data_urls : can(regex("^s3://[^/]+", u))])
    error_message = "Every s3_data_urls entry must be an s3:// URL."
  }
}

variable "secret_ids" {
  description = "Secrets Manager secret names or ARNs referenced by the config ({\"secret_id\": ...})."
  type        = list(string)
}

variable "create_function_role" {
  description = "Create the function role <function_name>-function with exactly the grants derived from the config. Default false (roles are owned by the IAM repo): pass existing_function_role_arn instead."
  type        = bool
  default     = false

  validation {
    condition     = var.create_function_role != (var.existing_function_role_arn != null)
    error_message = "Set exactly one of create_function_role = true or existing_function_role_arn."
  }
}

variable "existing_function_role_arn" {
  description = "Existing Lambda execution role (with create_function_role = false). Nothing is attached to it: docs/deployment.md lists what it must allow."
  type        = string
  default     = null
}

variable "kms_key_arns" {
  description = "KMS keys the function may use (bucket CMK, secrets CMK)."
  type        = list(string)
}

variable "shared_role_function_names" {
  description = "Other functions that run under the role this module creates (passed its role_arn as existing_function_role_arn): the role may also write their log groups. Ignored without create_function_role."
  type        = list(string)
  default     = []
}

variable "alarm_actions" {
  description = "SNS topic ARNs (or other alarm actions) notified by every alarm."
  type        = list(string)
}

variable "tags" {
  description = "Tags for every resource."
  type        = map(string)
}
