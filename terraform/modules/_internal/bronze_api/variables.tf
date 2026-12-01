variable "source_id" {
  description = "Source id: names the function."
  type        = string

  validation {
    condition     = can(regex("^[A-Za-z0-9_][A-Za-z0-9_.-]*$", var.source_id))
    error_message = "source_id must be a plain name: no '/', not starting with '.'."
  }
}

variable "config" {
  description = "The bronze_api config document (decoded JSON, docs/api/configuration.md). bucket_url, dataset_name, pipeline_name, quarantine_url and the client's secret references drive the IAM grants."
  type        = any

  validation {
    condition = alltrue([
      for k in ["pipeline_name", "dataset_name", "bucket_url", "resources"] : can(var.config[k])
    ])
    error_message = "config must have pipeline_name, dataset_name, bucket_url and resources."
  }

  validation {
    condition     = startswith(try(var.config.bucket_url, ""), "s3://")
    error_message = "config.bucket_url must be an s3:// URL for a Lambda deployment."
  }
}

variable "function" {
  description = "The function: image_uri (bronze_api image in ECR, deploy/docker/Dockerfile.api; one image serves every API source), function_name (default bronze-api-<source_id>, underscores as dashes), architecture (arm64 or x86_64; must match the platform the image was built for, docker:build -p), memory_mb (a page is held several times over: bytes, text, parsed, Arrow; size to the largest page, start at 1-2 GB and measure), ephemeral_storage_mb (/tmp, 2-10 GB: dlt buffers files there before upload), timeout_s (split loading uses the remaining time; unsorted APIs must finish within it), safety_margin_s (SAFETY_MARGIN_S), log_level (LOG_LEVEL), log_retention_days, max_loop_iterations (split-loading loop cap)."
  type = object({
    image_uri            = string
    function_name        = optional(string)
    architecture         = optional(string, "arm64")
    memory_mb            = optional(number, 1536)
    ephemeral_storage_mb = optional(number, 2048)
    timeout_s            = optional(number, 900)
    safety_margin_s      = optional(number, 120)
    log_level            = optional(string, "INFO")
    log_retention_days   = optional(number, 30)
    max_loop_iterations  = optional(number, 48)
  })
}

variable "reserved_concurrency" {
  description = "Keep 1 for any function running incremental loads. Null only for a dedicated parallel-backfill function whose config has its own pipeline_name."
  type        = number
  default     = 1
  nullable    = true
}

variable "extra_secret_ids" {
  description = "Secrets beyond the {\"secret_id\": ...} references found directly under client.auth and client.headers (e.g. nested ones)."
  type        = list(string)
  default     = []
}

variable "kms_key_arns" {
  description = "Customer managed keys the function needs (bronze bucket, secrets)."
  type        = list(string)
  default     = []
}

# --- Roles: created, or brought in ----------------------------------------------------

variable "roles" {
  description = "Created or brought in, exactly one of each pair (default: neither, roles are owned by the IAM repo). create_function_role: <function_name>-function, with exactly the grants derived from the config; existing_function_role_arn: the role brought in. create_state_machine_role: <function_name>-states for this source's drain loop, when one exists (_internal/states_role); existing_state_machine_role_arn: the role brought in. Nothing is attached to a role brought in: docs/deployment.md lists what it must allow."
  type = object({
    create_function_role            = optional(bool, false)
    existing_function_role_arn      = optional(string)
    create_state_machine_role       = optional(bool, false)
    existing_state_machine_role_arn = optional(string)
  })
  default = {}

  validation {
    condition     = var.roles.create_state_machine_role != (var.roles.existing_state_machine_role_arn != null)
    error_message = "Set exactly one of create_state_machine_role = true or existing_state_machine_role_arn."
  }
}

variable "alarm_actions" {
  description = "SNS topic ARNs notified by the alarms."
  type        = list(string)
  default     = []
}

variable "tags" {
  description = "Tags for every resource."
  type        = map(string)
  default     = {}
}
