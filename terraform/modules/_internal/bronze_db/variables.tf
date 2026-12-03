variable "source_id" {
  description = "Source id: names the function."
  type        = string

  validation {
    condition     = can(regex("^[A-Za-z0-9_][A-Za-z0-9_.-]*$", var.source_id))
    error_message = "source_id must be a plain name: no '/', not starting with '.'."
  }
}

variable "config" {
  description = "The bronze_db config document (decoded JSON, docs/db/configuration.md). bucket_url, dataset_name, connection secrets and tables drive IAM, networking and alarms."
  type        = any

  validation {
    condition = alltrue([
      for k in ["pipeline_name", "dataset_name", "bucket_url", "connection", "tables"] : can(var.config[k])
    ])
    error_message = "config must have pipeline_name, dataset_name, bucket_url, connection and tables."
  }

  validation {
    condition     = startswith(try(var.config.bucket_url, ""), "s3://")
    error_message = "config.bucket_url must be an s3:// URL for a Lambda deployment."
  }
}

variable "function" {
  description = "The main function (the parallel one is <function_name>-parallel, otherwise the same): image_uri (bronze_db image in ECR, deploy/docker/Dockerfile.db, linux/amd64 only: the function is x86_64), function_name (default bronze-db-<source_id>, underscores as dashes), memory_mb (size from a measured validate-plus-run on the largest table, docs/deployment.md \"Memory sizing\"; ~1 GB covers the fixed cost), ephemeral_storage_mb (/tmp: dlt buffers files there before upload), timeout_s (longer than SAFETY_MARGIN_S plus the slowest page), safety_margin_s (SAFETY_MARGIN_S), log_level (LOG_LEVEL), log_retention_days, max_loop_iterations (split-loading loop cap)."
  type = object({
    image_uri            = string
    function_name        = optional(string)
    memory_mb            = optional(number, 1024)
    ephemeral_storage_mb = optional(number, 2048)
    timeout_s            = optional(number, 900)
    safety_margin_s      = optional(number, 120)
    log_level            = optional(string, "INFO")
    log_retention_days   = optional(number, 30)
    max_loop_iterations  = optional(number, 48)
  })
}

variable "reserved_concurrency" {
  description = "The main function's reserved concurrency. Keep 1 for incremental loads (two concurrent runs of one pipeline both read state and the last writer wins). The parallel function is always unreserved."
  type        = number
  default     = 1
  nullable    = true
}

# --- Network --------------------------------------------------------------------------

variable "vpc_id" {
  description = "VPC with a route to the database."
  type        = string
}

variable "subnet_ids" {
  description = "Private subnets for the function. They also need a path to S3 and Secrets Manager: VPC endpoints (gateway for S3, interface for Secrets Manager) or a NAT gateway."
  type        = list(string)
}

variable "db_port" {
  description = "Database port. Default: connection.port from the config."
  type        = number
  default     = null
}

variable "db_cidr_blocks" {
  description = "CIDR blocks of the database, for the egress rule. Give this or db_security_group_id."
  type        = list(string)
  default     = []
}

variable "db_security_group_id" {
  description = "The database's security group, for the egress rule. Its ingress must allow this function's security group (output security_group_id)."
  type        = string
  default     = null

  validation {
    condition     = var.db_security_group_id != null || length(var.db_cidr_blocks) > 0
    error_message = "Give db_cidr_blocks or db_security_group_id so the function can reach the database."
  }
}

variable "https_egress_cidr_blocks" {
  description = "HTTPS egress for S3, Secrets Manager and CloudWatch (endpoints or NAT)."
  type        = list(string)
  default     = ["0.0.0.0/0"]
}

variable "extra_security_group_ids" {
  description = "Further security groups for the function."
  type        = list(string)
  default     = []
}

# --- Access, orchestration, alarms ---------------------------------------------------

variable "extra_secret_ids" {
  description = "Secrets beyond the {\"secret_id\": ...} references found directly under connection."
  type        = list(string)
  default     = []
}

variable "kms_key_arns" {
  description = "Customer managed keys the function needs (bronze bucket, secrets)."
  type        = list(string)
  default     = []
}

variable "snapshot_state_machine" {
  description = "Create the paged-snapshot state machine (plan -> Map over pages -> finalize; templates/db_snapshot.asl.json.tftpl) on the parallel function: <function_name>-parallel, unreserved, with its own pipeline_name <pipeline_name>_parallel."
  type        = bool
  default     = false
}

variable "snapshot_max_concurrency" {
  description = "Pages in flight at once. Bounds the load on the source database: deep OFFSETs get slower."
  type        = number
  default     = 4
}

variable "backfill_state_machine" {
  description = "Create the windowed-backfill state machine (plan -> Map over windows; templates/db_backfill.asl.json.tftpl) on the parallel function (see snapshot_state_machine)."
  type        = bool
  default     = false
}

variable "forward_config" {
  description = "Forward the execution input's `config` (the inline bronze config) into every Lambda payload the snapshot and backfill state machines build, for a shared function that has no CONFIG_JSON. Off: the payloads are unchanged."
  type        = bool
  default     = false
}

variable "backfill_max_concurrency" {
  description = "Windows in flight at once. Bounds the load on the source database."
  type        = number
  default     = 4
}

# --- Roles: created, or brought in ----------------------------------------------------

variable "roles" {
  description = "Created or brought in, exactly one of each pair (default: neither, roles are owned by the IAM repo). create_function_role: <function_name>-function, shared by the main and parallel functions, with exactly the grants derived from the config; existing_function_role_arn: the role brought in. create_state_machine_role: <function_name>-states for this source's state machines (drain loop, paged snapshot, windowed backfill), when one exists (_internal/states_role); existing_state_machine_role_arn: the role brought in. Nothing is attached to a role brought in: docs/deployment.md lists what it must allow."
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
