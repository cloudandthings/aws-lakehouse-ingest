variable "source_id" {
  description = "Data source id: the bronze dataset folder <bronze_root>/<source_id>/, the shared function bronze-<kind>-<source_id>, the ingest pool ingest__<source_id>, and the prefix of its pipelines' names (<source_id>__<name>). ^[a-z][a-z0-9_]*$ with no '__'."
  type        = string

  validation {
    condition     = can(regex("^[a-z][a-z0-9_]*$", var.source_id)) && !strcontains(var.source_id, "__")
    error_message = "source_id must match ^[a-z][a-z0-9_]*$ with no '__': <source_id>__<name> must split unambiguously."
  }
}

variable "kind" {
  description = "api (bronze_api: a REST API, connection `client`) or db (bronze_db: a relational database, connection `connection`). Picks the shared function and which inputs apply."
  type        = string

  validation {
    condition     = contains(["api", "db"], var.kind)
    error_message = "kind must be \"api\" or \"db\"."
  }
}

variable "source_system_name" {
  description = "The source system this data source reaches (two data sources reaching one system, e.g. its API and its database, share it). Tags only (source_system:<name>). Default: source_id."
  type        = string
  default     = null

  validation {
    condition     = var.source_system_name == null || can(regex("^[a-z][a-z0-9_]*$", var.source_system_name))
    error_message = "source_system_name must match ^[a-z][a-z0-9_]*$."
  }
}

variable "lake" {
  description = "The lake_platform module's outputs (pass the module: lake = module.platform). Passed on to the data source's pipelines."
  type = object({
    bucket                      = string
    bronze_root                 = string
    warehouse                   = string
    artifacts_root              = string
    silver_job_name             = optional(string)
    glue_role_arn               = string
    silver_glue_zip             = optional(string)
    glue_security_configuration = optional(string)
    common_arguments            = map(string)
    glue_job_defaults = object({
      glue_version      = string
      worker_type       = string
      number_of_workers = number
      command           = string
      python_version    = string
    })
  })
}

# --- The connection: shaped by kind, optional -------------------------------------------

variable "client" {
  description = "kind api only: the source-wide client of the bronze config (docs/api/configuration.md): base_url, paginator, and optionally auth and headers, whose values may be {\"env\": ...} / {\"secret_id\": ...} references. Set, it builds the shared function and drain loop and the role may read the referenced secrets. Null: nothing is built, and only custom-ingestion pipelines may use the data source."
  type        = any
  default     = null

  validation {
    condition     = var.client == null || var.kind == "api"
    error_message = "client is for kind = \"api\" only: a db data source takes connection."
  }

  validation {
    condition     = var.client == null || (can(var.client.base_url) && can(var.client.paginator))
    error_message = "client must have base_url and paginator."
  }

  validation {
    condition     = var.client == null || try(length(setsubtract(keys(var.client), ["base_url", "paginator", "auth", "headers"])) == 0, false)
    error_message = "client's keys are base_url, paginator, auth and headers."
  }
}

variable "connection" {
  description = "kind db only: the discrete connection fields of the bronze config (docs/db/configuration.md). Not built yet: a db data source serves custom-ingestion pipelines only."
  type        = any
  default     = null

  validation {
    condition     = var.connection == null || var.kind == "db"
    error_message = "connection is for kind = \"db\" only: an api data source takes client."
  }

  validation {
    condition     = var.connection == null || var.kind != "db"
    error_message = "connection: the db shared function is not built yet; leave it out (custom-ingestion pipelines only)."
  }
}

variable "db" {
  description = "kind db only: networking of the shared function (vpc_id, subnet_ids, port, cidr_blocks or security_group_id, https_egress_cidr_blocks, extra_security_group_ids) and the paged-snapshot / windowed-backfill state machines with their max concurrencies."
  type = object({
    vpc_id                   = string
    subnet_ids               = list(string)
    port                     = optional(number)
    cidr_blocks              = optional(list(string), [])
    security_group_id        = optional(string)
    https_egress_cidr_blocks = optional(list(string), ["0.0.0.0/0"])
    extra_security_group_ids = optional(list(string), [])
    snapshot_state_machine   = optional(bool, false)
    snapshot_max_concurrency = optional(number, 4)
    backfill_state_machine   = optional(bool, false)
    backfill_max_concurrency = optional(number, 4)
  })
  default = null

  validation {
    condition     = var.db == null || var.kind == "db"
    error_message = "db (vpc_id, subnet_ids, ...) is for kind = \"db\" only: leave it out for kind = \"api\"."
  }
}

# --- The shared function -----------------------------------------------------------------

variable "function" {
  description = "The shared bronze function, required with a client or connection: image_uri (bronze_api image, deploy/docker/Dockerfile.api, for kind api), function_name (default bronze-<kind>-<source_id>, underscores as dashes), architecture (default arm64 for api; must match the image's platform), memory_mb (default 1536 for api: size to the largest page), timeout_s (the DAG's invoke read timeout follows it), ephemeral_storage_mb (/tmp), safety_margin_s (SAFETY_MARGIN_S), log_level (LOG_LEVEL), log_retention_days, max_loop_iterations (the drain loop's cap)."
  type = object({
    image_uri            = string
    function_name        = optional(string)
    architecture         = optional(string)
    memory_mb            = optional(number)
    timeout_s            = optional(number, 900)
    ephemeral_storage_mb = optional(number, 2048)
    safety_margin_s      = optional(number, 120)
    log_level            = optional(string, "INFO")
    log_retention_days   = optional(number, 30)
    max_loop_iterations  = optional(number, 48)
  })
  default = null

  validation {
    condition     = var.function != null || (var.client == null && var.connection == null)
    error_message = "function (image_uri, ...) is required with a client or connection: it is the shared function's."
  }

  validation {
    condition     = var.function == null || contains(["arm64", "x86_64"], coalesce(try(var.function.architecture, null), "arm64"))
    error_message = "function.architecture must be arm64 or x86_64."
  }
}

variable "max_concurrency" {
  description = "Source protection: how many ingestions may run against the data source at once (1: one at a time; null: unlimited). The size of the Airflow pool ingest__<source_id>, which every pipeline's ingest task runs in, and the shared function's reserved concurrency (the backstop)."
  type        = number
  default     = 1
  nullable    = true

  validation {
    condition     = var.max_concurrency == null || try(var.max_concurrency >= 1 && floor(var.max_concurrency) == var.max_concurrency, false)
    error_message = "max_concurrency must be a whole number >= 1, or null (unlimited)."
  }
}

variable "extra_secret_ids" {
  description = "Secrets beyond the {\"secret_id\": ...} references found directly under client.auth and client.headers."
  type        = list(string)
  default     = []
}

variable "kms_key_arns" {
  description = "Customer managed keys the shared function needs (lake bucket, secrets)."
  type        = list(string)
  default     = []
}

# --- Delivery and Airflow defaults of the data source's pipelines ---------------------------

variable "dag_bucket" {
  description = "Default bucket your Airflow DAG sync reads, for the data source's pipelines (each may override it). Null: output only."
  type        = string
  default     = null
}

variable "dag_prefix" {
  description = "Default key prefix of the pipelines' DAG files in dag_bucket."
  type        = string
  default     = "dags"
}

variable "airflow" {
  description = "Default DAG settings of the data source's pipelines (each may override them; tags merge): start_date, tags, ingest_needed_callable and ingest_route_callable (dotted paths), ingest_timeout_min (how long a state machine ingest is waited for), aws_conn_id (default: the operators' own), silver_pool (the silver task's pool; default none)."
  type = object({
    start_date             = optional(string, "2026-01-01")
    tags                   = optional(list(string), [])
    ingest_needed_callable = optional(string, "lake_airflow.ingest_needed")
    ingest_route_callable  = optional(string, "lake_airflow.ingest_route")
    ingest_timeout_min     = optional(number, 720)
    aws_conn_id            = optional(string)
    silver_pool            = optional(string)
  })
  default  = {}
  nullable = false
}

# --- Roles: brought in (default), or created ---------------------------------------------

variable "create_function_role" {
  description = "Create the shared function's role. Default false (roles are owned by the IAM repo): pass existing_function_role_arn instead. Neither without a client or connection (no function)."
  type        = bool
  default     = false

  validation {
    condition = !(var.create_function_role && var.existing_function_role_arn != null) && (
      var.create_function_role || var.existing_function_role_arn != null || (var.client == null && var.connection == null)
    )
    error_message = "Set exactly one of create_function_role = true or existing_function_role_arn (neither when the data source has no client or connection)."
  }
}

variable "existing_function_role_arn" {
  description = "Existing Lambda execution role (with create_function_role = false). Nothing is attached to it."
  type        = string
  default     = null
}

variable "create_state_machine_role" {
  description = "Create the one role of the data source's state machines (the drain loop). Default false (roles are owned by the IAM repo): pass existing_state_machine_role_arn instead. Neither without a client or connection (no state machine)."
  type        = bool
  default     = false

  validation {
    condition = !(var.create_state_machine_role && var.existing_state_machine_role_arn != null) && (
      var.create_state_machine_role || var.existing_state_machine_role_arn != null || (var.client == null && var.connection == null)
    )
    error_message = "Set exactly one of create_state_machine_role = true or existing_state_machine_role_arn (neither when the data source has no client or connection)."
  }
}

variable "existing_state_machine_role_arn" {
  description = "Existing Step Functions role (with create_state_machine_role = false). Nothing is attached to it."
  type        = string
  default     = null
}

variable "alarm_actions" {
  description = "SNS topic ARNs notified by the alarms."
  type        = list(string)
  default     = []
}

variable "tags" {
  description = "Tags for every resource, and the default tags of the data source's pipelines (theirs merge over these)."
  type        = map(string)
  default     = {}
}
