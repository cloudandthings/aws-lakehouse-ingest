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
    kms_key_arn                 = optional(string)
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
  description = "kind db only: the discrete connection fields of the bronze config (docs/db/configuration.md): dialect, host, port, database, service_name, path, username, password, auth, driver_options, isolation_level, naive_timezone; values may be {\"env\": ...} / {\"secret_id\": ...} references. Set, it builds the shared function (in db's VPC), its drain loop and, when asked, the parallel function's state machines, and the role may read the referenced secrets. Null: nothing is built, and only custom-ingestion pipelines may use the data source."
  type        = any
  default     = null

  validation {
    condition     = var.connection == null || var.kind == "db"
    error_message = "connection is for kind = \"db\" only: an api data source takes client."
  }

  validation {
    condition     = var.connection == null || try(tostring(var.connection.dialect) != "", false)
    error_message = "connection must have a dialect (docs/db/configuration.md)."
  }

  validation {
    condition = var.connection == null || try(length(setsubtract(keys(var.connection), [
      "dialect", "host", "port", "database", "service_name", "path", "username", "password",
      "auth", "driver_options", "isolation_level", "naive_timezone",
    ])) == 0, false)
    error_message = "connection's keys are dialect, host, port, database, service_name, path, username, password, auth, driver_options, isolation_level and naive_timezone (docs/db/configuration.md)."
  }
}

# --- db only: networking and the parallel function's state machines -------------------------

variable "db" {
  description = "kind db only, and required with a connection: the shared functions' networking. vpc_id (a route to the database), subnet_ids (private, with a path to S3 and Secrets Manager: VPC endpoints or NAT), port (default connection.port), cidr_blocks or security_group_id (the database, for the egress rule), https_egress_cidr_blocks (S3, Secrets Manager, CloudWatch), extra_security_group_ids."
  type = object({
    vpc_id                   = string
    subnet_ids               = list(string)
    port                     = optional(number)
    cidr_blocks              = optional(list(string), [])
    security_group_id        = optional(string)
    https_egress_cidr_blocks = optional(list(string), ["0.0.0.0/0"])
    extra_security_group_ids = optional(list(string), [])
  })
  default = null

  validation {
    condition     = var.db == null || var.kind == "db"
    error_message = "db is for kind = \"db\" only: an api function runs outside a VPC."
  }

  validation {
    condition     = (var.db != null) == (var.connection != null)
    error_message = "db (vpc_id, subnet_ids, ...) is required with a connection, and only with one (without a connection no function is built)."
  }

  validation {
    condition     = var.db == null || try(length(var.db.subnet_ids) > 0, false)
    error_message = "db.subnet_ids needs at least one subnet."
  }

  validation {
    condition     = var.db == null || try(var.db.security_group_id != null || length(var.db.cidr_blocks) > 0, false)
    error_message = "Give db.cidr_blocks or db.security_group_id so the function can reach the database."
  }

  validation {
    condition     = var.db == null || try(var.db.port != null || can(tonumber(var.connection.port)), false)
    error_message = "The egress rule needs the database port: set db.port, or a literal connection.port."
  }
}

variable "snapshot_state_machine" {
  description = "kind db only, with a connection: build the paged-snapshot state machine (plan -> Map over pages -> finalize) on the parallel function bronze-db-<source_id>-parallel (unreserved, outside the reserved concurrency of the shared function). A pipeline's page_size starts it with its <source_id>__<name>_parallel config, which every page's payload carries. max_concurrency: pages in flight at once, which bounds the load on the database (deep OFFSETs get slower). Null: not built."
  type = object({
    max_concurrency = optional(number, 4)
  })
  default = null

  validation {
    condition     = var.snapshot_state_machine == null || (var.kind == "db" && var.connection != null)
    error_message = "snapshot_state_machine is for kind = \"db\" with a connection: it runs the shared function's plan and finalize modes."
  }

  validation {
    condition     = var.snapshot_state_machine == null || try(var.snapshot_state_machine.max_concurrency >= 1 && floor(var.snapshot_state_machine.max_concurrency) == var.snapshot_state_machine.max_concurrency, false)
    error_message = "snapshot_state_machine.max_concurrency must be a whole number >= 1."
  }
}

variable "backfill_state_machine" {
  description = "kind db only, with a connection: build the windowed-backfill state machine (plan -> Map over windows) on the parallel function (see snapshot_state_machine). A pipeline's manual backfill with windows starts it with its <source_id>__<name>_parallel config. max_concurrency: windows in flight at once, which bounds the load on the database. Null: not built."
  type = object({
    max_concurrency = optional(number, 4)
  })
  default = null

  validation {
    condition     = var.backfill_state_machine == null || (var.kind == "db" && var.connection != null)
    error_message = "backfill_state_machine is for kind = \"db\" with a connection: it runs the shared function's plan mode."
  }

  validation {
    condition     = var.backfill_state_machine == null || try(var.backfill_state_machine.max_concurrency >= 1 && floor(var.backfill_state_machine.max_concurrency) == var.backfill_state_machine.max_concurrency, false)
    error_message = "backfill_state_machine.max_concurrency must be a whole number >= 1."
  }
}

# --- The shared function -----------------------------------------------------------------

variable "function" {
  description = "The shared bronze function, required with a client or connection: image_uri (bronze_api image, deploy/docker/Dockerfile.api, for kind api; bronze_db image, Dockerfile.db, linux/amd64, for db), function_name (default bronze-<kind>-<source_id>, underscores as dashes; db's parallel function is <function_name>-parallel, otherwise the same), architecture (api: default arm64, must match the image's platform; db: x86_64 only), memory_mb (default 1536 for api, size to the largest page; 1024 for db, docs/deployment.md \"Memory sizing\"), timeout_s (the DAG's invoke read timeout follows it), ephemeral_storage_mb (/tmp), safety_margin_s (SAFETY_MARGIN_S), log_level (LOG_LEVEL), log_retention_days, max_loop_iterations (the drain loop's cap)."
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

  validation {
    condition     = var.function == null || var.kind != "db" || try(var.function.architecture, null) == null || try(var.function.architecture, null) == "x86_64"
    error_message = "function.architecture: the db function is x86_64 only (the bronze_db image is linux/amd64: ibm_db has no aarch64 wheel)."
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
  description = "Secrets beyond the {\"secret_id\": ...} references found directly under client.auth and client.headers (api) or connection (db)."
  type        = list(string)
  default     = []
}

variable "kms_key_arns" {
  description = "Customer managed keys the shared function needs beyond the lake's kms_key_arn, which is granted without being listed here (a secrets key, for one)."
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
  description = "Create the one role of the data source's state machines (the drain loop; db also the paged snapshot and windowed backfill). Default false (roles are owned by the IAM repo): pass existing_state_machine_role_arn instead. Neither without a client or connection (no state machine)."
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
