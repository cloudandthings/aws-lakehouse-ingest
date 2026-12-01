variable "source_id" {
  description = "Source id: the bronze dataset_name, DAG ids <source_id>__<group>, silver tables silver.<source_id>__<table>. ^[a-z][a-z0-9_]*$ with no '__' (docs/orchestration/design.md O2)."
  type        = string

  validation {
    condition     = can(regex("^[a-z][a-z0-9_]*$", var.source_id)) && !strcontains(var.source_id, "__")
    error_message = "source_id must match ^[a-z][a-z0-9_]*$ with no '__': <source_id>__<table> must split unambiguously."
  }
}

variable "kind" {
  description = "api (bronze_api: a REST API, its endpoints are `resources`) or db (bronze_db: a relational database, its `tables`). Picks the bronze component, the config schema and which of `api` / `db` applies."
  type        = string

  validation {
    condition     = contains(["api", "db"], var.kind)
    error_message = "kind must be \"api\" or \"db\"."
  }
}

variable "config_dir" {
  description = "A folder holding the pipeline's documents, one folder per table: bronze.yaml (the bronze config without its resources / tables), schedules.yaml (optional, as `schedules`), tables/<name>/bronze.yaml (one resource or table entry; name = folder) and tables/<name>/silver.yaml (optional, its silver config). config, silver and schedules are merged over it by key. Relative paths resolve against the directory Terraform runs in."
  type        = string
  default     = null
}

variable "config" {
  description = "The bronze config document (decoded JSON): bronze_api's (docs/api/configuration.md) for kind api, bronze_db's (docs/db/configuration.md) for db; with config_dir, top-level keys that replace bronze.yaml's (no resources / tables). bucket_url is always lake.bronze_root (a value in the document is replaced); dataset_name is the source_id (may be left out). Silver reads <bronze_root>/<source_id>/<table>. Validated in inputs.tf."
  type        = any
  default     = null
}

variable "lake" {
  description = "The lake_platform module's outputs (pass the module: lake = module.platform)."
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

variable "silver" {
  description = "Silver per bronze table: { <name> = { config = <silver config, decoded JSON>, custom = <bool> } }; with config_dir, merged over the table's silver.yaml (e.g. { orders_raw = { custom = true } }). source_id, table and kind are filled in (if given they must match). custom = true runs the table through custom_job. A table without an entry has no silver. Validated in inputs.tf."
  type        = any
  default     = {}
}

variable "custom_job" {
  description = "This pipeline's own silver Glue job, for tables with custom = true: { script (local path; uploaded under the lake's artifacts/), name, role_arn (default: lake.glue_role_arn), arguments, max_retries }. It gets the shared job's arguments and silver_glue.zip (docs/silver/design.md S1)."
  type = object({
    script      = string
    name        = optional(string)
    role_arn    = optional(string)
    arguments   = optional(map(string), {})
    max_retries = optional(number, 0)
  })
  default = null

  validation {
    condition     = var.custom_job == null || var.lake.silver_glue_zip != null
    error_message = "custom_job needs lake.silver_glue_zip (--extra-py-files): turn a lake_platform job on so silver_glue.zip is uploaded."
  }
}

variable "schedules" {
  description = "One scheduled DAG <source_id>__<name> per group: { <name> = { mode (incremental | full), tables, schedule (Airflow cron or preset), timezone (default UTC), loop (default false), page_size (kind db only) } }; with config_dir, each group's attributes are merged over schedules.yaml's. loop = true ingests through the drain-loop state machine, page_size through the paged-snapshot state machine, else one Lambda invocation. Typed any so an unknown attribute fails rather than being dropped; validated in inputs.tf."
  type        = any
  default     = {}
}

variable "dag_bucket" {
  description = "Bucket your Airflow DAG sync reads; the YAML is written to <dag_prefix>/<source_id>.yaml. Null: output only (dag_yaml)."
  type        = string
  default     = null
}

variable "dag_prefix" {
  description = "Key prefix of the DAG YAML in dag_bucket."
  type        = string
  default     = "dags"
}

variable "airflow" {
  description = "DAG settings: start_date, tags, ingest_needed_callable and ingest_route_callable (dotted paths; ingest_route is the db manual DAG's branch to the windowed backfill), pool (default silver__<source_id>), ingest_timeout_min (how long a state machine ingest is waited for), aws_conn_id (default: the operators' own)."
  type = object({
    start_date             = optional(string, "2026-01-01")
    tags                   = optional(list(string), [])
    ingest_needed_callable = optional(string, "lake_airflow.ingest_needed")
    ingest_route_callable  = optional(string, "lake_airflow.ingest_route")
    pool                   = optional(string)
    ingest_timeout_min     = optional(number, 720)
    aws_conn_id            = optional(string)
  })
  default = {}
}

# --- The function, and what only one kind takes --------------------------------------

variable "function" {
  description = "The bronze function: image_uri (bronze_api image, deploy/docker/Dockerfile.api, for kind api; bronze_db image, Dockerfile.db, linux/amd64, for db), function_name (default bronze-<kind>-<source_id>, underscores as dashes; db's parallel function is <function_name>-parallel), memory_mb (default 1536 for api, size to the largest page; 1024 for db, docs/deployment.md \"Memory sizing\"), timeout_s, ephemeral_storage_mb (/tmp), safety_margin_s (SAFETY_MARGIN_S), log_level (LOG_LEVEL), log_retention_days, max_loop_iterations (split-loading loop cap)."
  type = object({
    image_uri            = string
    function_name        = optional(string)
    memory_mb            = optional(number)
    timeout_s            = optional(number, 900)
    ephemeral_storage_mb = optional(number, 2048)
    safety_margin_s      = optional(number, 120)
    log_level            = optional(string, "INFO")
    log_retention_days   = optional(number, 30)
    max_loop_iterations  = optional(number, 48)
  })
}

variable "api" {
  description = "kind api only (null for db): architecture (arm64 or x86_64; must match the platform the image was built for)."
  type = object({
    architecture = optional(string, "arm64")
  })
  default = null

  validation {
    condition     = var.api == null || var.kind == "api"
    error_message = "api is for kind = \"api\" only: leave it out for kind = \"db\"."
  }
}

variable "db" {
  description = "kind db only, and required for it: vpc_id (a route to the database), subnet_ids (private, with a path to S3 and Secrets Manager: VPC endpoints or NAT), port (default connection.port from the config), cidr_blocks or security_group_id (the database, for the egress rule), https_egress_cidr_blocks (S3, Secrets Manager, CloudWatch), extra_security_group_ids, snapshot_max_concurrency (pages of a paged snapshot in flight), backfill_state_machine (the windowed-backfill state machine on the parallel function, which the manual DAG starts for mode=backfill with windows; docs/db/modes.md), backfill_max_concurrency (windows in flight)."
  type = object({
    vpc_id                   = string
    subnet_ids               = list(string)
    port                     = optional(number)
    cidr_blocks              = optional(list(string), [])
    security_group_id        = optional(string)
    https_egress_cidr_blocks = optional(list(string), ["0.0.0.0/0"])
    extra_security_group_ids = optional(list(string), [])
    snapshot_max_concurrency = optional(number, 4)
    backfill_state_machine   = optional(bool, false)
    backfill_max_concurrency = optional(number, 4)
  })
  default = null

  validation {
    condition     = (var.db != null) == (var.kind == "db")
    error_message = "db (vpc_id, subnet_ids, ...) is required for kind = \"db\" and must be left out for kind = \"api\"."
  }
}

variable "extra_secret_ids" {
  description = "Secrets beyond the {\"secret_id\": ...} references the config holds (directly under client.auth and client.headers for api, under connection for db)."
  type        = list(string)
  default     = []
}

variable "kms_key_arns" {
  description = "Customer managed keys the functions need (lake bucket, secrets)."
  type        = list(string)
  default     = []
}

# --- Roles: brought in (default), or created ---------------------------------------------

variable "create_function_role" {
  description = "Create the function role (db: shared by the main and parallel functions). Default false (roles are owned by the IAM repo): pass existing_function_role_arn instead."
  type        = bool
  default     = false

  validation {
    condition     = var.create_function_role != (var.existing_function_role_arn != null)
    error_message = "Set exactly one of create_function_role = true or existing_function_role_arn."
  }
}

variable "existing_function_role_arn" {
  description = "Existing Lambda execution role (with create_function_role = false). Nothing is attached to it."
  type        = string
  default     = null
}

variable "create_state_machine_role" {
  description = "Create the one role shared by the source's state machines (drain loop; db also paged snapshot and windowed backfill). Default false (roles are owned by the IAM repo): pass existing_state_machine_role_arn instead."
  type        = bool
  default     = false

  validation {
    condition     = var.create_state_machine_role != (var.existing_state_machine_role_arn != null)
    error_message = "Set exactly one of create_state_machine_role = true or existing_state_machine_role_arn."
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
  description = "Tags for every resource."
  type        = map(string)
  default     = {}
}
