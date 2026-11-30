variable "source_id" {
  description = "Source id: the bronze dataset_name, DAG ids <source_id>__<group>, silver tables silver.<source_id>__<table>. ^[a-z][a-z0-9_]*$ with no '__' (docs/orchestration/design.md O2)."
  type        = string

  validation {
    condition     = can(regex("^[a-z][a-z0-9_]*$", var.source_id)) && !strcontains(var.source_id, "__")
    error_message = "source_id must match ^[a-z][a-z0-9_]*$ with no '__': <source_id>__<table> must split unambiguously."
  }
}

variable "config" {
  description = "The db_bronze config document (decoded JSON, docs/db/configuration.md). bucket_url is always lake.bronze_root (a value in the document is replaced); dataset_name is the source_id (may be left out). Silver reads <bronze_root>/<source_id>/<table>."
  type        = any

  validation {
    condition     = can(var.config.pipeline_name) && can(var.config.connection) && length(try(var.config.tables, [])) > 0
    error_message = "config must have pipeline_name, connection and tables."
  }

  validation {
    condition     = try(var.config.dataset_name, var.source_id) == var.source_id
    error_message = "config.dataset_name must be the source_id (or left out): silver reads <bronze_root>/<source_id>/<table>."
  }

  validation {
    condition = alltrue([
      for t in try(var.config.tables, []) : can(regex("^[a-z][a-z0-9_]*$", t.name)) && !strcontains(t.name, "__")
    ])
    error_message = "Table names must match ^[a-z][a-z0-9_]*$ with no '__' (silver table silver.<source_id>__<name>)."
  }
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
    spark_conf                  = string
    glue_security_configuration = optional(string)
  })
}

variable "silver" {
  description = "Silver per bronze table: { <table name> = { config = <silver config, decoded JSON>, custom = <bool> } }. source_id, table and kind are filled in (if given they must match). custom = true runs the table through custom_job. A table without an entry has no silver."
  type        = any
  default     = {}

  validation {
    condition     = alltrue([for t, s in var.silver : contains([for x in var.config.tables : x.name], t) && can(s.config.columns)])
    error_message = "silver: every key must be a table name of the config, with a config (columns, key, ...)."
  }

  validation {
    condition = alltrue([
      for t, s in var.silver : try(s.config.source_id, var.source_id) == var.source_id && try(s.config.table, t) == t && try(s.config.kind, "db") == "db"
    ])
    error_message = "silver: a config's source_id, table and kind (if given) must be this source_id, its key and \"db\"."
  }

  # Glue arguments are limited to 260 KB in total (docs/silver/design.md S9); keep each config well under.
  validation {
    condition     = alltrue([for t, s in var.silver : length(base64encode(jsonencode(s.config))) <= 100000])
    error_message = "silver: a rendered config exceeds 100000 bytes of base64 (the Glue arguments limit is 260 KB): shorten it."
  }

  validation {
    condition     = var.lake.silver_job_name != null || alltrue([for s in values(var.silver) : try(s.custom, false)])
    error_message = "silver: tables on the shared job need lake.silver_job_name (lake_platform create_silver_job = true)."
  }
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
    condition     = var.custom_job != null || !anytrue([for s in values(var.silver) : try(s.custom, false)])
    error_message = "custom_job is required while a silver table has custom = true."
  }

  validation {
    condition     = var.custom_job == null || var.lake.silver_glue_zip != null
    error_message = "custom_job needs lake.silver_glue_zip (--extra-py-files): turn a lake_platform job on so silver_glue.zip is uploaded."
  }
}

variable "schedules" {
  description = "One scheduled DAG <source_id>__<name> per group: { <name> = { mode (incremental | full), tables, schedule (Airflow cron or preset), timezone, loop, page_size, expression (EventBridge, orchestrator = aws only) } }. loop = true ingests through the drain-loop state machine; page_size (mode full, one table) through the paged-snapshot state machine."
  type = map(object({
    mode       = string
    tables     = list(string)
    schedule   = optional(string)
    timezone   = optional(string, "UTC")
    loop       = optional(bool, false)
    page_size  = optional(number)
    expression = optional(string)
  }))
  default = {}

  validation {
    condition     = alltrue([for g in keys(var.schedules) : can(regex("^[a-z][a-z0-9_]*$", g)) && !strcontains(g, "__") && g != "manual"])
    error_message = "Group names (DAG ids <source_id>__<name>) must match ^[a-z][a-z0-9_]*$ with no '__', and not be \"manual\"."
  }

  validation {
    condition     = alltrue([for s in values(var.schedules) : contains(["incremental", "full"], s.mode) && length(s.tables) > 0])
    error_message = "A group has mode incremental or full and at least one table (backfills run from the manual DAG)."
  }

  validation {
    condition     = alltrue(flatten([for s in values(var.schedules) : [for t in s.tables : contains([for x in var.config.tables : x.name], t)]]))
    error_message = "A group's tables must be table names of the config."
  }

  validation {
    condition = alltrue(flatten([
      for s in values(var.schedules) : [
        for t in var.config.tables : try(t.cursor, null) != null if s.mode == "incremental" && contains(s.tables, t.name)
      ]
    ]))
    error_message = "An incremental group may only name tables with a cursor: a snapshot table runs mode=full only."
  }

  validation {
    condition     = alltrue([for s in values(var.schedules) : !s.loop || s.mode == "incremental"])
    error_message = "Only incremental groups may loop."
  }

  validation {
    condition     = alltrue([for s in values(var.schedules) : s.page_size == null || (s.mode == "full" && length(s.tables) == 1 && !s.loop && var.orchestrator == "airflow")])
    error_message = "page_size (a paged snapshot) needs mode = full, exactly one table, no loop and orchestrator = airflow."
  }

  validation {
    condition = alltrue([
      for s in values(var.schedules) : var.orchestrator == "aws" ? s.expression != null : s.schedule != null
    ])
    error_message = "Every group needs a schedule (Airflow cron or preset) with orchestrator = airflow, an expression (EventBridge) with orchestrator = aws."
  }
}

variable "orchestrator" {
  description = "airflow (default): DAGs, no EventBridge schedules. aws: EventBridge schedules from each group's expression, ingestion only, no DAGs (docs/orchestration/design.md O7)."
  type        = string
  default     = "airflow"

  validation {
    condition     = contains(["airflow", "aws"], var.orchestrator)
    error_message = "orchestrator must be airflow or aws."
  }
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
  description = "DAG settings: start_date, tags, ingest_needed_callable and ingest_route_callable (dotted paths), pool (default silver__<source_id>), ingest_timeout_min (how long a state machine ingest is waited for), aws_conn_id (default: the operators' own)."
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

# --- The function (db_bronze_source) ---------------------------------------------------

variable "function_name" {
  description = "Lambda function name. Default: db-bronze-<source_id>, underscores as dashes. The parallel function (paged snapshots, windowed backfills) is <function_name>-parallel."
  type        = string
  default     = null
}

variable "image_uri" {
  description = "db_bronze image in ECR (deploy/docker/Dockerfile.db, linux/amd64)."
  type        = string
}

variable "memory_mb" {
  description = "Function memory (docs/deployment.md \"Memory sizing\")."
  type        = number
  default     = 1024
}

variable "ephemeral_storage_mb" {
  description = "/tmp size."
  type        = number
  default     = 2048
}

variable "timeout_s" {
  description = "Function timeout."
  type        = number
  default     = 900
}

variable "safety_margin_s" {
  description = "SAFETY_MARGIN_S."
  type        = number
  default     = 120
}

variable "log_level" {
  description = "LOG_LEVEL."
  type        = string
  default     = "INFO"
}

variable "log_retention_days" {
  description = "CloudWatch log retention."
  type        = number
  default     = 30
}

variable "vpc_id" {
  description = "VPC with a route to the database."
  type        = string
}

variable "subnet_ids" {
  description = "Private subnets for the functions, with a path to S3 and Secrets Manager (VPC endpoints or NAT)."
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
  description = "The database's security group, for the egress rule."
  type        = string
  default     = null
}

variable "https_egress_cidr_blocks" {
  description = "HTTPS egress for S3, Secrets Manager and CloudWatch."
  type        = list(string)
  default     = ["0.0.0.0/0"]
}

variable "extra_security_group_ids" {
  description = "Further security groups for the functions."
  type        = list(string)
  default     = []
}

variable "extra_secret_ids" {
  description = "Secrets beyond the {\"secret_id\": ...} references found directly under connection."
  type        = list(string)
  default     = []
}

variable "kms_key_arns" {
  description = "Customer managed keys the functions need (lake bucket, secrets)."
  type        = list(string)
  default     = []
}

variable "max_loop_iterations" {
  description = "Split-loading loop cap."
  type        = number
  default     = 48
}

variable "snapshot_max_concurrency" {
  description = "Pages of a paged snapshot in flight at once (bounds the load on the database)."
  type        = number
  default     = 4
}

variable "backfill_state_machine" {
  description = "Create the windowed-backfill state machine on the parallel function (plan -> Map over windows; docs/db/modes.md). The manual DAG starts it for mode=backfill with windows (one table), then runs silver; it can also be started by hand."
  type        = bool
  default     = false
}

variable "backfill_max_concurrency" {
  description = "Backfill windows in flight at once."
  type        = number
  default     = 4
}

variable "create_function_role" {
  description = "Create the functions' roles. False: set existing_function_role_arn (used by both functions)."
  type        = bool
  default     = true
}

variable "existing_function_role_arn" {
  description = "Existing Lambda execution role (with create_function_role = false). Nothing is attached to it."
  type        = string
  default     = null
}

variable "create_state_machine_role" {
  description = "Create the roles of the state machines. False: set existing_state_machine_role_arn."
  type        = bool
  default     = true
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
