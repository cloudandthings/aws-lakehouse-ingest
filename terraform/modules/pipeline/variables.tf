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

variable "config" {
  description = "The bronze config document (decoded JSON): bronze_api's (docs/api/configuration.md) for kind api, bronze_db's (docs/db/configuration.md) for db. bucket_url is always lake.bronze_root (a value in the document is replaced); dataset_name is the source_id (may be left out). Silver reads <bronze_root>/<source_id>/<table>."
  type        = any

  validation {
    condition     = alltrue([for k in local.kind.required_keys : can(var.config[k])]) && length(try(var.config[local.tables_key], [])) > 0
    error_message = "config must have ${join(", ", local.kind.required_keys)} and ${local.tables_key}."
  }

  validation {
    condition     = try(var.config.dataset_name, var.source_id) == var.source_id
    error_message = "config.dataset_name must be the source_id (or left out): silver reads <bronze_root>/<source_id>/<table>."
  }

  validation {
    condition     = alltrue([for t in try(var.config[local.tables_key], []) : can(regex("^[a-z][a-z0-9_]*$", t.name)) && !strcontains(t.name, "__")])
    error_message = "${title(local.noun)} names must match ^[a-z][a-z0-9_]*$ with no '__' (silver table silver.<source_id>__<name>)."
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
  description = "Silver per bronze table: { <name> = { config = <silver config, decoded JSON>, custom = <bool> } }. source_id, table and kind are filled in (if given they must match). custom = true runs the table through custom_job. A table without an entry has no silver."
  type        = any
  default     = {}

  validation {
    condition     = alltrue([for t, s in var.silver : contains(local.table_names, t) && can(s.config.columns)])
    error_message = "silver: every key must be a ${local.noun} name of the config, with a config (columns, key, ...)."
  }

  validation {
    condition = alltrue([
      for t, s in var.silver : try(s.config.source_id, var.source_id) == var.source_id && try(s.config.table, t) == t && try(s.config.kind, var.kind) == var.kind
    ])
    error_message = "silver: a config's source_id, table and kind (if given) must be this source_id, its key and \"${var.kind}\"."
  }

  # Glue arguments are limited to 260 KB in total (docs/silver/design.md S9); keep each config well under.
  validation {
    condition     = alltrue([for s in values(var.silver) : length(base64encode(jsonencode(try(s.config, {})))) <= 100000])
    error_message = "silver: a rendered config exceeds 100000 bytes of base64 (the Glue arguments limit is 260 KB): shorten it."
  }

  validation {
    condition     = var.lake.silver_job_name != null || alltrue([for s in values(var.silver) : try(s.custom, false)])
    error_message = "silver: tables on the shared job need lake.silver_job_name (lake_platform create_silver_job = true)."
  }

  validation {
    condition     = var.custom_job != null || !anytrue([for s in values(var.silver) : try(s.custom, false)])
    error_message = "custom_job is required while a silver table has custom = true."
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
    condition     = var.custom_job == null || var.lake.silver_glue_zip != null
    error_message = "custom_job needs lake.silver_glue_zip (--extra-py-files): turn a lake_platform job on so silver_glue.zip is uploaded."
  }
}

variable "schedules" {
  description = "One scheduled DAG <source_id>__<name> per group: { <name> = { mode (incremental | full), tables, schedule (Airflow cron or preset), timezone (default UTC), loop (default false), page_size (kind db only) } }. loop = true ingests through the drain-loop state machine, page_size through the paged-snapshot state machine, else one Lambda invocation. Typed any so an unknown attribute fails rather than being dropped."
  type        = any
  default     = {}

  # Each group read as main.tf's local.schedules reads it (a validation cannot use that local).
  validation {
    condition     = alltrue([for s in values(var.schedules) : can(keys(s)) && length(setsubtract(keys(s), concat(local.schedule_keys, ["page_size"]))) == 0])
    error_message = "A schedules group's attributes are ${join(", ", local.schedule_keys)}. expression and orchestrator are gone: Airflow is the only scheduler (docs/orchestration/design.md O7)."
  }

  validation {
    condition     = local.kind.paged_snapshot || alltrue([for s in values(var.schedules) : !contains(try(keys(s), []), "page_size")])
    error_message = "page_size (a paged snapshot) is for kind = \"db\" only: an API source has no paged snapshot."
  }

  validation {
    condition     = alltrue([for g in keys(var.schedules) : can(regex("^[a-z][a-z0-9_]*$", g)) && !strcontains(g, "__") && g != "manual"])
    error_message = "Group names (DAG ids <source_id>__<name>) must match ^[a-z][a-z0-9_]*$ with no '__', and not be \"manual\"."
  }

  validation {
    condition     = alltrue([for s in values(var.schedules) : contains(["incremental", "full"], try(tostring(s.mode), "-")) && length(try(tolist(s.tables), [])) > 0])
    error_message = "A group has mode incremental or full and at least one table (backfills run from the manual DAG)."
  }

  validation {
    condition     = alltrue(flatten([for s in values(var.schedules) : [for t in try(tolist(s.tables), []) : contains(local.table_names, t)]]))
    error_message = "A group's tables must be ${local.noun} names of the config."
  }

  validation {
    condition = alltrue(flatten([
      for s in values(var.schedules) : [
        for t in try(tolist(s.tables), []) : contains(local.incremental_tables, t) if try(s.mode, null) == "incremental"
      ]
    ]))
    error_message = "An incremental group may only name ${local.kind.incremental_noun}: a snapshot ${local.noun} runs mode=full only."
  }

  validation {
    condition     = alltrue([for s in values(var.schedules) : !try(tobool(s.loop), false) || try(s.mode, null) == "incremental"])
    error_message = "Only incremental groups may loop."
  }

  validation {
    condition = !local.kind.loop_needs_sorted || alltrue(flatten([
      for s in values(var.schedules) : [
        for r in local.tables : try(r.incremental.sorted_ascending, false) if try(tobool(s.loop), false) && contains(try(tolist(s.tables), []), try(r.name, ""))
      ]
    ]))
    error_message = "loop = true needs every resource of the group to be incremental with sorted_ascending = true: split loading is off otherwise, and one run must finish inside the timeout."
  }

  validation {
    condition = alltrue([
      for s in values(var.schedules) : try(s.page_size, null) == null || (try(s.mode, null) == "full" && length(try(tolist(s.tables), [])) == 1 && !try(tobool(s.loop), false))
    ])
    error_message = "page_size (a paged snapshot) needs mode = full, exactly one table and no loop."
  }

  validation {
    condition     = alltrue([for s in values(var.schedules) : try(s.schedule, null) != null])
    error_message = "Every group needs a schedule (Airflow cron or preset)."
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
