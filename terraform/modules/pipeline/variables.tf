variable "data_source" {
  description = "The data_source module this pipeline belongs to (pass the module: data_source = module.<source_id>): its source_id, kind, lake, connection, shared function, drain loop, ingest pool and the defaults of its pipelines. Not with keys_of, which takes its target's."
  type = object({
    source_id          = string
    kind               = string
    source_system_name = string
    lake               = any
    client             = optional(any)
    connection         = optional(any)
    function           = optional(any)
    parallel_function  = optional(any)
    drain_loop         = optional(any)
    # db: the paged-snapshot and windowed-backfill state machines (null: not built).
    snapshot_state_machine = optional(any)
    backfill_state_machine = optional(any)
    pool                   = optional(any)
    dag_bucket             = optional(string)
    dag_prefix             = optional(string, "dags")
    airflow                = optional(any, {})
    alarm_actions          = optional(list(string), [])
    tags                   = optional(map(string), {})
  })
  default = null

  validation {
    condition     = var.keys_of == null ? var.data_source != null : var.data_source == null
    error_message = "A pipeline needs a data_source, except a keys pipeline (keys_of), which takes its target's and rejects data_source."
  }
}

variable "keys_of" {
  description = "Makes this a keys pipeline (docs/silver/design.md S13): the pipeline module whose hard deletes it finds, keys_of = module.<pipeline>. Its bronze is a full landing of only the target's key columns, with the target's table, schema, where, backend and primary_key, on the target's data source; its silver tombstones the keys that are live in the target and missing from the snapshot, in the target's table, with the target's key cleaning and snapshot_guard; its silver task runs in the target's silver pool. The target must be a standard db ingestion (no query, no integer cursor) with shared-job silver in write mode scd2. data_source, bronze and silver are derived: reject them. Schedules run mode = full only. Typed any: the module's outputs."
  type        = any
  default     = null

  validation {
    condition     = var.keys_of == null || can(var.keys_of.keys_target.name)
    error_message = "keys_of is another pipeline module: keys_of = module.<pipeline>."
  }

  validation {
    condition     = var.keys_of == null || try(var.keys_of.keys_target.data_source.kind, null) == "db"
    error_message = "keys_of: the target is not a db ingestion. A keys pipeline reads a relational table's keys; an api source has no keys snapshot."
  }

  validation {
    condition     = var.keys_of == null || try(var.keys_of.keys_target.bronze, null) != null
    error_message = "keys_of: the target is not a standard ingestion (it uses bronze.custom). A keys pipeline derives its bronze from the target's bronze.standard."
  }

  validation {
    condition     = var.keys_of == null || try(var.keys_of.keys_target.bronze.query, null) == null
    error_message = "keys_of: the target ingests a query. A keys pipeline derives its bronze from the target's table and schema, so the target must name a table, not a query."
  }

  validation {
    condition     = var.keys_of == null || try(var.keys_of.keys_target.silver_table, null) != null
    error_message = "keys_of: the target has no silver. A keys pipeline tombstones keys in the target's silver table."
  }

  validation {
    condition     = var.keys_of == null || !try(var.keys_of.keys_target.custom_silver, false)
    error_message = "keys_of: the target has custom silver (silver.custom). A keys pipeline derives its silver from the target's silver.config, so the target must use the shared silver job."
  }

  validation {
    condition     = var.keys_of == null || try(var.keys_of.keys_target.silver_config.deletes_of, null) == null
    error_message = "keys_of: the target is itself a keys pipeline. Name the pipeline whose rows are deleted."
  }

  validation {
    condition     = var.keys_of == null || try(var.keys_of.keys_target.silver_config.write_mode, "scd2") == "scd2"
    error_message = "keys_of: the target's silver write_mode is not scd2. Only an scd2 table has tombstones (_is_deleted)."
  }

  validation {
    condition     = var.keys_of == null || try(var.keys_of.keys_target.bronze.cursor.type, "timestamp") != "integer"
    error_message = "keys_of: the target has an integer cursor. A tombstone dated by real time would sort after every version dated from an integer cursor (docs/open-items.md), so a recreated key would stay deleted."
  }
}

variable "name" {
  description = "The table: the bronze folder <source_id>/<name>/, the dlt pipeline name <source_id>__<name>, the silver table silver.<source_id>__<name>. ^[a-z][a-z0-9_]*$ with no '__'."
  type        = string

  validation {
    condition     = can(regex("^[a-z][a-z0-9_]*$", var.name)) && !strcontains(var.name, "__")
    error_message = "name must match ^[a-z][a-z0-9_]*$ with no '__': <source_id>__<name> must split unambiguously."
  }
}

variable "bronze" {
  description = "How the table is ingested, exactly one of: standard (the data source's shared function: one entry of the bronze config's resources (api, docs/api/configuration.md) or tables (db), without name, which is the pipeline's, or pipeline_name, which is always <source_id>__<name>), or custom (your own ingestion, docs/bronze-contract.md \"Custom ingestion\": exactly one of { function_arn, timeout_s, config }, a Lambda function the DAG invokes with the standard event plus table and bronze_root and waits timeout_s plus a minute for, or { package, timeout_s, config }, the same function deployed by the pipeline as ingest-<source_id>-<name> from a zip: package = { zip_path, zip_sha256, handler, runtime, role_arn, memory_mb (default 512), architecture (default arm64), environment, vpc }, nothing attached to role_arn and its policy output as custom_ingest_role_policy_json, or { state_machine_arn, timeout_min, config }, a Step Functions state machine the DAG starts with that event as its execution input and waits timeout_min for, deferred, a succeeded execution being a finished ingestion; config passed through verbatim with secret references unresolved; no page_size or windows, and no loop beside a state machine). Typed any so an unknown attribute fails rather than being dropped."
  type        = any
  default     = null

  validation {
    condition     = var.bronze == null || (can(keys(var.bronze)) && length(setsubtract(try(keys(var.bronze), []), ["standard", "custom"])) == 0)
    error_message = "bronze's keys are standard and custom."
  }

  validation {
    condition     = var.keys_of == null ? try(length([for k, v in var.bronze : k if v != null]) == 1, false) : var.bronze == null
    error_message = "bronze must set exactly one of standard or custom, except on a keys pipeline (keys_of), whose bronze is derived from its target's and which rejects bronze."
  }

  validation {
    condition = try(var.bronze.custom, null) == null || (
      can(keys(var.bronze.custom))
      && length(setsubtract(try(keys(var.bronze.custom), []), ["function_arn", "package", "timeout_s", "state_machine_arn", "timeout_min", "config"])) == 0
    )
    error_message = "bronze.custom's attributes are function_arn or package, and timeout_s (your Lambda function), or state_machine_arn and timeout_min (your state machine), and config."
  }

  validation {
    condition = try(var.bronze.custom, null) == null || (
      length([for k in ["function_arn", "package", "state_machine_arn"] : k if try(var.bronze.custom[k], null) != null]) == 1
    )
    error_message = "bronze.custom takes exactly one of function_arn (your deployed Lambda function), package (a zip the pipeline deploys) or state_machine_arn, with timeout_s (function_arn, package) or timeout_min (state_machine_arn)."
  }

  validation {
    condition = try(var.bronze.custom.function_arn, null) == null || (
      can(regex("^arn:aws[a-z-]*:lambda:[a-z0-9-]+:[0-9]{12}:function:[A-Za-z0-9_-]{1,64}(:[A-Za-z0-9_$-]+)?$", var.bronze.custom.function_arn))
      && try(var.bronze.custom.timeout_min, null) == null
    )
    error_message = "bronze.custom.function_arn is the ARN of your Lambda function (arn:aws:lambda:<region>:<account>:function:<name>[:<alias or version>]), with timeout_s, not timeout_min."
  }

  validation {
    condition     = try(var.bronze.custom.state_machine_arn, null) != null || try(var.bronze.custom, null) == null || try(var.bronze.custom.timeout_min, null) == null
    error_message = "bronze.custom with function_arn or package takes timeout_s, not timeout_min."
  }

  validation {
    condition     = try(var.bronze.custom.state_machine_arn, null) != null || try(var.bronze.custom, null) == null || try(var.bronze.custom.timeout_s >= 1 && var.bronze.custom.timeout_s <= 900 && floor(var.bronze.custom.timeout_s) == var.bronze.custom.timeout_s, false)
    error_message = "bronze.custom with function_arn or package needs timeout_s, your function's timeout in whole seconds (1 to 900): the DAG waits that long, plus a minute, for the invocation."
  }

  validation {
    condition = try(var.bronze.custom.package, null) == null || (
      can(keys(var.bronze.custom.package))
      && length(setsubtract(try(keys(var.bronze.custom.package), []), ["zip_path", "zip_sha256", "handler", "runtime", "role_arn", "memory_mb", "architecture", "environment", "vpc"])) == 0
    )
    error_message = "bronze.custom.package's attributes are zip_path, zip_sha256, handler, runtime, role_arn, memory_mb, architecture, environment and vpc."
  }

  validation {
    condition = try(var.bronze.custom.package, null) == null || alltrue([
      for k in ["zip_path", "zip_sha256", "handler", "runtime", "role_arn"] : try(tostring(var.bronze.custom.package[k]) != "", false)
    ])
    error_message = "bronze.custom.package needs zip_path, zip_sha256 (filebase64sha256 of the zip), handler, runtime and role_arn."
  }

  validation {
    condition     = try(var.bronze.custom.package, null) == null || can(regex("^arn:aws[a-z-]*:iam::[0-9]{12}:role/.+$", var.bronze.custom.package.role_arn))
    error_message = "bronze.custom.package.role_arn is the ARN of an existing Lambda execution role: nothing is attached to it, the custom_ingest_role_policy_json output is what it needs."
  }

  validation {
    condition     = try(var.bronze.custom.package, null) == null || contains(["arm64", "x86_64"], try(coalesce(var.bronze.custom.package.architecture, "arm64"), "arm64"))
    error_message = "bronze.custom.package.architecture is arm64 (default) or x86_64."
  }

  validation {
    condition     = try(var.bronze.custom.package, null) == null || try(var.bronze.custom.package.vpc, null) == null || try(length(setsubtract(keys(var.bronze.custom.package.vpc), ["subnet_ids", "security_group_ids"])) == 0 && var.bronze.custom.package.vpc.subnet_ids != null && var.bronze.custom.package.vpc.security_group_ids != null, false)
    error_message = "bronze.custom.package.vpc is { subnet_ids, security_group_ids }."
  }

  validation {
    condition = try(var.bronze.custom.state_machine_arn, null) == null || (
      can(regex("^arn:aws[a-z-]*:states:[a-z0-9-]+:[0-9]{12}:stateMachine:[A-Za-z0-9_-]{1,80}$", var.bronze.custom.state_machine_arn))
      && try(var.bronze.custom.timeout_s, null) == null
    )
    error_message = "bronze.custom.state_machine_arn is the ARN of your Step Functions state machine (arn:aws:states:<region>:<account>:stateMachine:<name>), with timeout_min, not timeout_s."
  }

  validation {
    condition     = try(var.bronze.custom.state_machine_arn, null) == null || try(var.bronze.custom.timeout_min >= 1 && var.bronze.custom.timeout_min <= 1440 && floor(var.bronze.custom.timeout_min) == var.bronze.custom.timeout_min, false)
    error_message = "bronze.custom with state_machine_arn needs timeout_min, how long the DAG waits for the execution, in whole minutes (1 to 1440)."
  }

  validation {
    condition     = try(var.bronze.standard, null) == null || try(var.data_source.client, null) != null || try(var.data_source.connection, null) != null
    error_message = "bronze.standard runs on the data source's shared function: the data source needs a connection (client for api, connection for db). Without one, only custom ingestion may use it."
  }

  validation {
    condition     = try(var.bronze.standard, null) == null || try(length(setintersection(keys(var.bronze.standard), ["name", "pipeline_name"])) == 0, false)
    error_message = "bronze.standard is one resource/table entry without name (the pipeline's name is the table) or pipeline_name (always <source_id>__<name>, never configurable: an override would let two pipelines share dlt state)."
  }
}

variable "silver" {
  description = "The table's silver, or null (bronze only): exactly one of config (the silver config document, docs/silver/configuration.md; runs on the lake's shared silver job; source_id, table and kind are filled in, and if given must match) or custom ({ script, arguments, role_arn, max_retries, config, glue_version, worker_type, number_of_workers, timeout_min, connections, max_concurrency }: the pipeline's own Glue job silver-<source_id>-<name> running your script, docs/silver/design.md S1; arguments are extra Glue job arguments, role_arn defaults to the lake's Glue role, config is any object the script gets base64 in --pipeline_config; glue_version, worker_type, number_of_workers and connections default to the lake's Glue job defaults, timeout_min to 60 (whole minutes, 1 to 2880: the DAG waits that long for the run), max_concurrency (concurrent runs the job allows) to 2; a --extra-py-files in arguments is appended after silver_glue.zip, comma-separated). Typed any so an unknown attribute fails rather than being dropped."
  type        = any
  default     = null

  validation {
    condition     = var.keys_of == null || var.silver == null
    error_message = "A keys pipeline (keys_of) derives its silver from its target's: remove silver."
  }

  validation {
    condition     = var.silver == null || (can(keys(var.silver)) && length(setsubtract(try(keys(var.silver), []), ["config", "custom"])) == 0)
    error_message = "silver's keys are config and custom."
  }

  validation {
    condition     = var.silver == null || try(length([for k, v in var.silver : k if v != null]) == 1, false)
    error_message = "silver must set exactly one of config or custom (or be null: no silver)."
  }

  validation {
    condition = try(var.silver.custom, null) == null || (
      can(keys(var.silver.custom))
      && length(setsubtract(try(keys(var.silver.custom), []), ["script", "arguments", "role_arn", "max_retries", "config", "glue_version", "worker_type", "number_of_workers", "timeout_min", "connections", "max_concurrency"])) == 0
    )
    error_message = "silver.custom's attributes are script, arguments, role_arn, max_retries, config, glue_version, worker_type, number_of_workers, timeout_min, connections and max_concurrency."
  }

  validation {
    condition     = try(var.silver.custom, null) == null || try(tostring(var.silver.custom.script) != "", false)
    error_message = "silver.custom needs a script: the path of the Glue job's entry script."
  }

  validation {
    condition     = try(var.silver.config, null) == null || can(var.silver.config.columns)
    error_message = "silver.config is a silver config document: columns, key, ... (docs/silver/configuration.md)."
  }

  validation {
    condition = try(var.silver.config, null) == null || (
      try(var.silver.config.source_id, var.data_source.source_id) == var.data_source.source_id
      && try(var.silver.config.table, var.name) == var.name
      && try(var.silver.config.kind, var.data_source.kind) == var.data_source.kind
    )
    error_message = "silver.config's source_id, table and kind (if given) must be the data source's source_id, the pipeline's name and the data source's kind."
  }

  # Glue arguments are limited to 260 KB in total (docs/silver/design.md S9); keep the config well under.
  validation {
    condition     = try(var.silver.config, null) == null || length(base64encode(jsonencode(var.silver.config))) <= 100000
    error_message = "silver.config rendered exceeds 100000 bytes of base64 (the Glue arguments limit is 260 KB): shorten it."
  }

  # The DAG task waits the run's whole timeout (docs/orchestration/design.md O17); Glue's own
  # default and maximum is 2880 minutes (48 hours).
  validation {
    condition     = try(var.silver.custom.timeout_min, null) == null || try(var.silver.custom.timeout_min >= 1 && var.silver.custom.timeout_min <= 2880 && floor(var.silver.custom.timeout_min) == var.silver.custom.timeout_min, false)
    error_message = "silver.custom.timeout_min is whole minutes, 1 to 2880 (48 hours): the silver task waits that long for the run."
  }

  validation {
    condition     = try(var.silver.config.glue.timeout_min, null) == null || try(var.silver.config.glue.timeout_min >= 1 && var.silver.config.glue.timeout_min <= 2880 && floor(var.silver.config.glue.timeout_min) == var.silver.config.glue.timeout_min, false)
    error_message = "silver.config.glue.timeout_min is whole minutes, 1 to 2880 (48 hours): the silver task waits that long for the run."
  }

  validation {
    condition     = try(var.silver.config, null) == null || try(var.data_source.lake.silver_job_name, null) != null
    error_message = "silver.config runs on the lake's shared silver job: it needs lake.silver_job_name (lakehouse_platform create_silver_job = true)."
  }
}

variable "schedule" {
  description = "When the main DAG runs, or null (manual runs only): { cron (Airflow cron or preset), timezone (default UTC), mode (incremental | full; backfills are manual runs), loop (incremental only: ingest through the shared drain loop; api needs incremental.sorted_ascending), page_size (kind db only: a paged snapshot) }. Typed any so an unknown attribute fails rather than being dropped."
  type        = any
  default     = null

  validation {
    condition     = var.schedule == null || try(length(setsubtract(keys(var.schedule), ["cron", "timezone", "mode", "loop", "page_size"])) == 0, false)
    error_message = "schedule's attributes are cron, timezone, mode, loop and page_size."
  }

  validation {
    condition     = var.schedule == null || try(tostring(var.schedule.cron) != "", false)
    error_message = "schedule needs a cron (Airflow cron or preset); null schedule for a manual-only pipeline."
  }

  validation {
    condition     = var.schedule == null || contains(["incremental", "full"], try(tostring(var.schedule.mode), "-"))
    error_message = "schedule.mode must be incremental or full (a backfill is a manual run of the main DAG)."
  }

  validation {
    condition     = var.schedule == null || !try(tobool(var.schedule.loop), false) || try(var.schedule.mode, null) == "incremental"
    error_message = "Only an incremental schedule may loop."
  }

  # api: a resource with `incremental`; db: a table with a `cursor`. Everything else is a snapshot.
  validation {
    condition = var.schedule == null || try(var.schedule.mode, null) != "incremental" || try(var.bronze.standard, null) == null || (
      try(var.bronze.standard[var.data_source.kind == "db" ? "cursor" : "incremental"], null) != null
    )
    error_message = "An incremental schedule needs an incremental entry in bronze.standard (api: incremental; db: cursor): a snapshot runs mode = full only."
  }

  validation {
    condition = var.schedule == null || !try(tobool(var.schedule.loop), false) || try(var.bronze.standard, null) == null || var.data_source.kind != "api" || (
      try(tobool(var.bronze.standard.incremental.sorted_ascending), false)
    )
    error_message = "loop = true needs bronze.standard.incremental.sorted_ascending = true: split loading is off otherwise, and one run must finish inside the timeout."
  }

  validation {
    condition     = var.schedule == null || try(var.schedule.page_size, null) == null || try(var.data_source.kind, "db") == "db"
    error_message = "schedule.page_size (a paged snapshot) is for kind = \"db\" only."
  }

  validation {
    condition     = var.schedule == null || try(var.schedule.page_size, null) == null || try(var.bronze.custom, null) == null
    error_message = "schedule.page_size is for standard ingestion only: the paged-snapshot state machine runs the data source's shared function, not bronze.custom's."
  }

  validation {
    condition     = var.schedule == null || !try(tobool(var.schedule.loop), false) || try(var.bronze.custom, null) == null || (try(var.bronze.custom.state_machine_arn, null) == null && try(var.data_source.drain_loop, null) != null)
    error_message = "loop = true on custom ingestion runs the data source's shared drain loop, which only a data source with a connection has, and not beside state_machine_arn: draining is your state machine's job."
  }

  validation {
    condition     = var.schedule == null || try(var.schedule.page_size, null) == null || try(var.data_source.kind, "api") != "db" || try(var.data_source.snapshot_state_machine, null) != null
    error_message = "schedule.page_size starts the data source's paged-snapshot state machine: the data source needs snapshot_state_machine."
  }

  validation {
    condition     = var.schedule == null || try(var.schedule.page_size, null) == null || try(var.schedule.mode, null) == "full"
    error_message = "schedule.page_size (a paged snapshot) needs mode = \"full\"."
  }

  validation {
    condition     = var.schedule == null || try(var.schedule.page_size, null) == null || try(var.schedule.page_size >= 1 && floor(var.schedule.page_size) == var.schedule.page_size, false)
    error_message = "schedule.page_size (rows per page) must be a whole number >= 1."
  }

  validation {
    condition     = var.keys_of == null || var.schedule == null || (try(var.schedule.mode, null) == "full" && try(var.schedule.page_size, null) == null && !try(tobool(var.schedule.loop), false))
    error_message = "A keys pipeline's schedule runs mode = \"full\" only: a keys snapshot is one full landing, with no page_size, windows or loop."
  }
}

variable "extra_schedules" {
  description = "More schedules for the same table, e.g. incremental every 15 minutes plus a weekly full reload: { <key> = { cron, timezone (default UTC), mode (incremental | full), loop, page_size (kind db only) } }. Each renders a trigger DAG <source_id>__<name>__<key> that starts the main DAG with conf { mode, loop, page_size } (loop when anything loops, page_size when set); the main DAG's max_active_runs = 1 queues a triggered run behind an active one, so the table never ingests twice at once. The key makes part of a DAG id: letters, digits, dashes and single underscores. Typed any so an unknown attribute fails rather than being dropped."
  type        = any
  default     = {}
  nullable    = false

  validation {
    condition     = alltrue([for k, v in var.extra_schedules : try(length(setsubtract(keys(v), ["cron", "timezone", "mode", "loop", "page_size"])) == 0, false)])
    error_message = "extra_schedules entries' attributes are cron, timezone, mode, loop and page_size."
  }

  validation {
    condition     = alltrue([for k, v in var.extra_schedules : can(regex("^[A-Za-z0-9]+([_-][A-Za-z0-9]+)*$", k)) && !strcontains(k, "__")])
    error_message = "An extra_schedules key becomes part of the DAG id <source_id>__<name>__<key>: letters, digits, dashes and single underscores only."
  }

  validation {
    condition     = alltrue([for k, v in var.extra_schedules : try(tostring(v.cron) != "", false)])
    error_message = "Every extra_schedules entry needs a cron (Airflow cron or preset)."
  }

  validation {
    condition     = alltrue([for k, v in var.extra_schedules : contains(["incremental", "full"], try(tostring(v.mode), "-"))])
    error_message = "extra_schedules mode must be incremental or full (a backfill is a manual run of the main DAG)."
  }

  validation {
    condition     = alltrue([for k, v in var.extra_schedules : !try(tobool(v.loop), false) || try(v.mode, null) == "incremental"])
    error_message = "Only an incremental extra schedule may loop."
  }

  validation {
    condition = alltrue([for k, v in var.extra_schedules : try(v.mode, null) != "incremental" || try(var.bronze.standard, null) == null || (
      try(var.bronze.standard[var.data_source.kind == "db" ? "cursor" : "incremental"], null) != null
    )])
    error_message = "An incremental extra schedule needs an incremental entry in bronze.standard (api: incremental; db: cursor): a snapshot runs mode = full only."
  }

  validation {
    condition = alltrue([for k, v in var.extra_schedules : !try(tobool(v.loop), false) || try(var.bronze.standard, null) == null || var.data_source.kind != "api" || (
      try(tobool(var.bronze.standard.incremental.sorted_ascending), false)
    )])
    error_message = "loop = true needs bronze.standard.incremental.sorted_ascending = true: split loading is off otherwise, and one run must finish inside the timeout."
  }

  validation {
    condition     = alltrue([for k, v in var.extra_schedules : try(v.page_size, null) == null || try(var.data_source.kind, "db") == "db"])
    error_message = "extra_schedules page_size (a paged snapshot) is for kind = \"db\" only."
  }

  validation {
    condition     = alltrue([for k, v in var.extra_schedules : try(v.page_size, null) == null || try(var.bronze.custom, null) == null])
    error_message = "extra_schedules page_size is for standard ingestion only: the paged-snapshot state machine runs the data source's shared function, not bronze.custom's."
  }

  validation {
    condition     = alltrue([for k, v in var.extra_schedules : !try(tobool(v.loop), false) || try(var.bronze.custom, null) == null || (try(var.bronze.custom.state_machine_arn, null) == null && try(var.data_source.drain_loop, null) != null)])
    error_message = "loop = true on custom ingestion runs the data source's shared drain loop, which only a data source with a connection has, and not beside state_machine_arn: draining is your state machine's job."
  }

  validation {
    condition     = alltrue([for k, v in var.extra_schedules : try(v.page_size, null) == null || try(var.data_source.kind, "api") != "db" || try(var.data_source.snapshot_state_machine, null) != null])
    error_message = "extra_schedules page_size starts the data source's paged-snapshot state machine: the data source needs snapshot_state_machine."
  }

  validation {
    condition     = alltrue([for k, v in var.extra_schedules : try(v.page_size, null) == null || try(v.mode, null) == "full"])
    error_message = "extra_schedules page_size (a paged snapshot) needs mode = \"full\"."
  }

  validation {
    condition     = alltrue([for k, v in var.extra_schedules : try(v.page_size, null) == null || try(v.page_size >= 1 && floor(v.page_size) == v.page_size, false)])
    error_message = "extra_schedules page_size (rows per page) must be a whole number >= 1."
  }

  validation {
    condition     = var.keys_of == null || alltrue([for k, v in var.extra_schedules : try(v.mode, null) == "full" && try(v.page_size, null) == null && !try(tobool(v.loop), false)])
    error_message = "A keys pipeline's extra_schedules run mode = \"full\" only: a keys snapshot is one full landing, with no page_size, windows or loop."
  }
}

variable "dag" {
  description = "The pipeline's main DAG, or null (the generated dag-factory YAML): { custom = \"<path to a .py file>\" } uploads your own DAG file as <dag_prefix>/<source_id>__<name>.py instead, with the spec <source_id>__<name>.json beside it (docs/orchestration/airflow.md \"A custom DAG\"). Its DAG id must be <source_id>__<name> (tf:configs checks it); lake_airflow.pipeline_tasks(dag, spec_path) rebuilds the standard tasks in it. No extra_schedules beside it: their trigger DAGs live in the YAML it replaces. Typed any so an unknown attribute fails rather than being dropped."
  type        = any
  default     = null

  validation {
    condition     = var.dag == null || try(length(setsubtract(keys(var.dag), ["custom"])) == 0, false)
    error_message = "dag's only attribute is custom: the path of your DAG's .py file."
  }

  validation {
    condition     = var.dag == null || try(endswith(tostring(var.dag.custom), ".py") && fileexists(var.dag.custom), false)
    error_message = "dag.custom must be the path of an existing .py file (your DAG; path.module-relative paths are safest)."
  }

  validation {
    condition     = var.dag == null || length(var.extra_schedules) == 0
    error_message = "dag.custom replaces the generated YAML, which is where extra_schedules' trigger DAGs live: drop extra_schedules (the custom DAG's file holds one DAG, <source_id>__<name>)."
  }
}

# --- Overrides of the data source's delivery and Airflow defaults ------------------------

variable "dag_bucket" {
  description = "Bucket your Airflow DAG sync reads. Default (null): the data source's."
  type        = string
  default     = null
}

variable "dag_prefix" {
  description = "Key prefix of the pipeline's DAG file in dag_bucket. Default (null): the data source's."
  type        = string
  default     = null
}

variable "airflow" {
  description = "Overrides of the data source's DAG settings (see its airflow variable): each attribute given replaces the data source's; tags merge (the data source's, then these)."
  type = object({
    start_date             = optional(string)
    tags                   = optional(list(string), [])
    ingest_needed_callable = optional(string)
    ingest_route_callable  = optional(string)
    ingest_timeout_min     = optional(number)
    aws_conn_id            = optional(string)
  })
  default  = {}
  nullable = false
}

variable "tags" {
  description = "Tags for the pipeline's resources, merged over the data source's."
  type        = map(string)
  default     = {}
}
