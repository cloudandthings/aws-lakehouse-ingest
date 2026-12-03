# One pipeline (docs/orchestration/design.md O1, O8): a source's bronze function(s), each
# table's silver config and its Airflow DAGs, from one module block. kind picks the bronze
# component: _internal/bronze_api (a REST API) or _internal/bronze_db (a database: the main
# function, and a parallel one for paged snapshots and windowed backfills when needed). Every
# rule on the inputs is a variable validation (variables.tf), so a wrong input fails there alone:
# nothing that reads it is evaluated.
# This module is wiring only: what it builds lives in the _internal/ components.

# The two kinds differ in the config's table list (api: `resources`, an incremental resource has
# `incremental`; db: `tables`, an incremental table has a `cursor`), in what a loop needs (api:
# sorted resources) and in page_size (db only: a paged snapshot). local.kinds holds every such
# difference: ask the entry (local.kind) rather than compare kind names. What still compares
# names: the variable validations of api and db (a validation is about the variable it guards)
# and the count on each bronze component (the dispatch itself).

locals {
  kinds = {
    # tables_key: the config's table list; incremental_key: the key that makes an entry
    # incremental; required_keys: the config's required keys besides tables_key; memory_mb:
    # the function's default; loop_needs_sorted: split loading applies only when every entry
    # of the run is sorted (docs/api/runs.md); paged_snapshot: page_size, a paged snapshot on
    # the parallel function.
    api = {
      tables_key        = "resources"
      noun              = "resource"
      incremental_key   = "incremental"
      incremental_noun  = "incremental resources"
      required_keys     = ["pipeline_name"]
      memory_mb         = 1536
      loop_needs_sorted = true
      paged_snapshot    = false
    }
    db = {
      tables_key        = "tables"
      noun              = "table"
      incremental_key   = "cursor"
      incremental_noun  = "tables with a cursor"
      required_keys     = ["pipeline_name", "connection"]
      memory_mb         = 1024
      loop_needs_sorted = false
      paged_snapshot    = true
    }
  }
  kind = local.kinds[var.kind]
}

# What the checks and the wiring read from config and schedules. A variable's validations
# (variables.tf) cannot read a local derived from that same variable (a cycle), so they spell
# their expressions out over the variable; they may read these locals of the other variables.
locals {
  tables_key = local.kind.tables_key
  noun       = local.kind.noun

  schedule_keys = concat(["mode", "tables", "schedule", "timezone", "loop"], local.kind.paged_snapshot ? ["page_size"] : [])

  tables      = try(var.config[local.tables_key], [])
  table_names = [for t in local.tables : try(t.name, "")]

  # api: a resource with `incremental`; db: a table with a `cursor`. Everything else is a snapshot.
  incremental_tables = [for t in local.tables : try(t.name, "") if try(t[local.kind.incremental_key], null) != null]

  schedules = {
    for g, s in var.schedules : g => {
      mode      = try(tostring(s.mode), null)
      tables    = try(tolist(s.tables), [])
      schedule  = try(tostring(s.schedule), null)
      timezone  = try(coalesce(s.timezone, "UTC"), "UTC")
      loop      = try(coalesce(tobool(s.loop), false), false)
      page_size = try(tonumber(s.page_size), null)
    }
  }
}

locals {
  # Silver reads <bronze_root>/<source_id>/<table>: the lake decides bucket_url, source_id the dataset.
  config = merge(var.config, {
    bucket_url   = var.lake.bronze_root
    dataset_name = var.source_id
  })

  function = merge(var.function, {
    memory_mb = coalesce(var.function.memory_mb, local.kind.memory_mb)
  })
  api = var.api == null ? { architecture = "arm64" } : var.api

  roles = {
    create_function_role            = var.create_function_role
    existing_function_role_arn      = var.existing_function_role_arn
    create_state_machine_role       = var.create_state_machine_role
    existing_state_machine_role_arn = var.existing_state_machine_role_arn
  }
}

module "bronze_api" {
  source = "../_internal/bronze_api"
  count  = var.kind == "api" ? 1 : 0

  source_id = var.source_id
  config    = local.config
  # function carries max_loop_iterations: the drain loop exists for any incremental resource;
  # a group's loop only picks the DAG's ingest operator below (docs/orchestration/design.md O7).
  function = merge(local.function, local.api)
  roles    = local.roles

  extra_secret_ids = var.extra_secret_ids
  kms_key_arns     = var.kms_key_arns

  alarm_actions = var.alarm_actions
  tags          = var.tags
}

module "bronze_db" {
  source = "../_internal/bronze_db"
  count  = var.kind == "db" ? 1 : 0

  source_id = var.source_id
  config    = local.config
  # function carries max_loop_iterations: the drain loop exists for any cursor table; a
  # group's loop only picks the DAG's ingest operator below (docs/orchestration/design.md O7).
  # Paged groups run on the parallel function's state machine instead.
  function = local.function
  roles    = local.roles

  vpc_id                   = var.db.vpc_id
  subnet_ids               = var.db.subnet_ids
  db_port                  = var.db.port
  db_cidr_blocks           = var.db.cidr_blocks
  db_security_group_id     = var.db.security_group_id
  https_egress_cidr_blocks = var.db.https_egress_cidr_blocks
  extra_security_group_ids = var.db.extra_security_group_ids

  extra_secret_ids = var.extra_secret_ids
  kms_key_arns     = var.kms_key_arns

  snapshot_state_machine   = length(local.paged_groups) > 0
  snapshot_max_concurrency = var.db.snapshot_max_concurrency
  backfill_state_machine   = var.db.backfill_state_machine
  backfill_max_concurrency = var.db.backfill_max_concurrency

  alarm_actions = var.alarm_actions
  tags          = var.tags
}

locals {
  # The outputs both components have, from whichever exists; db-only ones are null for api.
  bronze = merge(concat(module.bronze_api, module.bronze_db)...)

  snapshot_state_machine_arn = one(module.bronze_db[*].snapshot_state_machine_arn)
  backfill_state_machine_arn = one(module.bronze_db[*].backfill_state_machine_arn)

  # Paged groups (db) run on the parallel function's snapshot state machine (bronze_db).
  paged_groups = [for g, s in local.schedules : g if s.page_size != null]

  events = {
    for g, s in local.schedules : g => (
      s.page_size == null
      ? jsonencode({ source_id = var.source_id, mode = s.mode, tables = s.tables })
      : jsonencode({ source_id = var.source_id, table = s.tables[0], page_size = s.page_size })
    )
  }
}

module "silver" {
  source = "../_internal/silver"

  source_id  = var.source_id
  kind       = var.kind
  lake       = var.lake
  tables     = var.silver
  custom_job = var.custom_job
  tags       = var.tags
}

module "dags" {
  source = "../_internal/dags"

  source_id      = var.source_id
  kind           = var.kind
  lake           = var.lake
  silver_configs = module.silver.pipeline_configs
  silver_jobs    = module.silver.job_names

  groups = {
    for g, s in local.schedules : g => {
      mode     = s.mode
      schedule = s.schedule
      timezone = s.timezone
      tables   = s.tables
      ingest = {
        target = s.loop || s.page_size != null ? "state_machine" : "lambda"
        arn = (
          s.page_size != null ? local.snapshot_state_machine_arn
          : s.loop ? local.bronze.loop_state_machine_arn
          : local.bronze.function_arn
        )
        event = local.events[g]
        wrap  = s.loop
      }
    }
  }

  # Manual incremental and backfill runs default to the incremental tables: a snapshot table
  # cannot run them.
  manual = length(local.incremental_tables) == 0 ? null : {
    function_arn               = local.bronze.function_arn
    incremental_tables         = local.incremental_tables
    backfill_state_machine_arn = local.backfill_state_machine_arn
  }

  lambda_timeout_s = local.function.timeout_s
  dag_bucket       = var.dag_bucket
  dag_prefix       = var.dag_prefix
  airflow          = var.airflow
  tags             = var.tags
}
