# One pipeline (docs/orchestration/design.md O1, O8): a source's bronze function(s), each
# table's silver config and its Airflow DAGs, from one module block. kind picks the bronze
# component: _internal/bronze_api (a REST API) or _internal/bronze_db (a database: the main
# function, and a parallel one for paged snapshots and windowed backfills when needed). The
# inputs (config_dir and the variables merged over it) are assembled and validated in inputs.tf.
# This module is wiring only: what it builds lives in the _internal/ components.

locals {
  # Silver reads <bronze_root>/<source_id>/<table>: the lake decides bucket_url, source_id the dataset.
  # The defaults only keep the bronze component's own validation quiet while
  # terraform_data.inputs reports a missing pipeline_name, connection or table list.
  config = merge(
    { pipeline_name = var.source_id, (local.tables_key) = [] },
    { for k, v in { connection = {} } : k => v if var.kind == "db" },
    local.config_in,
    {
      bucket_url   = var.lake.bronze_root
      dataset_name = var.source_id
    },
  )

  function = merge(var.function, {
    memory_mb = coalesce(var.function.memory_mb, var.kind == "api" ? 1536 : 1024)
  })
  api = var.api == null ? { architecture = "arm64" } : var.api
}

module "bronze_api" {
  source = "../_internal/bronze_api"
  count  = var.kind == "api" ? 1 : 0

  source_id     = var.source_id
  function_name = local.function.function_name
  config        = local.config

  image_uri            = local.function.image_uri
  architecture         = local.api.architecture
  memory_mb            = local.function.memory_mb
  ephemeral_storage_mb = local.function.ephemeral_storage_mb
  timeout_s            = local.function.timeout_s
  safety_margin_s      = local.function.safety_margin_s
  log_level            = local.function.log_level
  log_retention_days   = local.function.log_retention_days
  extra_secret_ids     = var.extra_secret_ids
  kms_key_arns         = var.kms_key_arns

  create_function_role            = var.create_function_role
  existing_function_role_arn      = var.existing_function_role_arn
  create_state_machine_role       = var.create_state_machine_role
  existing_state_machine_role_arn = var.existing_state_machine_role_arn

  # The drain loop exists for any incremental resource; a group's loop only picks the DAG's
  # ingest operator below (docs/orchestration/design.md O7).
  max_loop_iterations = local.function.max_loop_iterations

  alarm_actions = var.alarm_actions
  tags          = var.tags
}

module "bronze_db" {
  source = "../_internal/bronze_db"
  count  = var.kind == "db" ? 1 : 0

  source_id     = var.source_id
  function_name = local.function.function_name
  config        = local.config

  image_uri            = local.function.image_uri
  memory_mb            = local.function.memory_mb
  ephemeral_storage_mb = local.function.ephemeral_storage_mb
  timeout_s            = local.function.timeout_s
  safety_margin_s      = local.function.safety_margin_s
  log_level            = local.function.log_level
  log_retention_days   = local.function.log_retention_days

  vpc_id                   = var.db.vpc_id
  subnet_ids               = var.db.subnet_ids
  db_port                  = var.db.port
  db_cidr_blocks           = var.db.cidr_blocks
  db_security_group_id     = var.db.security_group_id
  https_egress_cidr_blocks = var.db.https_egress_cidr_blocks
  extra_security_group_ids = var.db.extra_security_group_ids

  extra_secret_ids = var.extra_secret_ids
  kms_key_arns     = var.kms_key_arns

  create_function_role            = var.create_function_role
  existing_function_role_arn      = var.existing_function_role_arn
  create_state_machine_role       = var.create_state_machine_role
  existing_state_machine_role_arn = var.existing_state_machine_role_arn

  # The drain loop exists for any cursor table; a group's loop only picks the DAG's ingest
  # operator below (docs/orchestration/design.md O7). Paged groups run on the parallel
  # function's state machine instead.
  max_loop_iterations = local.function.max_loop_iterations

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
  paged_groups = [for g, s in local.valid_schedules : g if s.page_size != null]

  events = {
    for g, s in local.valid_schedules : g => (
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
  tables     = local.valid_silver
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
    for g, s in local.valid_schedules : g => {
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
