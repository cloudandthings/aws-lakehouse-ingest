# One database pipeline (docs/orchestration/design.md O1, O6, O8): the bronze function
# (bronze_source_db), a parallel function for paged snapshots and windowed backfills when
# needed, each table's silver config and the source's Airflow DAGs, from one module block. The
# inputs (config_dir and the variables merged over it) are assembled and validated in inputs.tf.

locals {
  # Silver reads <bronze_root>/<source_id>/<table>: the lake decides bucket_url, source_id the dataset.
  # The first map only keeps bronze_source_db's own validation quiet while terraform_data.inputs
  # reports a missing pipeline_name, connection or tables.
  config = merge({ pipeline_name = var.source_id, connection = {}, tables = [] }, local.config_in, {
    bucket_url   = var.lake.bronze_root
    dataset_name = var.source_id
  })

  # Paged snapshots and windowed backfills run in parallel and write dlt state rows: their own
  # function, unreserved, under their own pipeline_name; same dataset, so silver reads them too.
  # A second function rather than a second state machine on the first: the config (pipeline_name)
  # is the function's CONFIG_JSON, and the incremental function keeps reserved concurrency 1.
  parallel_config = merge(local.config, { pipeline_name = "${local.config.pipeline_name}_parallel" })
  paged_groups    = [for g, s in local.valid_schedules : g if s.page_size != null]
  parallel        = length(local.paged_groups) > 0 || var.backfill_state_machine

  cursor_tables = [for t in local.tables : t.name if try(t.cursor, null) != null]

  events = {
    for g, s in local.valid_schedules : g => (
      s.page_size == null
      ? jsonencode({ source_id = var.source_id, mode = s.mode, tables = s.tables })
      : jsonencode({ source_id = var.source_id, table = s.tables[0], page_size = s.page_size })
    )
  }

  network = {
    vpc_id                   = var.vpc_id
    subnet_ids               = var.subnet_ids
    db_port                  = var.db_port
    db_cidr_blocks           = var.db_cidr_blocks
    db_security_group_id     = var.db_security_group_id
    https_egress_cidr_blocks = var.https_egress_cidr_blocks
    extra_security_group_ids = var.extra_security_group_ids
  }
}

module "source" {
  source = "../bronze_source_db"

  source_id     = var.source_id
  function_name = var.function_name
  config        = local.config

  image_uri            = var.image_uri
  memory_mb            = var.memory_mb
  ephemeral_storage_mb = var.ephemeral_storage_mb
  timeout_s            = var.timeout_s
  safety_margin_s      = var.safety_margin_s
  log_level            = var.log_level
  log_retention_days   = var.log_retention_days

  vpc_id                   = local.network.vpc_id
  subnet_ids               = local.network.subnet_ids
  db_port                  = local.network.db_port
  db_cidr_blocks           = local.network.db_cidr_blocks
  db_security_group_id     = local.network.db_security_group_id
  https_egress_cidr_blocks = local.network.https_egress_cidr_blocks
  extra_security_group_ids = local.network.extra_security_group_ids

  extra_secret_ids = var.extra_secret_ids
  kms_key_arns     = var.kms_key_arns

  create_function_role            = var.create_function_role
  existing_function_role_arn      = var.existing_function_role_arn
  create_state_machine_role       = var.create_state_machine_role
  existing_state_machine_role_arn = var.existing_state_machine_role_arn

  # With airflow no schedule is created; a looping group still gets the drain-loop state machine.
  # Paged groups run on the parallel function's state machine instead.
  orchestrator = var.orchestrator
  schedules = {
    for g, s in local.valid_schedules : g => {
      expression = coalesce(s.expression, "rate(1 day)")
      event      = local.events[g]
      loop       = s.loop
      timezone   = s.timezone
    } if s.page_size == null
  }
  max_loop_iterations = var.max_loop_iterations

  alarm_actions = var.alarm_actions
  tags          = var.tags
}

module "parallel" {
  source = "../bronze_source_db"
  count  = local.parallel ? 1 : 0

  source_id     = "${var.source_id}_parallel"
  function_name = var.function_name == null ? null : "${var.function_name}-parallel"
  config        = local.parallel_config

  image_uri            = var.image_uri
  memory_mb            = var.memory_mb
  ephemeral_storage_mb = var.ephemeral_storage_mb
  timeout_s            = var.timeout_s
  safety_margin_s      = var.safety_margin_s
  log_level            = var.log_level
  log_retention_days   = var.log_retention_days

  vpc_id                   = local.network.vpc_id
  subnet_ids               = local.network.subnet_ids
  db_port                  = local.network.db_port
  db_cidr_blocks           = local.network.db_cidr_blocks
  db_security_group_id     = local.network.db_security_group_id
  https_egress_cidr_blocks = local.network.https_egress_cidr_blocks
  extra_security_group_ids = local.network.extra_security_group_ids

  extra_secret_ids = var.extra_secret_ids
  kms_key_arns     = var.kms_key_arns

  create_function_role            = var.create_function_role
  existing_function_role_arn      = var.existing_function_role_arn
  create_state_machine_role       = var.create_state_machine_role
  existing_state_machine_role_arn = var.existing_state_machine_role_arn

  reserved_concurrency     = null
  snapshot_state_machine   = length(local.paged_groups) > 0
  snapshot_max_concurrency = var.snapshot_max_concurrency
  backfill_state_machine   = var.backfill_state_machine
  backfill_max_concurrency = var.backfill_max_concurrency
  orchestrator             = var.orchestrator

  alarm_actions = var.alarm_actions
  tags          = var.tags
}

module "dags" {
  source = "../pipeline_dags"

  source_id  = var.source_id
  kind       = "db"
  lake       = var.lake
  silver     = local.valid_silver
  custom_job = var.custom_job

  groups = {
    for g, s in local.valid_schedules : g => {
      mode     = s.mode
      schedule = s.schedule
      timezone = s.timezone
      tables   = s.tables
      ingest = {
        target = s.loop || s.page_size != null ? "state_machine" : "lambda"
        arn = (
          s.page_size != null ? module.parallel[0].snapshot_state_machine_arn
          : s.loop ? module.source.loop_state_machine_arn
          : module.source.function_arn
        )
        event = local.events[g]
        wrap  = s.loop
      }
    }
  }

  manual = length(local.cursor_tables) == 0 ? null : {
    function_arn               = module.source.function_arn
    incremental_tables         = local.cursor_tables
    backfill_state_machine_arn = one(module.parallel[*].backfill_state_machine_arn)
  }

  lambda_timeout_s = var.timeout_s
  orchestrator     = var.orchestrator
  dag_bucket       = var.dag_bucket
  dag_prefix       = var.dag_prefix
  airflow          = var.airflow
  tags             = var.tags
}
