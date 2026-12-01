# One API pipeline (docs/orchestration/design.md O1, O8): the bronze function (bronze_source_api),
# each table's silver config and the source's Airflow DAGs, from one module block. The inputs
# (config_dir and the variables merged over it) are assembled and validated in inputs.tf.

locals {
  # Silver reads <bronze_root>/<source_id>/<table>: the lake decides bucket_url, source_id the dataset.
  # The first map only keeps bronze_source_api's own validation quiet while terraform_data.inputs
  # reports a missing pipeline_name or resources.
  config = merge({ pipeline_name = var.source_id, resources = [] }, local.config_in, {
    bucket_url   = var.lake.bronze_root
    dataset_name = var.source_id
  })

  incremental_tables = [for r in local.resources : r.name if try(r.incremental, null) != null]

  events = {
    for g, s in local.valid_schedules : g => jsonencode({ source_id = var.source_id, mode = s.mode, tables = s.tables })
  }
}

module "source" {
  source = "../bronze_source_api"

  source_id     = var.source_id
  function_name = var.function_name
  config        = local.config

  image_uri            = var.image_uri
  architecture         = var.architecture
  memory_mb            = var.memory_mb
  ephemeral_storage_mb = var.ephemeral_storage_mb
  timeout_s            = var.timeout_s
  safety_margin_s      = var.safety_margin_s
  log_level            = var.log_level
  log_retention_days   = var.log_retention_days
  extra_secret_ids     = var.extra_secret_ids
  kms_key_arns         = var.kms_key_arns

  create_function_role            = var.create_function_role
  existing_function_role_arn      = var.existing_function_role_arn
  create_state_machine_role       = var.create_state_machine_role
  existing_state_machine_role_arn = var.existing_state_machine_role_arn

  # The drain loop exists for any incremental resource; a group's loop only picks the DAG's
  # ingest operator below (docs/orchestration/design.md O7).
  max_loop_iterations = var.max_loop_iterations

  alarm_actions = var.alarm_actions
  tags          = var.tags
}

module "silver" {
  source = "../_internal/silver"

  source_id  = var.source_id
  kind       = "api"
  lake       = var.lake
  tables     = local.valid_silver
  custom_job = var.custom_job
  tags       = var.tags
}

module "dags" {
  source = "../_internal/dags"

  source_id      = var.source_id
  kind           = "api"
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
        target = s.loop ? "state_machine" : "lambda"
        arn    = s.loop ? module.source.loop_state_machine_arn : module.source.function_arn
        event  = local.events[g]
        wrap   = s.loop
      }
    }
  }

  manual = length(local.incremental_tables) == 0 ? null : {
    function_arn       = module.source.function_arn
    incremental_tables = local.incremental_tables
  }

  lambda_timeout_s = var.timeout_s
  dag_bucket       = var.dag_bucket
  dag_prefix       = var.dag_prefix
  airflow          = var.airflow
  tags             = var.tags
}
