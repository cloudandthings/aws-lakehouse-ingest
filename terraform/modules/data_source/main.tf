# One data source (one access path to a source system): its kind, its optional connection and,
# with one, the shared bronze function and drain loop every standard pipeline of the data
# source runs on. Pipelines (modules/pipeline) take this module's outputs as data_source.
# Every rule on the inputs is a variable validation (variables.tf). This module is wiring only:
# what it builds lives in the _internal/ components.

locals {
  source_system_name = coalesce(var.source_system_name, var.source_id)

  roles = {
    create_function_role            = var.create_function_role
    existing_function_role_arn      = var.existing_function_role_arn
    create_state_machine_role       = var.create_state_machine_role
    existing_state_machine_role_arn = var.existing_state_machine_role_arn
  }
}

# The shared function renders no config: each pipeline's DAG sends its config in the event.
# Reserved concurrency = max_concurrency backs the ingest pool up.
module "bronze_api" {
  source = "../_internal/bronze_api"
  count  = var.kind == "api" && var.client != null ? 1 : 0

  source_id   = var.source_id
  data_source = { bronze_root = var.lake.bronze_root, client = var.client }
  function = merge(var.function, {
    architecture = coalesce(var.function.architecture, "arm64")
    memory_mb    = coalesce(var.function.memory_mb, 1536)
  })
  reserved_concurrency = var.max_concurrency
  roles                = local.roles

  extra_secret_ids = var.extra_secret_ids
  kms_key_arns     = var.kms_key_arns

  alarm_actions = var.alarm_actions
  tags          = var.tags
}

locals {
  # The shared function's component, whichever kind built it (null without a connection).
  bronze = one(module.bronze_api)
}
