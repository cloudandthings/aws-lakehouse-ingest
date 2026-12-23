# One data source (one access path to a source system): its kind, its optional connection and,
# with one, the shared bronze function and drain loop every standard pipeline of the data
# source runs on (db: in the data source's VPC, plus the parallel function's paged-snapshot and
# windowed-backfill state machines when asked for). Pipelines (modules/pipeline) take this module's outputs as data_source.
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

  # The lake's key (lakehouse_platform's kms_key_arn) is granted without being listed; kms_key_arns
  # adds the others. A key in both is granted once.
  kms_key_arns = distinct([for k in concat([var.lake.kms_key_arn], var.kms_key_arns) : k if k != null])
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
  kms_key_arns     = local.kms_key_arns

  alarm_actions = var.alarm_actions
  tags          = var.tags
}

# The shared function renders no config and the state machines forward each execution's: each
# pipeline's DAG sends its config (or its _parallel one) in the event. In the data source's VPC;
# reserved concurrency = max_concurrency backs the ingest pool up, the parallel function is
# unreserved (the Map's max_concurrency bounds it per execution).
module "bronze_db" {
  source = "../_internal/bronze_db"
  count  = var.kind == "db" && var.connection != null ? 1 : 0

  source_id            = var.source_id
  data_source          = { bronze_root = var.lake.bronze_root, connection = var.connection }
  function             = var.function
  reserved_concurrency = var.max_concurrency
  roles                = local.roles

  vpc_id                   = var.db.vpc_id
  subnet_ids               = var.db.subnet_ids
  db_port                  = var.db.port
  db_cidr_blocks           = var.db.cidr_blocks
  db_security_group_id     = var.db.security_group_id
  https_egress_cidr_blocks = var.db.https_egress_cidr_blocks
  extra_security_group_ids = var.db.extra_security_group_ids

  snapshot_state_machine   = var.snapshot_state_machine != null
  snapshot_max_concurrency = try(var.snapshot_state_machine.max_concurrency, 4)
  backfill_state_machine   = var.backfill_state_machine != null
  backfill_max_concurrency = try(var.backfill_state_machine.max_concurrency, 4)

  extra_secret_ids = var.extra_secret_ids
  kms_key_arns     = local.kms_key_arns

  alarm_actions = var.alarm_actions
  tags          = var.tags
}

locals {
  # The shared function's component, whichever kind built it (null without a connection).
  # Outputs only one kind has (db's parallel function, state machines, VPC) are read with try.
  bronze = one(concat(module.bronze_api, module.bronze_db))
}

# The ingest pool in the `airflow pools import` format (docs/orchestration/airflow.md), beside the
# pipelines' DAGs: the platform team imports it instead of creating the pool by hand.
resource "aws_s3_object" "ingest_pool" {
  count = var.dag_bucket != null ? 1 : 0

  bucket = var.dag_bucket
  key    = "${trimsuffix(var.dag_prefix, "/")}/ingest__${var.source_id}.pools.json"
  content = jsonencode({
    "ingest__${var.source_id}" = {
      description      = var.max_concurrency == null ? "Ingestions against ${var.source_id}: unlimited." : "Ingestions against ${var.source_id}: at most ${var.max_concurrency} at once."
      slots            = coalesce(var.max_concurrency, -1)
      include_deferred = true
    }
  })
  content_type = "application/json"
  tags         = var.tags
}
