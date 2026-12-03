# One database source = one config document + one VPC function (docs/deployment.md), its drain
# loop when a table has a cursor, and a parallel function with the paged-snapshot and
# windowed-backfill state machines when either is asked for. Both functions share one function
# role and every state machine one states role (states_role.tf), when the module creates them.
# Or, with data_source instead of config, a data source's shared functions: no config (each
# event carries its pipeline's), grants from the data source, and always the drain loop.
# The image is x86_64 only: ibm_db has no aarch64 wheel.

locals {
  function_name = coalesce(var.function.function_name, "bronze-db-${replace(var.source_id, "_", "-")}")

  # With data_source: a data source's shared functions. No config (each event carries its
  # pipeline's, the state machines forward it), grants from the data source, always the drain
  # loop, and no table list (so no per-table EMF alarms).
  shared        = var.config == null
  pipeline_name = local.shared ? null : var.config.pipeline_name
  connection    = try(var.data_source.connection, var.config.connection, {})

  # Data, _dlt_loads, _dlt_pipeline_state and _manifests all live under <bucket_url>/<dataset_name>
  # (a data source's: <bronze_root>/<source_id>, every pipeline's dataset_name being the source_id).
  s3_data_urls = [
    local.shared
    ? "${trimsuffix(try(var.data_source.bronze_root, ""), "/")}/${var.source_id}"
    : "${trimsuffix(var.config.bucket_url, "/")}/${var.config.dataset_name}"
  ]

  # {"secret_id": ...} references directly under connection (username, password, ...).
  secret_ids = distinct(concat(
    compact([for v in values(local.connection) : try(v.secret_id, null)]),
    var.extra_secret_ids,
  ))

  db_port = coalesce(var.db_port, try(local.connection.port, null))

  tables = local.shared ? toset([]) : toset([for t in var.config.tables : t.name])

  # The drain loop exists whenever a table has a cursor; Airflow chooses per group whether to
  # start it (docs/orchestration/design.md O7). A shared function always has it: which
  # pipelines loop is theirs to say. The parallel function never drains.
  drain_loop = local.shared || anytrue([for t in try(var.config.tables, []) : try(t.cursor, null) != null])

  # Paged snapshots and windowed backfills run in parallel and write dlt state rows: their own
  # function, unreserved, under their own pipeline_name; same dataset, so silver reads them too.
  # A second function rather than a second state machine on the first: the config
  # (pipeline_name) is the function's CONFIG_JSON (a data source's pipelines send their
  # _parallel config in the execution input instead), and the main function keeps its reserved
  # concurrency.
  parallel        = var.snapshot_state_machine || var.backfill_state_machine
  parallel_config = local.shared ? null : merge(var.config, { pipeline_name = "${local.pipeline_name}_parallel" })

  # Without CONFIG_JSON the state machines must pass the execution input's config on.
  forward_config = local.shared || var.forward_config

  # What differs per function: its own security group and EMF alarms.
  functions = merge(
    { main = { name = local.function_name, source_id = var.source_id, pipeline_name = local.pipeline_name } },
    local.parallel ? {
      parallel = {
        name          = "${local.function_name}-parallel"
        source_id     = "${var.source_id}_parallel"
        pipeline_name = local.shared ? null : local.parallel_config.pipeline_name
      }
    } : {},
  )

  # Whose state machine execution failed, for the alarm descriptions.
  parallel_subject = local.shared ? "a ${var.source_id} pipeline (<source_id>__<name>_parallel, named in the execution input's config)" : "${local.pipeline_name}_parallel"
}

# --- Network --------------------------------------------------------------------------

resource "aws_security_group" "function" {
  for_each = local.functions

  name_prefix = "${each.value.name}-"
  description = "bronze_db ${each.value.source_id}: egress to the database and HTTPS"
  vpc_id      = var.vpc_id
  tags        = merge(var.tags, { Name = each.value.name })

  lifecycle {
    create_before_destroy = true
  }
}

resource "aws_vpc_security_group_egress_rule" "db_cidr" {
  for_each = { for p in setproduct(keys(local.functions), var.db_cidr_blocks) : "${p[0]} ${p[1]}" => { function = p[0], cidr = p[1] } }

  security_group_id = aws_security_group.function[each.value.function].id
  description       = "Database"
  ip_protocol       = "tcp"
  from_port         = local.db_port
  to_port           = local.db_port
  cidr_ipv4         = each.value.cidr
}

resource "aws_vpc_security_group_egress_rule" "db_sg" {
  for_each = var.db_security_group_id == null ? {} : local.functions

  security_group_id            = aws_security_group.function[each.key].id
  description                  = "Database"
  ip_protocol                  = "tcp"
  from_port                    = local.db_port
  to_port                      = local.db_port
  referenced_security_group_id = var.db_security_group_id
}

resource "aws_vpc_security_group_egress_rule" "https" {
  for_each = { for p in setproduct(keys(local.functions), var.https_egress_cidr_blocks) : "${p[0]} ${p[1]}" => { function = p[0], cidr = p[1] } }

  security_group_id = aws_security_group.function[each.value.function].id
  description       = "S3, Secrets Manager, CloudWatch"
  ip_protocol       = "tcp"
  from_port         = 443
  to_port           = 443
  cidr_ipv4         = each.value.cidr
}

# --- Functions ------------------------------------------------------------------------

module "function" {
  source = "../lambda_function"

  function_name = local.function_name
  config        = var.config

  image_uri            = var.function.image_uri
  architecture         = "x86_64"
  memory_mb            = var.function.memory_mb
  ephemeral_storage_mb = var.function.ephemeral_storage_mb
  timeout_s            = var.function.timeout_s
  safety_margin_s      = var.function.safety_margin_s
  reserved_concurrency = var.reserved_concurrency
  log_level            = var.function.log_level
  log_retention_days   = var.function.log_retention_days

  vpc_config = {
    subnet_ids         = var.subnet_ids
    security_group_ids = concat([aws_security_group.function["main"].id], var.extra_security_group_ids)
  }

  s3_data_urls = local.s3_data_urls
  secret_ids   = local.secret_ids
  kms_key_arns = var.kms_key_arns

  # The parallel function runs under this role too (same dataset, same secrets): it may also
  # write the parallel function's log group.
  create_function_role       = var.roles.create_function_role
  existing_function_role_arn = var.roles.existing_function_role_arn
  shared_role_function_names = local.parallel ? [local.functions.parallel.name] : []

  alarm_actions = var.alarm_actions
  tags          = var.tags
}

module "parallel" {
  source = "../lambda_function"
  count  = local.parallel ? 1 : 0

  function_name = local.functions.parallel.name
  config        = local.parallel_config

  image_uri            = var.function.image_uri
  architecture         = "x86_64"
  memory_mb            = var.function.memory_mb
  ephemeral_storage_mb = var.function.ephemeral_storage_mb
  timeout_s            = var.function.timeout_s
  safety_margin_s      = var.function.safety_margin_s
  reserved_concurrency = null
  log_level            = var.function.log_level
  log_retention_days   = var.function.log_retention_days

  vpc_config = {
    subnet_ids         = var.subnet_ids
    security_group_ids = concat([aws_security_group.function["parallel"].id], var.extra_security_group_ids)
  }

  s3_data_urls = local.s3_data_urls
  secret_ids   = local.secret_ids
  kms_key_arns = var.kms_key_arns

  # The main function's role, created or brought in.
  create_function_role       = false
  existing_function_role_arn = module.function.role_arn

  alarm_actions = var.alarm_actions
  tags          = var.tags
}

module "drain_loop" {
  source = "../drain_loop"
  count  = local.drain_loop ? 1 : 0

  function_name       = module.function.function_name
  function_arn        = module.function.function_arn
  role_arn            = local.state_machine_role_arn
  max_loop_iterations = var.function.max_loop_iterations
  alarm_actions       = var.alarm_actions
  tags                = var.tags
}
