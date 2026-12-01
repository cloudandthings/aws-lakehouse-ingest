# One API source = one config document + one function (docs/deployment.md), its drain loop
# when a resource is incremental, and the source's states role when the module creates it.

locals {
  function_name = coalesce(var.function.function_name, "bronze-api-${replace(var.source_id, "_", "-")}")

  bucket_url     = trimsuffix(var.config.bucket_url, "/")
  quarantine_url = trimsuffix(coalesce(try(var.config.quarantine_url, null), var.config.bucket_url), "/")
  pipeline_name  = var.config.pipeline_name

  broken_page_metric = "BrokenPage.${var.config.pipeline_name}"

  # dlt writes data, _dlt_loads and _dlt_pipeline_state under <bucket_url>/<dataset_name>;
  # broken pages go to <quarantine_url>/_quarantine/<pipeline_name>.
  s3_data_urls = [
    "${local.bucket_url}/${var.config.dataset_name}",
    "${local.quarantine_url}/_quarantine/${local.pipeline_name}",
  ]

  # {"secret_id": ...} references directly under client.auth and client.headers.
  client_refs = concat(
    values(try(var.config.client.auth, {})),
    values(try(var.config.client.headers, {})),
  )
  secret_ids = distinct(concat(
    compact([for v in local.client_refs : try(v.secret_id, null)]),
    var.extra_secret_ids,
  ))

  # The drain loop exists whenever a resource is incremental; Airflow chooses per group
  # whether to start it (docs/orchestration/design.md O7).
  drain_loop = anytrue([for r in try(var.config.resources, []) : try(r.incremental, null) != null])
}

module "function" {
  source = "../lambda_function"

  function_name = local.function_name
  config        = var.config

  image_uri            = var.function.image_uri
  architecture         = var.function.architecture
  memory_mb            = var.function.memory_mb
  ephemeral_storage_mb = var.function.ephemeral_storage_mb
  timeout_s            = var.function.timeout_s
  safety_margin_s      = var.function.safety_margin_s
  reserved_concurrency = var.reserved_concurrency
  log_level            = var.function.log_level
  log_retention_days   = var.function.log_retention_days

  s3_data_urls = local.s3_data_urls
  secret_ids   = local.secret_ids
  kms_key_arns = var.kms_key_arns

  create_function_role       = var.roles.create_function_role
  existing_function_role_arn = var.roles.existing_function_role_arn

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

# "Vendor sent garbage" apart from every other failure (docs/deployment.md "Alarms").
resource "aws_cloudwatch_log_metric_filter" "broken_page" {
  name           = "${module.function.function_name}-broken-page"
  log_group_name = module.function.log_group_name
  pattern        = "\"BrokenPageError\""

  # A text pattern cannot carry dimensions, so the pipeline is in the metric name.
  metric_transformation {
    namespace = "bronze_api"
    name      = local.broken_page_metric
    value     = "1"
  }
}

resource "aws_cloudwatch_metric_alarm" "broken_page" {
  alarm_name          = "${module.function.function_name}-broken-page"
  alarm_description   = "${local.pipeline_name}: a 2xx page was unusable. The raw body is under ${local.quarantine_url}/_quarantine/${local.pipeline_name}/ (docs/api/broken-responses.md). The cursor has not moved."
  namespace           = "bronze_api"
  metric_name         = local.broken_page_metric
  statistic           = "Sum"
  period              = 300
  evaluation_periods  = 1
  threshold           = 1
  comparison_operator = "GreaterThanOrEqualToThreshold"
  treat_missing_data  = "notBreaching"
  alarm_actions       = var.alarm_actions
  ok_actions          = var.alarm_actions
  tags                = var.tags
}
