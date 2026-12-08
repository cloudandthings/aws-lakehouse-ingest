# Custom ingestion (spec 8): the operator's own Lambda function. With function_arn nothing is
# built for it; with package the pipeline deploys it from the zip (below). Either way the modules
# grant only what calls it: the Airflow role (the airflow_policy_json output) and, when
# a schedule loops, the data source's shared drain loop, whose role gets invoke on the function.

data "aws_partition" "current" {}
data "aws_region" "current" {}
data "aws_caller_identity" "current" {}

locals {
  custom_package = try(local.custom_ingest.package, null)

  # The function the DAG invokes: the operator's own, or the one deployed from the package.
  custom_function_arn = local.custom_ingest == null ? null : (
    local.custom_package == null ? try(local.custom_ingest.function_arn, null) : module.custom_function[0].function_arn
  )

  custom_ingest_loops = local.custom_ingest != null && (
    try(local.schedule.loop, false) || anytrue([for e in values(local.extra_schedules) : e.loop])
  )
}

locals {
  # The drain loop's grant to invoke the custom function (I2): the document a created role gets,
  # and, always, the custom_ingest_drain_loop_policy_json output, which is how a role brought in
  # (existing_state_machine_role_arn: the operator's to grant) receives it.
  custom_ingest_drain_loop_policy = local.custom_ingest_loops && local.custom_function_arn != null ? jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Sid      = "InvokeCustomIngestion"
      Effect   = "Allow"
      Action   = ["lambda:InvokeFunction"]
      Resource = [local.custom_function_arn]
    }]
  }) : null
}

# Only on a role the data source created: one brought in gets nothing attached.
resource "aws_iam_role_policy" "custom_ingest_drain_loop" {
  count = local.custom_ingest_drain_loop_policy != null && try(local.ds.drain_loop.role_name, null) != null ? 1 : 0

  name   = "invoke-${local.source_id}__${var.name}"
  role   = local.ds.drain_loop.role_name
  policy = local.custom_ingest_drain_loop_policy
}

# --- package: ingest-<source_id>-<name>, deployed from the operator's zip ----------------------
# The function gets the standard building block's log group, error alarm and event invoke config.
# Its role is the operator's (role_arn): nothing is attached to it, the policy it needs is the
# custom_ingest_role_policy_json output, for the IAM repo.

module "custom_function" {
  count  = local.custom_package == null ? 0 : 1
  source = "../_internal/lambda_function"

  function_name = "ingest-${local.source_id}-${var.name}"
  zip_path      = local.custom_package.zip_path
  zip_sha256    = local.custom_package.zip_sha256
  handler       = local.custom_package.handler
  runtime       = local.custom_package.runtime
  architecture  = try(coalesce(local.custom_package.architecture, "arm64"), "arm64")
  memory_mb     = try(coalesce(local.custom_package.memory_mb, 512), 512)
  timeout_s     = local.custom_ingest.timeout_s

  # Nothing of the standard function's tuning applies to a function of the operator's own.
  ephemeral_storage_mb = 512
  safety_margin_s      = 0
  log_level            = "INFO"
  log_retention_days   = try(local.ds.function.log_retention_days, 30)
  reserved_concurrency = null
  extra_environment    = try(coalesce(local.custom_package.environment, {}), {})
  vpc_config           = try(local.custom_package.vpc, null)

  existing_function_role_arn = local.custom_package.role_arn
  s3_data_urls               = []
  secret_ids                 = []
  kms_key_arns               = []

  alarm_actions = local.ds.alarm_actions
  tags          = local.tags
}

locals {
  bronze_bucket = local.ds.lake.bucket
  # "s3://<bucket>/<prefix>" -> "<prefix>/<source_id>"
  bronze_dataset_prefix = join("/", compact([
    trim(replace(local.ds.lake.bronze_root, "s3://${local.ds.lake.bucket}", ""), "/"),
    local.source_id,
  ]))

  custom_function_log_group_arn = "arn:${data.aws_partition.current.partition}:logs:${data.aws_region.current.region}:${data.aws_caller_identity.current.account_id}:log-group:/aws/lambda/ingest-${local.source_id}-${var.name}"

  # What the package function's role needs (docs/bronze-contract.md): list and write the table's
  # folder, its completeness markers (_dlt_loads, and _manifests for a db full load) and its logs.
  custom_ingest_role_policy = local.custom_package == null ? null : {
    Version = "2012-10-17"
    Statement = [
      {
        Sid      = "Logs"
        Effect   = "Allow"
        Action   = ["logs:CreateLogStream", "logs:PutLogEvents"]
        Resource = ["${local.custom_function_log_group_arn}:*"]
      },
      {
        Sid      = "ListBronze"
        Effect   = "Allow"
        Action   = ["s3:ListBucket"]
        Resource = ["arn:${data.aws_partition.current.partition}:s3:::${local.bronze_bucket}"]
        Condition = {
          StringLike = { "s3:prefix" = ["${local.bronze_dataset_prefix}/*"] }
        }
      },
      {
        Sid    = "WriteBronze"
        Effect = "Allow"
        Action = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload"]
        Resource = [
          "arn:${data.aws_partition.current.partition}:s3:::${local.bronze_bucket}/${local.bronze_dataset_prefix}/${var.name}/*",
          "arn:${data.aws_partition.current.partition}:s3:::${local.bronze_bucket}/${local.bronze_dataset_prefix}/_dlt_loads/*",
          "arn:${data.aws_partition.current.partition}:s3:::${local.bronze_bucket}/${local.bronze_dataset_prefix}/_manifests/${var.name}/*",
        ]
      },
    ]
  }
}
