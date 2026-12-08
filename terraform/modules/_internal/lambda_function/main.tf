data "aws_partition" "current" {}
data "aws_region" "current" {}
data "aws_caller_identity" "current" {}

locals {
  partition  = data.aws_partition.current.partition
  region     = data.aws_region.current.region
  account_id = data.aws_caller_identity.current.account_id

  # Each event carries its pipeline's config (docs/orchestration/design.md O16): the
  # environment holds only the function's own settings.
  environment = merge(var.extra_environment, {
    SAFETY_MARGIN_S = tostring(var.safety_margin_s)
    LOG_LEVEL       = var.log_level
  })

  # Lambda allows 4 KB of environment variables in total, not adjustable. Measured
  # conservatively: the UTF-8 bytes of the whole map as JSON (names, values, quotes), rounded
  # up to a whole base64 group because Terraform has no byte-length function.
  environment_bytes = ceil(length(base64encode(jsonencode(local.environment))) * 3 / 4)
  environment_limit = 4096

  # Known at plan, unlike the resources' own attributes: the role policy documents are built
  # from these, so a document that reads no resource is itself known at plan (the policy
  # outputs, and the states role's invoke grant, then need no apply to be seen or tested).
  function_arn_static  = "arn:${local.partition}:lambda:${local.region}:${local.account_id}:function:${var.function_name}"
  log_group_arn_static = "arn:${local.partition}:logs:${local.region}:${local.account_id}:log-group:/aws/lambda/${var.function_name}"

  function_role_arn = var.create_function_role ? aws_iam_role.function[0].arn : var.existing_function_role_arn
}

# --- Function -----------------------------------------------------------------------

resource "aws_cloudwatch_log_group" "this" {
  name              = "/aws/lambda/${var.function_name}"
  retention_in_days = var.log_retention_days
  tags              = var.tags
}

resource "aws_lambda_function" "this" {
  function_name = var.function_name
  role          = local.function_role_arn
  package_type  = var.zip_path == null ? "Image" : "Zip"
  image_uri     = var.image_uri
  filename      = var.zip_path
  handler       = var.handler
  runtime       = var.runtime
  # Null for an image function; the hash redeploys a zip function when its zip changes.
  source_code_hash = var.zip_sha256
  architectures    = [var.architecture]

  memory_size                    = var.memory_mb
  timeout                        = var.timeout_s
  reserved_concurrent_executions = coalesce(var.reserved_concurrency, -1)

  ephemeral_storage {
    size = var.ephemeral_storage_mb
  }

  environment {
    variables = local.environment
  }

  dynamic "vpc_config" {
    for_each = var.vpc_config == null ? [] : [var.vpc_config]
    content {
      subnet_ids         = vpc_config.value.subnet_ids
      security_group_ids = vpc_config.value.security_group_ids
    }
  }

  logging_config {
    log_format = "Text"
    log_group  = aws_cloudwatch_log_group.this.name
  }

  tags = var.tags

  lifecycle {
    precondition {
      condition     = local.environment_bytes <= local.environment_limit
      error_message = "The environment (SAFETY_MARGIN_S, LOG_LEVEL, extra_environment) is about ${local.environment_bytes} bytes; Lambda allows ${local.environment_limit}. Shorten extra_environment."
    }
  }

  depends_on = [
    aws_iam_role_policy.function,
    aws_iam_role_policy_attachment.vpc,
  ]
}

# Airflow and state machines invoke synchronously; an asynchronous invoke (by hand, or a
# caller's own trigger) would otherwise be retried twice by Lambda. A failure should surface
# once (Errors alarm) and the next run retries it, since a failed run lands nothing and holds
# the cursor.
resource "aws_lambda_function_event_invoke_config" "this" {
  function_name          = aws_lambda_function.this.function_name
  maximum_retry_attempts = 0
}
