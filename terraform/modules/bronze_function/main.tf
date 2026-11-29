data "aws_partition" "current" {}
data "aws_region" "current" {}
data "aws_caller_identity" "current" {}

locals {
  partition  = data.aws_partition.current.partition
  region     = data.aws_region.current.region
  account_id = data.aws_caller_identity.current.account_id

  # The handler reads CONFIG_JSON before the event's config and CONFIG_URI (docs/deployment.md
  # "Environment"), so a config change is a function update and applies from the next run.
  config_json = jsonencode(var.config)

  environment = merge(var.extra_environment, {
    CONFIG_JSON     = local.config_json
    SAFETY_MARGIN_S = tostring(var.safety_margin_s)
    LOG_LEVEL       = var.log_level
  })

  # Lambda allows 4 KB of environment variables in total, not adjustable. Measured
  # conservatively: the UTF-8 bytes of the whole map as JSON (names, values, quotes), rounded
  # up to a whole base64 group because Terraform has no byte-length function.
  environment_bytes = ceil(length(base64encode(jsonencode(local.environment))) * 3 / 4)
  environment_limit = 4096

  loop_enabled = anytrue([for s in values(var.schedules) : s.loop])

  function_role_arn = var.create_function_role ? aws_iam_role.function[0].arn : var.existing_function_role_arn

  # One role for every state machine of the source; created only when one exists.
  create_states_role     = var.create_state_machine_role && (local.loop_enabled || var.state_machine_role_needed)
  state_machine_role_arn = var.create_state_machine_role ? try(aws_iam_role.states[0].arn, null) : var.existing_state_machine_role_arn

  # EventBridge runs the schedules only when AWS orchestrates (docs/orchestration/design.md O7).
  scheduled = var.orchestrator == "aws" ? var.schedules : {}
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
  package_type  = "Image"
  image_uri     = var.image_uri
  architectures = [var.architecture]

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
      error_message = "The environment (CONFIG_JSON, SAFETY_MARGIN_S, LOG_LEVEL, extra_environment) is about ${local.environment_bytes} bytes; Lambda allows ${local.environment_limit}. Shorten the config: drop defaults, move long values into secrets."
    }
  }

  depends_on = [
    aws_iam_role_policy.function,
    aws_iam_role_policy_attachment.vpc,
  ]
}

# EventBridge Scheduler invokes Lambda asynchronously. Lambda would otherwise retry a
# failed run twice on its own; a failure should surface once (Errors alarm) and the next
# scheduled run retries it, since a failed run lands nothing and holds the cursor.
resource "aws_lambda_function_event_invoke_config" "this" {
  function_name          = aws_lambda_function.this.function_name
  maximum_retry_attempts = 0
}
