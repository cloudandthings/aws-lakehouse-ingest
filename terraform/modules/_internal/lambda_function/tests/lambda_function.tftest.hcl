# Offline: mocked AWS provider, plan only. One container-image function, its log group, error
# alarm and invoke config, and (when asked) its role.

mock_provider "aws" {
  override_during = plan

  mock_data "aws_region" {
    defaults = { region = "eu-west-1" }
  }
  mock_data "aws_caller_identity" {
    defaults = { account_id = "123456789012" }
  }
  mock_data "aws_partition" {
    defaults = { partition = "aws" }
  }
  mock_data "aws_iam_policy_document" {
    defaults = { json = "{\"Version\":\"2012-10-17\",\"Statement\":[]}" }
  }
  mock_resource "aws_lambda_function" {
    defaults = { arn = "arn:aws:lambda:eu-west-1:123456789012:function:fn" }
  }
  mock_resource "aws_cloudwatch_log_group" {
    defaults = { arn = "arn:aws:logs:eu-west-1:123456789012:log-group:/aws/lambda/fn" }
  }
  mock_resource "aws_iam_role" {
    defaults = { arn = "arn:aws:iam::123456789012:role/fn-function", name = "fn-function" }
  }
}

variables {
  # Roles are off by default; these tests exercise the created-role path.
  create_function_role = true

  function_name        = "fn"
  config               = { pipeline_name = "orders" }
  image_uri            = "123456789012.dkr.ecr.eu-west-1.amazonaws.com/api:v1"
  architecture         = "arm64"
  memory_mb            = 1024
  ephemeral_storage_mb = 2048
  timeout_s            = 900
  safety_margin_s      = 120
  reserved_concurrency = 1
  log_level            = "INFO"
  log_retention_days   = 30
  s3_data_urls         = ["s3://bronze/bronze/vendor", "s3://bronze/bronze/_quarantine/orders/"]
  secret_ids           = ["ingest/vendor", "arn:aws:secretsmanager:eu-west-1:123456789012:secret:other-AbCdEf"]
  kms_key_arns         = []
  alarm_actions        = []
  tags                 = {}
}

run "function" {
  command = plan

  assert {
    condition     = aws_lambda_function.this.environment[0].variables == tomap({ CONFIG_JSON = "{\"pipeline_name\":\"orders\"}", SAFETY_MARGIN_S = "120", LOG_LEVEL = "INFO" })
    error_message = "Environment must carry the config as CONFIG_JSON, SAFETY_MARGIN_S and LOG_LEVEL."
  }

  assert {
    condition     = output.config_json == "{\"pipeline_name\":\"orders\"}"
    error_message = "The rendered config is an output, for validation before apply."
  }

  assert {
    condition     = aws_lambda_function.this.reserved_concurrent_executions == 1 && aws_lambda_function.this.package_type == "Image"
    error_message = "Image function with reserved concurrency 1."
  }

  assert {
    condition     = aws_lambda_function_event_invoke_config.this.maximum_retry_attempts == 0
    error_message = "Async invocations must not be retried by Lambda."
  }

  assert {
    condition     = aws_cloudwatch_metric_alarm.errors.alarm_name == "fn-errors" && aws_cloudwatch_metric_alarm.errors.metric_name == "Errors"
    error_message = "The function alarms on errors."
  }

  assert {
    condition     = output.role_arn == "arn:aws:iam::123456789012:role/fn-function" && output.role_name == "fn-function" && aws_iam_role.function[0].name == "fn-function"
    error_message = "The created role is <function_name>-function."
  }

  assert {
    condition     = [for s in data.aws_iam_policy_document.function.statement : s.resources if s.sid == "ReadWriteData1"][0] == toset(["arn:aws:s3:::bronze/bronze/_quarantine/orders/*"])
    error_message = "Data grants are scoped to the prefix (trailing slash trimmed)."
  }

  assert {
    condition = toset(one([
      for s in data.aws_iam_policy_document.function.statement : one(s.condition).values if s.sid == "ListData0"
    ])) == toset(["bronze/vendor", "bronze/vendor/*"])
    error_message = "ListBucket is conditioned on the prefix."
  }

  assert {
    condition = [for s in data.aws_iam_policy_document.function.statement : s.resources if s.sid == "ReadSecrets"][0] == toset([
      "arn:aws:secretsmanager:eu-west-1:123456789012:secret:ingest/vendor-??????",
      "arn:aws:secretsmanager:eu-west-1:123456789012:secret:other-AbCdEf",
    ])
    error_message = "Secret names become ARNs with the random suffix wildcard; ARNs pass through."
  }
}

run "unreserved" {
  command = plan

  variables {
    reserved_concurrency = null
  }

  assert {
    condition     = aws_lambda_function.this.reserved_concurrent_executions == -1
    error_message = "Null reserved concurrency leaves the function unreserved."
  }
}

run "timeout_leaves_a_budget" {
  command = plan

  variables {
    timeout_s       = 150
    safety_margin_s = 120
  }

  expect_failures = [var.safety_margin_s]
}

run "config_fits_the_environment" {
  command = plan

  variables {
    # Lambda allows 4 KB of environment variables in total.
    config            = { pipeline_name = "orders", padding = format("%4000s", "") }
    extra_environment = { PAD = format("%100s", "") }
  }

  expect_failures = [aws_lambda_function.this]
}

run "existing_roles" {
  command = plan

  variables {
    create_function_role       = false
    existing_function_role_arn = "arn:aws:iam::123456789012:role/platform/bronze-fn"
    vpc_config                 = { subnet_ids = ["subnet-1"], security_group_ids = ["sg-1"] }
  }

  assert {
    condition = (
      length(aws_iam_role.function) == 0
      && length(aws_iam_role_policy.function) + length(aws_iam_role_policy_attachment.vpc) == 0
    )
    error_message = "Existing role: no role is created and nothing is attached to the one brought in."
  }

  assert {
    condition     = aws_lambda_function.this.role == var.existing_function_role_arn
    error_message = "The function runs under the role brought in."
  }

  assert {
    condition     = output.role_name == "bronze-fn" && output.role_arn == var.existing_function_role_arn
    error_message = "Role outputs are the same shape either way."
  }
}

run "vpc_function_with_created_role" {
  command = plan

  variables {
    vpc_config = { subnet_ids = ["subnet-1"], security_group_ids = ["sg-1"] }
  }

  assert {
    condition     = length(aws_iam_role_policy_attachment.vpc) == 1 && aws_lambda_function.this.vpc_config[0].subnet_ids == toset(["subnet-1"])
    error_message = "A VPC function's created role gets the VPC access policy."
  }
}

run "role_shared_with_other_functions" {
  command = plan

  variables {
    shared_role_function_names = ["fn-parallel"]
  }

  assert {
    condition = one([for s in data.aws_iam_policy_document.function.statement : s.resources if s.sid == "Logs"]) == toset([
      "arn:aws:logs:eu-west-1:123456789012:log-group:/aws/lambda/fn:*",
      "arn:aws:logs:eu-west-1:123456789012:log-group:/aws/lambda/fn-parallel:*",
    ])
    error_message = "The created role writes the function's log group and each sharing function's, no more."
  }
}

run "function_role_create_xor_existing" {
  command = plan

  variables {
    existing_function_role_arn = "arn:aws:iam::123456789012:role/bronze-fn"
  }

  expect_failures = [var.create_function_role]
}

run "no_config_no_config_json" {
  command = plan

  variables {
    config = null
  }

  assert {
    condition     = aws_lambda_function.this.environment[0].variables == tomap({ SAFETY_MARGIN_S = "120", LOG_LEVEL = "INFO" }) && output.config_json == null
    error_message = "Without a config the function gets no CONFIG_JSON (the event carries the config)."
  }
}
