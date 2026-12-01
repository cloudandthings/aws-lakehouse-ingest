# Offline: mocked AWS provider, plan only. The config is the repo's sample.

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
  mock_resource "aws_sfn_state_machine" {
    defaults = { arn = "arn:aws:states:eu-west-1:123456789012:stateMachine:sm" }
  }
  mock_resource "aws_lambda_function" {
    defaults = { arn = "arn:aws:lambda:eu-west-1:123456789012:function:bronze-api-vendor-orders" }
  }
  mock_resource "aws_iam_role" {
    defaults = { arn = "arn:aws:iam::123456789012:role/created" }
  }
}

variables {
  # Roles are off by default; these tests exercise the created-role path.
  create_function_role      = true
  create_state_machine_role = true

  source_id = "vendor_orders"
  config    = jsondecode(file("../../../../config/examples/api/vendor_orders.json"))
  image_uri = "123456789012.dkr.ecr.eu-west-1.amazonaws.com/api:v1"
}

run "grants_from_config" {
  command = plan

  assert {
    condition = jsonencode(output.grants) == jsonencode({
      s3_data_urls = ["s3://example-bronze-bucket/bronze/vendor", "s3://example-bronze-bucket/bronze/_quarantine/vendor_orders"]
      secret_ids   = ["ingest/vendor"]
    })
    error_message = "Grants follow bucket_url, dataset_name, pipeline_name and client.auth secret references."
  }

  assert {
    condition     = jsondecode(output.config_json) == var.config
    error_message = "The function receives the config document unchanged."
  }

  assert {
    condition     = output.function_name == "bronze-api-vendor-orders"
    error_message = "Default function name."
  }

  assert {
    condition     = aws_cloudwatch_metric_alarm.broken_page.metric_name == "BrokenPage.vendor_orders"
    error_message = "BrokenPageError alarm per pipeline."
  }
}

run "quarantine_url_override" {
  command = plan

  variables {
    config = merge(jsondecode(file("../../../../config/examples/api/vendor_orders.json")), { quarantine_url = "s3://q-bucket/q/" })
  }

  assert {
    condition     = output.grants.s3_data_urls[1] == "s3://q-bucket/q/_quarantine/vendor_orders"
    error_message = "quarantine_url replaces bucket_url for quarantine writes."
  }
}

run "incremental_source_gets_the_drain_loop" {
  command = plan

  assert {
    condition     = output.loop_state_machine_arn != null
    error_message = "A source with an incremental resource gets the drain loop, with no schedule asking for it."
  }

  assert {
    condition     = length(aws_iam_role.states) == 1 && aws_iam_role.states[0].name == "bronze-api-vendor-orders-states"
    error_message = "The source owns one created states role, <function_name>-states."
  }

  assert {
    condition     = module.drain_loop[0].role_arn == aws_iam_role.states[0].arn && output.state_machine_role_arn == aws_iam_role.states[0].arn
    error_message = "The drain loop runs under the source's states role."
  }

  assert {
    condition = one(data.aws_iam_policy_document.invoke_function.statement).resources == toset([
      "arn:aws:lambda:eu-west-1:123456789012:function:bronze-api-vendor-orders",
      "arn:aws:lambda:eu-west-1:123456789012:function:bronze-api-vendor-orders:*",
    ])
    error_message = "The states role may invoke the source's function, and only it."
  }
}

run "snapshot_only_source_gets_no_drain_loop" {
  command = plan

  variables {
    config    = jsondecode(file("../../../../config/examples/api/vendor_countries.json"))
    source_id = "vendor_countries"
  }

  assert {
    condition     = output.loop_state_machine_arn == null && output.state_machine_role_arn == null && length(aws_iam_role.states) == 0
    error_message = "A source with only snapshot resources gets neither the drain loop nor its role."
  }
}

run "existing_roles" {
  command = plan

  variables {
    create_function_role            = false
    existing_function_role_arn      = "arn:aws:iam::123456789012:role/bronze-api-fn"
    create_state_machine_role       = false
    existing_state_machine_role_arn = "arn:aws:iam::123456789012:role/bronze-api-states"
  }

  assert {
    condition     = output.role_arn == var.existing_function_role_arn && output.state_machine_role_arn == var.existing_state_machine_role_arn
    error_message = "The function and its drain loop run under the roles brought in."
  }

  assert {
    condition     = module.drain_loop[0].role_arn == var.existing_state_machine_role_arn && length(aws_iam_role.states) + length(aws_iam_role_policy.states) == 0
    error_message = "No states role is created and nothing is attached to the one brought in."
  }
}

run "state_machine_role_create_xor_existing" {
  command = plan

  variables {
    create_state_machine_role = false
  }

  expect_failures = [var.create_state_machine_role]
}
