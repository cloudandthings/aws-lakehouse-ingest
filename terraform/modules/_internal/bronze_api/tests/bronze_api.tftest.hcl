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
  roles = { create_function_role = true, create_state_machine_role = true }

  source_id = "vendor_orders"
  config    = jsondecode(file("../../../../tests/fixtures/configs/api/vendor_orders.json"))
  function  = { image_uri = "123456789012.dkr.ecr.eu-west-1.amazonaws.com/api:v1" }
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
    config = merge(jsondecode(file("../../../../tests/fixtures/configs/api/vendor_orders.json")), { quarantine_url = "s3://q-bucket/q/" })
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
    condition     = module.states_role.role_name == "bronze-api-vendor-orders-states"
    error_message = "The source owns one created states role, <function_name>-states."
  }

  assert {
    condition     = module.drain_loop[0].role_arn == module.states_role.role_arn && output.state_machine_role_arn == module.states_role.role_arn && output.state_machine_role_arn != null
    error_message = "The drain loop runs under the source's states role."
  }

  assert {
    condition = module.states_role.invoked_resources == toset([
      "arn:aws:lambda:eu-west-1:123456789012:function:bronze-api-vendor-orders",
      "arn:aws:lambda:eu-west-1:123456789012:function:bronze-api-vendor-orders:*",
    ])
    error_message = "The states role may invoke the source's function, and only it."
  }
}

run "snapshot_only_source_gets_no_drain_loop" {
  command = plan

  variables {
    config    = jsondecode(file("../../../../tests/fixtures/configs/api/vendor_countries.json"))
    source_id = "vendor_countries"
  }

  assert {
    condition     = output.loop_state_machine_arn == null && output.state_machine_role_arn == null && module.states_role.role_name == null
    error_message = "A source with only snapshot resources gets neither the drain loop nor its role."
  }
}

run "existing_roles" {
  command = plan

  variables {
    roles = {
      existing_function_role_arn      = "arn:aws:iam::123456789012:role/bronze-api-fn"
      existing_state_machine_role_arn = "arn:aws:iam::123456789012:role/bronze-api-states"
    }
  }

  assert {
    condition     = output.role_arn == var.roles.existing_function_role_arn && output.state_machine_role_arn == var.roles.existing_state_machine_role_arn
    error_message = "The function and its drain loop run under the roles brought in."
  }

  assert {
    condition     = module.drain_loop[0].role_arn == var.roles.existing_state_machine_role_arn && module.states_role.role_name == null
    error_message = "No states role is created and nothing is attached to the one brought in."
  }
}

run "state_machine_role_create_xor_existing" {
  command = plan

  variables {
    roles = { create_function_role = true }
  }

  expect_failures = [var.roles]
}

run "data_source_function_has_no_config" {
  command = plan

  variables {
    config    = null
    source_id = "vendor"
    data_source = {
      bronze_root = "s3://lake/bronze/"
      client = {
        base_url  = "https://api.vendor.example/v2/"
        paginator = { type = "single_page" }
        auth      = { type = "bearer", token = { secret_id = "ingest/vendor" } }
      }
    }
    reserved_concurrency = 3
  }

  assert {
    condition     = output.config_json == null && module.function.config_json == null
    error_message = "A data source's shared function gets no CONFIG_JSON: each event carries its pipeline's config."
  }

  assert {
    condition = jsonencode(output.grants) == jsonencode({
      s3_data_urls = ["s3://lake/bronze/vendor", "s3://lake/bronze/_quarantine/vendor__*"]
      secret_ids   = ["ingest/vendor"]
    })
    error_message = "Grants come from the data source: its dataset, its pipelines' quarantine folders, the client's secrets."
  }

  assert {
    condition     = output.loop_state_machine_arn != null && output.reserved_concurrency == 3
    error_message = "A shared function always has the drain loop, and the reserved concurrency it is given."
  }

  assert {
    condition     = aws_cloudwatch_metric_alarm.broken_page.metric_name == "BrokenPage.vendor"
    error_message = "One BrokenPage metric per data source."
  }
}

run "config_or_data_source" {
  command = plan

  variables {
    data_source = { bronze_root = "s3://lake/bronze", client = null }
  }

  expect_failures = [var.config]
}
