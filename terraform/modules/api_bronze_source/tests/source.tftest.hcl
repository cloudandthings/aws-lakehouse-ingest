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
}

variables {
  source_id = "vendor_orders"
  config    = jsondecode(file("../../../config/examples/api/vendor_orders.json"))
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
    condition     = output.function_name == "api-bronze-vendor-orders"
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
    config = merge(jsondecode(file("../../../config/examples/api/vendor_orders.json")), { quarantine_url = "s3://q-bucket/q/" })
  }

  assert {
    condition     = output.grants.s3_data_urls[1] == "s3://q-bucket/q/_quarantine/vendor_orders"
    error_message = "quarantine_url replaces bucket_url for quarantine writes."
  }
}

run "loop_needs_sorted_resources" {
  command = plan

  variables {
    config    = jsondecode(file("../../../config/examples/api/vendor_countries.json"))
    source_id = "vendor_countries"
    schedules = { incremental = { expression = "rate(15 minutes)", loop = true } }
  }

  expect_failures = [var.schedules]
}

run "loop_checks_only_the_tables_it_runs" {
  command = plan

  variables {
    config    = jsondecode(file("../../../config/examples/api/vendor.json"))
    source_id = "vendor"
    schedules = {
      incremental = { expression = "rate(15 minutes)", loop = true, event = jsonencode({ source_id = "vendor", tables = ["orders_raw"] }) }
    }
  }

  assert {
    condition     = output.loop_state_machine_arn != null
    error_message = "A loop over sorted resources only (event tables) is allowed in a mixed source."
  }
}

run "loop_over_a_mixed_source_needs_tables" {
  command = plan

  variables {
    config    = jsondecode(file("../../../config/examples/api/vendor.json"))
    source_id = "vendor"
    schedules = { incremental = { expression = "rate(15 minutes)", loop = true } }
  }

  expect_failures = [var.schedules]
}

run "airflow_plans_no_schedules" {
  command = plan

  variables {
    orchestrator = "airflow"
    schedules    = { incremental = { expression = "rate(15 minutes)", loop = true } }
  }

  assert {
    condition     = length(output.schedule_arns) == 0
    error_message = "With orchestrator = airflow, no EventBridge schedules."
  }

  assert {
    condition     = output.loop_state_machine_arn != null
    error_message = "The drain loop state machine stays for Airflow to start."
  }
}

run "existing_roles" {
  command = plan

  variables {
    create_function_role            = false
    existing_function_role_arn      = "arn:aws:iam::123456789012:role/api-bronze-fn"
    create_state_machine_role       = false
    existing_state_machine_role_arn = "arn:aws:iam::123456789012:role/api-bronze-states"
    orchestrator                    = "airflow"
    schedules                       = { incremental = { expression = "rate(15 minutes)", loop = true } }
  }

  assert {
    condition     = output.role_arn == var.existing_function_role_arn && output.state_machine_role_arn == var.existing_state_machine_role_arn
    error_message = "The function and its drain loop run under the roles brought in."
  }
}
