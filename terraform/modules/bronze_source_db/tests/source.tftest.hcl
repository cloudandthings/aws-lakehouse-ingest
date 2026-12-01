# Offline: mocked AWS provider, plan only. The config is the example's sample.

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
  mock_resource "aws_iam_role" {
    defaults = { arn = "arn:aws:iam::123456789012:role/created" }
  }
  mock_resource "aws_sfn_state_machine" {
    defaults = { arn = "arn:aws:states:eu-west-1:123456789012:stateMachine:sm" }
  }
  mock_resource "aws_lambda_function" {
    defaults = { arn = "arn:aws:lambda:eu-west-1:123456789012:function:bronze-db-core-banking-snapshot" }
  }
}

variables {
  # Roles are off by default; these tests exercise the created-role path.
  create_function_role      = true
  create_state_machine_role = true

  source_id      = "core_banking"
  config         = jsondecode(file("../../../config/examples/db/core_banking.json"))
  image_uri      = "123456789012.dkr.ecr.eu-west-1.amazonaws.com/db:v1"
  vpc_id         = "vpc-1"
  subnet_ids     = ["subnet-1"]
  db_cidr_blocks = ["10.0.0.10/32"]
}

run "incremental" {
  command = plan

  assert {
    condition = jsonencode(output.grants) == jsonencode({
      s3_data_urls = ["s3://bronze-bucket/bronze/core_banking"]
      secret_ids   = ["ingest/core_banking"]
    })
    error_message = "Grants follow bucket_url, dataset_name and the connection's secret references."
  }

  assert {
    condition     = aws_vpc_security_group_egress_rule.db_cidr["10.0.0.10/32"].from_port == 1433
    error_message = "DB egress uses connection.port."
  }

  assert {
    condition     = length(aws_cloudwatch_metric_alarm.emf) == 6
    error_message = "Three EMF alarms per table."
  }

  assert {
    condition     = output.snapshot_state_machine_arn == null
    error_message = "No snapshot state machine unless asked."
  }
}

run "snapshot" {
  command = plan

  variables {
    reserved_concurrency   = null
    snapshot_state_machine = true
  }

  assert {
    condition     = jsondecode(aws_sfn_state_machine.snapshot[0].definition) == jsondecode(file("../../../config/examples/stepfunctions/db_snapshot.asl.json"))
    error_message = "The rendered state machine must equal config/examples/stepfunctions/db_snapshot.asl.json (same ARN, MaxConcurrency 4)."
  }

  assert {
    condition     = aws_cloudwatch_metric_alarm.snapshot_failed[0].metric_name == "ExecutionsFailed" && aws_cloudwatch_metric_alarm.snapshot_failed[0].namespace == "AWS/States"
    error_message = "The snapshot state machine alarms on a failed execution."
  }
}

run "snapshot_needs_concurrency" {
  command = plan

  variables {
    snapshot_state_machine = true
  }

  expect_failures = [var.snapshot_state_machine]
}

run "backfill" {
  command = plan

  variables {
    reserved_concurrency   = null
    backfill_state_machine = true
  }

  assert {
    condition     = jsondecode(aws_sfn_state_machine.backfill[0].definition) == jsondecode(file("../../../config/examples/stepfunctions/db_backfill.asl.json"))
    error_message = "The rendered state machine must equal config/examples/stepfunctions/db_backfill.asl.json (same ARN, MaxConcurrency 4)."
  }

  assert {
    condition     = aws_cloudwatch_metric_alarm.backfill_failed[0].metric_name == "ExecutionsFailed" && aws_cloudwatch_metric_alarm.backfill_failed[0].namespace == "AWS/States"
    error_message = "The backfill state machine alarms on a failed execution."
  }

  assert {
    condition     = aws_sfn_state_machine.backfill[0].role_arn == "arn:aws:iam::123456789012:role/created"
    error_message = "A backfill state machine gets a created state machine role."
  }
}

run "backfill_needs_concurrency" {
  command = plan

  variables {
    backfill_state_machine = true
  }

  expect_failures = [var.backfill_state_machine]
}

run "no_backfill_unless_asked" {
  command = plan

  assert {
    condition     = output.backfill_state_machine_arn == null
    error_message = "No backfill state machine unless asked."
  }
}

run "needs_a_route_to_the_db" {
  command = plan

  variables {
    db_cidr_blocks = []
  }

  expect_failures = [var.db_security_group_id]
}

run "incremental_source_gets_the_drain_loop" {
  command = plan

  assert {
    condition     = output.loop_state_machine_arn != null
    error_message = "A source with a cursor table gets the drain loop, with no schedule asking for it."
  }
}

run "snapshot_only_source_gets_no_drain_loop" {
  command = plan

  variables {
    config = merge(jsondecode(file("../../../config/examples/db/core_banking.json")), {
      tables = [for t in jsondecode(file("../../../config/examples/db/core_banking.json")).tables : t if t.name == "branches"]
    })
  }

  assert {
    condition     = output.loop_state_machine_arn == null && output.state_machine_role_arn == null
    error_message = "A source with only snapshot tables gets neither the drain loop nor its role."
  }
}

run "drain_loop_off" {
  command = plan

  variables {
    drain_loop = false
  }

  assert {
    condition     = output.loop_state_machine_arn == null
    error_message = "drain_loop = false (the parallel function) creates no drain loop even with cursor tables."
  }
}

run "existing_roles" {
  command = plan

  variables {
    create_function_role            = false
    existing_function_role_arn      = "arn:aws:iam::123456789012:role/bronze-db-fn"
    create_state_machine_role       = false
    existing_state_machine_role_arn = "arn:aws:iam::123456789012:role/bronze-db-states"
    reserved_concurrency            = null
    snapshot_state_machine          = true
  }

  assert {
    condition     = output.role_arn == var.existing_function_role_arn && output.role_name == "bronze-db-fn"
    error_message = "The function runs under the role brought in."
  }

  assert {
    condition     = aws_sfn_state_machine.snapshot[0].role_arn == var.existing_state_machine_role_arn && output.state_machine_role_arn == var.existing_state_machine_role_arn
    error_message = "The snapshot state machine runs under the state machine role brought in."
  }
}

run "snapshot_creates_a_state_machine_role" {
  command = plan

  variables {
    reserved_concurrency   = null
    snapshot_state_machine = true
  }

  assert {
    condition     = aws_sfn_state_machine.snapshot[0].role_arn == "arn:aws:iam::123456789012:role/created"
    error_message = "A snapshot state machine without a loop still gets a created role."
  }
}
