# Offline: mocked AWS provider, plan only. A data source's shared functions.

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
  mock_resource "aws_security_group" {
    defaults = { id = "sg-0123456789abcdef0" }
  }
  mock_resource "aws_lambda_function" {
    defaults = { arn = "arn:aws:lambda:eu-west-1:123456789012:function:bronze-db-core-banking-snapshot" }
  }
}

variables {
  # Roles are off by default; these tests exercise the created-role path.
  roles = { create_function_role = true, create_state_machine_role = true }

  source_id = "core_banking"
  data_source = {
    bronze_root = "s3://bronze-bucket/bronze"
    connection = {
      dialect  = "mssql"
      host     = "db.example.internal"
      port     = 1433
      database = "bank"
      username = { secret_id = "ingest/core_banking" }
      password = { secret_id = "ingest/core_banking" }
    }
  }
  function       = { image_uri = "123456789012.dkr.ecr.eu-west-1.amazonaws.com/db:v1" }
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
      kms_key_arns = []
    })
    error_message = "Grants come from the data source: its dataset and the connection's secret references."
  }

  assert {
    condition     = aws_vpc_security_group_egress_rule.db_cidr["main 10.0.0.10/32"].from_port == 1433
    error_message = "DB egress uses the data source's connection.port."
  }

  assert {
    condition     = output.snapshot_state_machine_arn == null
    error_message = "No snapshot state machine unless asked."
  }

  assert {
    condition     = output.parallel_function_name == null && output.parallel_security_group_id == null
    error_message = "No paged snapshot, no windowed backfill: no parallel function."
  }
}

run "snapshot" {
  command = plan

  variables {
    snapshot_state_machine = true
  }

  assert {
    condition = aws_sfn_state_machine.snapshot[0].definition == templatefile("templates/db_snapshot.asl.json.tftpl", {
      function_arn    = module.parallel[0].function_arn
      max_concurrency = 4
    })
    error_message = "The state machine is templates/db_snapshot.asl.json.tftpl on the parallel function, MaxConcurrency 4 by default."
  }

  assert {
    condition     = aws_cloudwatch_metric_alarm.snapshot_failed[0].metric_name == "ExecutionsFailed" && aws_cloudwatch_metric_alarm.snapshot_failed[0].namespace == "AWS/States"
    error_message = "The snapshot state machine alarms on a failed execution."
  }
}

run "backfill" {
  command = plan

  variables {
    backfill_state_machine = true
  }

  assert {
    condition = aws_sfn_state_machine.backfill[0].definition == templatefile("templates/db_backfill.asl.json.tftpl", {
      function_arn    = module.parallel[0].function_arn
      max_concurrency = 4
    })
    error_message = "The state machine is templates/db_backfill.asl.json.tftpl on the parallel function, MaxConcurrency 4 by default."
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

run "existing_roles" {
  command = plan

  variables {
    roles = {
      existing_function_role_arn      = "arn:aws:iam::123456789012:role/bronze-db-fn"
      existing_state_machine_role_arn = "arn:aws:iam::123456789012:role/bronze-db-states"
    }
    snapshot_state_machine = true
  }

  assert {
    condition     = output.role_arn == var.roles.existing_function_role_arn && output.role_name == "bronze-db-fn"
    error_message = "The function runs under the role brought in."
  }

  assert {
    condition     = aws_sfn_state_machine.snapshot[0].role_arn == var.roles.existing_state_machine_role_arn && output.state_machine_role_arn == var.roles.existing_state_machine_role_arn
    error_message = "The snapshot state machine runs under the state machine role brought in."
  }

  assert {
    condition     = module.parallel[0].role_arn == var.roles.existing_function_role_arn && module.drain_loop.role_arn == var.roles.existing_state_machine_role_arn
    error_message = "The parallel function and the drain loop run under the roles brought in."
  }

  assert {
    condition     = module.states_role.role_name == null
    error_message = "No states role is created and nothing is attached to the one brought in."
  }
}

# --- The parallel function and the source's roles -----------------------------------------

run "parallel_function" {
  command = plan

  variables {
    snapshot_state_machine = true
    backfill_state_machine = true
  }

  override_resource {
    target          = module.function.aws_lambda_function.this
    override_during = plan
    values          = { arn = "arn:aws:lambda:eu-west-1:123456789012:function:bronze-db-core-banking" }
  }

  override_resource {
    target          = module.parallel[0].aws_lambda_function.this
    override_during = plan
    values          = { arn = "arn:aws:lambda:eu-west-1:123456789012:function:bronze-db-core-banking-parallel" }
  }

  override_resource {
    target          = module.function.aws_iam_role.function[0]
    override_during = plan
    values          = { arn = "arn:aws:iam::123456789012:role/bronze-db-core-banking-function", name = "bronze-db-core-banking-function" }
  }

  override_resource {
    target          = module.states_role.aws_iam_role.this[0]
    override_during = plan
    values          = { arn = "arn:aws:iam::123456789012:role/bronze-db-core-banking-states" }
  }

  assert {
    condition     = output.parallel_function_name == "bronze-db-core-banking-parallel"
    error_message = "Paged snapshots and windowed backfills run on <function_name>-parallel."
  }

  assert {
    condition = (
      jsondecode(aws_sfn_state_machine.snapshot[0].definition).States.Plan.Parameters.FunctionName == "arn:aws:lambda:eu-west-1:123456789012:function:bronze-db-core-banking-parallel"
      && jsondecode(aws_sfn_state_machine.backfill[0].definition).States.Plan.Parameters.FunctionName == "arn:aws:lambda:eu-west-1:123456789012:function:bronze-db-core-banking-parallel"
    )
    error_message = "The snapshot and backfill state machines invoke the parallel function."
  }

  assert {
    condition = (
      aws_sfn_state_machine.snapshot[0].name == "bronze-db-core-banking-parallel-snapshot"
      && aws_sfn_state_machine.backfill[0].name == "bronze-db-core-banking-parallel-backfill"
      && aws_cloudwatch_metric_alarm.snapshot_failed[0].alarm_name == "bronze-db-core-banking-parallel-snapshot-failed"
      && aws_cloudwatch_metric_alarm.backfill_failed[0].alarm_name == "bronze-db-core-banking-parallel-backfill-failed"
      && startswith(aws_cloudwatch_metric_alarm.backfill_failed[0].alarm_description, "A windowed backfill of a core_banking pipeline")
      && startswith(aws_cloudwatch_metric_alarm.snapshot_failed[0].alarm_description, "A paged snapshot of a core_banking pipeline")
    )
    error_message = "The snapshot and backfill state machines and alarms are named after the parallel function."
  }

  assert {
    condition     = module.parallel[0].role_arn == module.function.role_arn && module.parallel[0].role_name == "bronze-db-core-banking-function"
    error_message = "The main and parallel functions share the one function role."
  }

  assert {
    condition = (
      module.states_role.role_name == "bronze-db-core-banking-states"
      && aws_sfn_state_machine.snapshot[0].role_arn == "arn:aws:iam::123456789012:role/bronze-db-core-banking-states"
      && aws_sfn_state_machine.backfill[0].role_arn == "arn:aws:iam::123456789012:role/bronze-db-core-banking-states"
      && module.drain_loop.role_arn == "arn:aws:iam::123456789012:role/bronze-db-core-banking-states"
    )
    error_message = "One states role, shared by the drain loop, the snapshot and the backfill state machines."
  }

  assert {
    condition = module.states_role.invoked_resources == toset([
      "arn:aws:lambda:eu-west-1:123456789012:function:bronze-db-core-banking",
      "arn:aws:lambda:eu-west-1:123456789012:function:bronze-db-core-banking:*",
      "arn:aws:lambda:eu-west-1:123456789012:function:bronze-db-core-banking-parallel",
      "arn:aws:lambda:eu-west-1:123456789012:function:bronze-db-core-banking-parallel:*",
    ])
    error_message = "The states role may invoke both functions, and only them."
  }

  assert {
    condition     = aws_security_group.function["parallel"].name_prefix == "bronze-db-core-banking-parallel-" && output.parallel_security_group_id != null
    error_message = "The parallel function has its own security group."
  }
}


run "state_machines_forward_the_executions_config" {
  command = plan

  variables {
    snapshot_state_machine = true
    backfill_state_machine = true
  }

  assert {
    condition     = strcontains(aws_sfn_state_machine.snapshot[0].definition, "\"config.$\": \"$.config\"") && strcontains(aws_sfn_state_machine.backfill[0].definition, "\"config.$\": \"$.config\"")
    error_message = "Every payload the snapshot and backfill state machines build carries the execution input's config."
  }
}

run "drain_loop_is_always_built" {
  command = plan

  assert {
    condition     = output.loop_state_machine_arn != null && module.states_role.role_name == "bronze-db-core-banking-states"
    error_message = "The drain loop and its created states role exist whatever the pipelines are."
  }
}

run "bronze_root_is_s3" {
  command = plan

  variables {
    data_source = { bronze_root = "/tmp/bronze", connection = {} }
  }

  expect_failures = [var.data_source]
}
