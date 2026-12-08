# Offline: mocked AWS provider, plan only. kind = "db": one data source, with and without a
# connection, with and without the parallel function's state machines.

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
  mock_resource "aws_security_group" {
    defaults = { id = "sg-0123456789abcdef0" }
  }
  mock_resource "aws_lambda_function" {
    defaults = { arn = "arn:aws:lambda:eu-west-1:123456789012:function:bronze-db-core-banking" }
  }
  mock_resource "aws_sfn_state_machine" {
    defaults = { arn = "arn:aws:states:eu-west-1:123456789012:stateMachine:bronze-db-core-banking-loop" }
  }
}

variables {
  # Roles are off by default; these tests exercise the created-role path.
  create_function_role      = true
  create_state_machine_role = true

  source_id = "core_banking"
  kind      = "db"

  connection = {
    dialect         = "mssql"
    host            = "sql01.corp.example"
    port            = 1433
    database        = "CoreBanking"
    username        = { secret_id = "ingest/core_banking", key = "username" }
    password        = { secret_id = "ingest/core_banking", key = "password" }
    driver_options  = { Encrypt = "yes" }
    naive_timezone  = "Africa/Johannesburg"
    isolation_level = "READ COMMITTED"
  }
  function        = { image_uri = "123456789012.dkr.ecr.eu-west-1.amazonaws.com/db:v1" }
  max_concurrency = 2

  db = {
    vpc_id      = "vpc-1"
    subnet_ids  = ["subnet-1", "subnet-2"]
    cidr_blocks = ["10.0.0.10/32"]
  }

  lake = {
    bucket                      = "lake"
    bronze_root                 = "s3://lake/bronze"
    warehouse                   = "s3://lake/silver"
    artifacts_root              = "s3://lake/artifacts"
    silver_job_name             = "acme-silver"
    glue_role_arn               = "arn:aws:iam::123456789012:role/acme-silver-glue"
    silver_glue_zip             = "s3://lake/artifacts/glue/silver_glue.zip"
    glue_security_configuration = null
    common_arguments            = { "--warehouse" = "s3://lake/silver" }
    glue_job_defaults = {
      glue_version      = "6.0"
      worker_type       = "G.1X"
      number_of_workers = 2
      command           = "glueetl"
      python_version    = "3"
    }
  }
}

run "connection_builds_the_shared_function_in_the_vpc" {
  command = plan

  assert {
    condition     = output.function.name == "bronze-db-core-banking" && output.function.arn == "arn:aws:lambda:eu-west-1:123456789012:function:bronze-db-core-banking"
    error_message = "A connection builds the shared function bronze-db-<source_id>."
  }

  assert {
    condition     = output.function.reserved_concurrency == 2
    error_message = "The shared function's reserved concurrency is max_concurrency (the backstop behind the ingest pool)."
  }

  assert {
    condition     = output.function.timeout_s == 900 && output.function.memory_mb == 1024 && output.function.architecture == "x86_64"
    error_message = "db function defaults: 900 s, 1024 MB, x86_64 (the db image is amd64 only)."
  }

  assert {
    condition = output.function.vpc_config == {
      subnet_ids         = tolist(["subnet-1", "subnet-2"])
      security_group_ids = tolist(["sg-0123456789abcdef0"])
    }
    error_message = "The shared function runs in the data source's subnets, under its own security group."
  }

  assert {
    condition     = output.connection.dialect == "mssql" && output.connection.password == { secret_id = "ingest/core_banking", key = "password" }
    error_message = "The connection passes through to the pipelines, secret references unresolved."
  }
}

run "role_policy_outputs_name_their_trust_principals" {
  command = plan

  assert {
    condition = (
      output.function_role_trust_principal == "lambda.amazonaws.com"
      && output.state_machine_role_trust_principal == "states.amazonaws.com"
    )
    error_message = "The IAM repo gets each role's trust principal beside its policy."
  }

  assert {
    condition     = jsonencode(output.function_role_managed_policy_arns) == jsonencode(["arn:aws:iam::aws:policy/service-role/AWSLambdaVPCAccessExecutionRole"])
    error_message = "A db function runs in a VPC: its created role also gets the VPC access managed policy, output for the IAM repo."
  }
}

run "grants_come_from_the_data_source" {
  command = plan

  assert {
    condition = jsonencode(output.grants) == jsonencode({
      s3_data_urls = ["s3://lake/bronze/core_banking"]
      secret_ids   = ["ingest/core_banking"]
      kms_key_arns = []
    })
    error_message = "S3 on the dataset prefix only (bronze_db has no quarantine); the connection's secret references."
  }

  assert {
    condition     = module.bronze_db[0].security_group_id == "sg-0123456789abcdef0" && output.security_group_ids == tolist(["sg-0123456789abcdef0"])
    error_message = "The shared function's security group is output, to allow in the database's ingress."
  }
}

run "lake_key_is_granted" {
  command = plan

  variables {
    lake = merge(var.lake, { kms_key_arn = "arn:aws:kms:eu-west-1:123456789012:key/lake" })
  }

  assert {
    condition     = output.grants.kms_key_arns == tolist(["arn:aws:kms:eu-west-1:123456789012:key/lake"])
    error_message = "The lake's kms_key_arn is granted to the shared (and parallel) function's role."
  }
}

run "connection_builds_the_shared_drain_loop_and_nothing_parallel" {
  command = plan

  assert {
    condition     = output.drain_loop.arn == "arn:aws:states:eu-west-1:123456789012:stateMachine:bronze-db-core-banking-loop" && output.drain_loop.role_arn == "arn:aws:iam::123456789012:role/created"
    error_message = "A connection builds the shared drain loop, under the data source's states role."
  }

  assert {
    condition     = output.parallel_function == null && output.snapshot_state_machine == null && output.backfill_state_machine == null
    error_message = "No parallel function and no snapshot or backfill state machine unless asked."
  }
}

run "state_machines_on_the_parallel_function" {
  command = plan

  variables {
    snapshot_state_machine = {}
    backfill_state_machine = { max_concurrency = 8 }
  }

  override_resource {
    target          = module.bronze_db[0].module.parallel[0].aws_lambda_function.this
    override_during = plan
    values          = { arn = "arn:aws:lambda:eu-west-1:123456789012:function:bronze-db-core-banking-parallel" }
  }

  override_resource {
    target          = module.bronze_db[0].aws_sfn_state_machine.snapshot[0]
    override_during = plan
    values          = { arn = "arn:aws:states:eu-west-1:123456789012:stateMachine:bronze-db-core-banking-parallel-snapshot" }
  }

  override_resource {
    target          = module.bronze_db[0].aws_sfn_state_machine.backfill[0]
    override_during = plan
    values          = { arn = "arn:aws:states:eu-west-1:123456789012:stateMachine:bronze-db-core-banking-parallel-backfill" }
  }

  assert {
    condition = output.parallel_function == {
      name = "bronze-db-core-banking-parallel"
      arn  = "arn:aws:lambda:eu-west-1:123456789012:function:bronze-db-core-banking-parallel"
      vpc_config = {
        subnet_ids         = tolist(["subnet-1", "subnet-2"])
        security_group_ids = tolist(["sg-0123456789abcdef0"])
      }
    }
    error_message = "A snapshot or backfill state machine builds the parallel function bronze-db-<source_id>-parallel, in the data source's VPC."
  }

  assert {
    condition = (
      output.snapshot_state_machine == { arn = "arn:aws:states:eu-west-1:123456789012:stateMachine:bronze-db-core-banking-parallel-snapshot", max_concurrency = 4 }
      && output.backfill_state_machine == { arn = "arn:aws:states:eu-west-1:123456789012:stateMachine:bronze-db-core-banking-parallel-backfill", max_concurrency = 8 }
    )
    error_message = "The snapshot and backfill state machines, MaxConcurrency 4 by default."
  }

  assert {
    condition = (
      jsondecode(module.bronze_db[0].snapshot_definition).States.Pages.MaxConcurrency == 4
      && jsondecode(module.bronze_db[0].backfill_definition).States.Windows.MaxConcurrency == 8
    )
    error_message = "Each state machine's Map runs at its max_concurrency."
  }

  assert {
    condition = (
      jsondecode(module.bronze_db[0].snapshot_definition).States.Plan.Parameters.Payload["config.$"] == "$.config"
      && jsondecode(module.bronze_db[0].snapshot_definition).States.Finalize.Parameters.Payload["config.$"] == "$.config"
      && jsondecode(module.bronze_db[0].backfill_definition).States.Plan.Parameters.Payload["config.$"] == "$.config"
    )
    error_message = "Every payload the state machines build carries the execution input's config."
  }

  assert {
    condition     = output.function.reserved_concurrency == 2 && module.bronze_db[0].parallel_reserved_concurrency == null
    error_message = "Reserved concurrency only on the shared function: the parallel function is unreserved."
  }

  assert {
    condition     = length(output.security_group_ids) == 2
    error_message = "The shared and the parallel function's security groups, both to allow in the database's ingress."
  }
}

run "airflow_policy_starts_every_state_machine" {
  command = plan

  variables {
    snapshot_state_machine = {}
    backfill_state_machine = {}
  }

  override_resource {
    target          = module.bronze_db[0].module.parallel[0].aws_lambda_function.this
    override_during = plan
    values          = { arn = "arn:aws:lambda:eu-west-1:123456789012:function:bronze-db-core-banking-parallel" }
  }

  override_resource {
    target          = module.bronze_db[0].aws_sfn_state_machine.snapshot[0]
    override_during = plan
    values          = { arn = "arn:aws:states:eu-west-1:123456789012:stateMachine:bronze-db-core-banking-parallel-snapshot" }
  }

  override_resource {
    target          = module.bronze_db[0].aws_sfn_state_machine.backfill[0]
    override_during = plan
    values          = { arn = "arn:aws:states:eu-west-1:123456789012:stateMachine:bronze-db-core-banking-parallel-backfill" }
  }

  assert {
    condition = jsondecode(output.airflow_policy_json) == {
      Version = "2012-10-17"
      Statement = [
        {
          Sid      = "InvokeIngestion"
          Effect   = "Allow"
          Action   = ["lambda:InvokeFunction"]
          Resource = ["arn:aws:lambda:eu-west-1:123456789012:function:bronze-db-core-banking"]
        },
        {
          Sid    = "StartIngestion"
          Effect = "Allow"
          Action = ["states:StartExecution"]
          Resource = [
            "arn:aws:states:eu-west-1:123456789012:stateMachine:bronze-db-core-banking-loop",
            "arn:aws:states:eu-west-1:123456789012:stateMachine:bronze-db-core-banking-parallel-snapshot",
            "arn:aws:states:eu-west-1:123456789012:stateMachine:bronze-db-core-banking-parallel-backfill",
          ]
        },
        {
          Sid    = "WatchIngestion"
          Effect = "Allow"
          Action = ["states:DescribeExecution"]
          Resource = [
            "arn:aws:states:eu-west-1:123456789012:execution:bronze-db-core-banking-loop:*",
            "arn:aws:states:eu-west-1:123456789012:execution:bronze-db-core-banking-parallel-snapshot:*",
            "arn:aws:states:eu-west-1:123456789012:execution:bronze-db-core-banking-parallel-backfill:*",
          ]
        },
      ]
    }
    error_message = "The Airflow role may invoke the shared function and start and watch the drain loop, snapshot and backfill state machines; not invoke the parallel function (only its state machines do)."
  }
}

run "no_connection_builds_nothing" {
  command = plan

  variables {
    connection                = null
    db                        = null
    function                  = null
    create_function_role      = false
    create_state_machine_role = false
  }

  assert {
    condition = (
      length(module.bronze_db) == 0
      && output.function == null && output.drain_loop == null && output.parallel_function == null
      && output.snapshot_state_machine == null && output.backfill_state_machine == null
      && output.grants == null && length(output.security_group_ids) == 0
    )
    error_message = "Without a connection there is no function, drain loop, parallel function or state machine: custom-ingestion pipelines only."
  }

  assert {
    condition     = output.airflow_policy_json == null && output.pool.name == "ingest__core_banking" && output.kind == "db" && output.connection == null
    error_message = "Nothing to call, but the data source still identifies itself and owns the ingest pool."
  }

  assert {
    condition     = output.function_role_policy_json == null && output.state_machine_role_policy_json == null && output.function_role_trust_principal == null
    error_message = "Without a connection there are no roles to output policies for."
  }
}

# --- Validation failures: each fails on the variable it is about ------------------------------

run "connection_needs_a_function" {
  command = plan

  variables {
    function = null
  }

  expect_failures = [var.function]
}

run "connection_needs_db_networking" {
  command = plan

  variables {
    db = null
  }

  expect_failures = [var.db]
}

run "db_networking_needs_a_connection" {
  command = plan

  variables {
    connection                = null
    function                  = null
    create_function_role      = false
    create_state_machine_role = false
  }

  expect_failures = [var.db]
}

run "db_needs_a_route_to_the_database" {
  command = plan

  variables {
    db = { vpc_id = "vpc-1", subnet_ids = ["subnet-1"] }
  }

  expect_failures = [var.db]
}

run "db_needs_a_port" {
  command = plan

  variables {
    connection = { dialect = "postgres", host = "db.example", port = { env = "DB_PORT" }, database = "app" }
  }

  expect_failures = [var.db]
}

run "connection_needs_a_dialect" {
  command = plan

  variables {
    connection = { host = "db.example", port = 5432, database = "app" }
  }

  expect_failures = [var.connection]
}

run "connection_rejects_unknown_keys" {
  command = plan

  variables {
    connection = { dialect = "postgres", host = "db.example", port = 5432, database = "app", pasword = "x" }
  }

  expect_failures = [var.connection]
}

run "db_function_is_x86_64" {
  command = plan

  variables {
    function = { image_uri = "123456789012.dkr.ecr.eu-west-1.amazonaws.com/db:v1", architecture = "arm64" }
  }

  expect_failures = [var.function]
}

run "state_machines_need_a_connection" {
  command = plan

  variables {
    connection                = null
    db                        = null
    function                  = null
    create_function_role      = false
    create_state_machine_role = false
    snapshot_state_machine    = {}
    backfill_state_machine    = {}
  }

  expect_failures = [var.snapshot_state_machine, var.backfill_state_machine]
}

run "state_machine_max_concurrency_is_a_whole_number" {
  command = plan

  variables {
    snapshot_state_machine = { max_concurrency = 0 }
    backfill_state_machine = { max_concurrency = 1.5 }
  }

  expect_failures = [var.snapshot_state_machine, var.backfill_state_machine]
}

run "handoff_holds_what_the_other_repos_need" {
  command = plan

  assert {
    condition = (
      output.handoff.function_role.policy_json == output.function_role_policy_json
      && output.handoff.function_role.trust_principal == "lambda.amazonaws.com"
      && jsonencode(output.handoff.function_role.managed_policy_arns) == jsonencode(["arn:aws:iam::aws:policy/service-role/AWSLambdaVPCAccessExecutionRole"])
      && output.handoff.state_machine_role.policy_json == output.state_machine_role_policy_json
      && output.handoff.state_machine_role.trust_principal == "states.amazonaws.com"
    )
    error_message = "handoff holds both role policies, their trust principals and the VPC managed policy."
  }

  assert {
    condition     = output.handoff.pool == { name = "ingest__core_banking", slots = 2, include_deferred = true } && output.handoff.airflow_policy_json == output.airflow_policy_json
    error_message = "handoff holds the ingest pool and the Airflow policy JSON."
  }

  assert {
    condition     = jsonencode(output.handoff.secret_ids) == jsonencode(["ingest/core_banking"]) && jsonencode(output.handoff.security_group_ids) == jsonencode(["sg-0123456789abcdef0"])
    error_message = "handoff holds the secret ids to create and the security groups the database must allow."
  }
}
