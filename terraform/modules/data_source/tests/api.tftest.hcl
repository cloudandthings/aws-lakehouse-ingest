# Offline: mocked AWS provider, plan only. kind = "api": one data source, with and without a
# client.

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
  mock_resource "aws_lambda_function" {
    defaults = { arn = "arn:aws:lambda:eu-west-1:123456789012:function:bronze-api-vendor" }
  }
  mock_resource "aws_sfn_state_machine" {
    defaults = { arn = "arn:aws:states:eu-west-1:123456789012:stateMachine:bronze-api-vendor-loop" }
  }
}

variables {
  # Roles are off by default; these tests exercise the created-role path.
  create_function_role      = true
  create_state_machine_role = true

  source_id = "vendor"
  kind      = "api"

  client = {
    base_url  = "https://api.vendor.example/v2/"
    paginator = { type = "json_link", next_url_path = "pagination.next" }
    auth      = { type = "bearer", token = { secret_id = "ingest/vendor", key = "api_token" } }
    headers   = { "X-Tenant" = { secret_id = "ingest/vendor-tenant" }, Accept = "application/json" }
  }
  function        = { image_uri = "123456789012.dkr.ecr.eu-west-1.amazonaws.com/api:v1" }
  max_concurrency = 2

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

run "client_builds_the_shared_function" {
  command = plan

  assert {
    condition     = output.function.name == "bronze-api-vendor" && output.function.arn == "arn:aws:lambda:eu-west-1:123456789012:function:bronze-api-vendor"
    error_message = "A client builds the shared function bronze-api-<source_id>."
  }

  assert {
    condition     = output.function.reserved_concurrency == 2
    error_message = "The shared function's reserved concurrency is max_concurrency (the backstop behind the ingest pool)."
  }

  assert {
    condition     = output.function.timeout_s == 900 && output.function.memory_mb == 1536 && output.function.architecture == "arm64"
    error_message = "api function defaults: 900 s, 1536 MB, arm64."
  }
}

run "grants_come_from_the_data_source" {
  command = plan

  assert {
    condition = jsonencode(output.grants) == jsonencode({
      s3_data_urls = ["s3://lake/bronze/vendor", "s3://lake/bronze/_quarantine/vendor__*"]
      secret_ids   = ["ingest/vendor", "ingest/vendor-tenant"]
      kms_key_arns = []
    })
    error_message = "S3 on the dataset prefix and the data source's pipelines' quarantine folders only; the client's secret references."
  }
}

run "no_lake_key_no_key_grant" {
  command = plan

  assert {
    condition     = length(output.grants.kms_key_arns) == 0
    error_message = "Without a lake key or kms_key_arns, the function is granted no key."
  }
}

run "lake_key_is_granted" {
  command = plan

  variables {
    lake = merge(var.lake, { kms_key_arn = "arn:aws:kms:eu-west-1:123456789012:key/lake" })
  }

  assert {
    condition     = output.grants.kms_key_arns == tolist(["arn:aws:kms:eu-west-1:123456789012:key/lake"])
    error_message = "The lake's kms_key_arn is granted to the shared function without listing it in kms_key_arns."
  }
}

run "lake_key_and_extra_keys_without_duplicates" {
  command = plan

  variables {
    lake = merge(var.lake, { kms_key_arn = "arn:aws:kms:eu-west-1:123456789012:key/lake" })
    kms_key_arns = [
      "arn:aws:kms:eu-west-1:123456789012:key/secrets",
      "arn:aws:kms:eu-west-1:123456789012:key/lake",
    ]
  }

  assert {
    condition = output.grants.kms_key_arns == tolist([
      "arn:aws:kms:eu-west-1:123456789012:key/lake",
      "arn:aws:kms:eu-west-1:123456789012:key/secrets",
    ])
    error_message = "kms_key_arns adds extra keys; the lake key listed there too is granted once."
  }
}

run "client_builds_the_shared_drain_loop" {
  command = plan

  assert {
    condition     = output.drain_loop.arn == "arn:aws:states:eu-west-1:123456789012:stateMachine:bronze-api-vendor-loop"
    error_message = "A client builds the shared drain loop, whether or not a pipeline loops."
  }

  assert {
    condition     = output.drain_loop.role_arn == "arn:aws:iam::123456789012:role/created" && output.state_machine_role_arn == output.drain_loop.role_arn
    error_message = "The drain loop runs under the data source's states role."
  }
}

run "role_policy_outputs_name_their_trust_principals" {
  command = plan

  assert {
    condition = (
      output.function_role_trust_principal == "lambda.amazonaws.com"
      && output.state_machine_role_trust_principal == "states.amazonaws.com"
      && length(output.function_role_managed_policy_arns) == 0
    )
    error_message = "The IAM repo gets each role's trust principal beside its policy; an api function is outside a VPC, so no managed policy."
  }
}

run "no_client_builds_nothing" {
  command = plan

  variables {
    client                    = null
    function                  = null
    create_function_role      = false
    create_state_machine_role = false
  }

  assert {
    condition     = output.function == null && output.drain_loop == null && output.state_machine_role_arn == null && output.grants == null
    error_message = "Without a client there is no shared function, drain loop or role: custom-ingestion pipelines only."
  }

  assert {
    condition     = length(module.bronze_api) == 0
    error_message = "No bronze component is built without a client."
  }

  assert {
    condition = (
      output.function_role_policy_json == null && output.state_machine_role_policy_json == null
      && output.function_role_trust_principal == null && output.state_machine_role_trust_principal == null
      && length(output.function_role_managed_policy_arns) == 0
    )
    error_message = "Without a client there are no roles to output policies for."
  }

  assert {
    condition     = output.source_id == "vendor" && output.kind == "api" && output.client == null
    error_message = "The data source still identifies itself to its pipelines."
  }
}

run "pipelines_get_the_pool_and_their_defaults" {
  command = plan

  variables {
    source_system_name = "vendor_system"
    dag_bucket         = "airflow-dags"
    airflow            = { start_date = "2026-02-01", aws_conn_id = "aws_lake", tags = ["team:x"] }
    tags               = { team = "x" }
  }

  assert {
    condition     = output.pool == { name = "ingest__vendor", slots = 2, include_deferred = true }
    error_message = "The ingest pool ingest__<source_id>, max_concurrency slots, deferred tasks counted (a drain loop holds its slot)."
  }

  assert {
    condition     = output.source_system_name == "vendor_system"
    error_message = "source_system_name as given."
  }

  assert {
    condition     = output.dag_bucket == "airflow-dags" && output.dag_prefix == "dags"
    error_message = "DAG delivery defaults for the pipelines."
  }

  assert {
    condition     = output.airflow.start_date == "2026-02-01" && output.airflow.aws_conn_id == "aws_lake" && output.airflow.tags == tolist(["team:x"]) && output.airflow.ingest_timeout_min == 720
    error_message = "Airflow defaults for the pipelines, with the module's defaults filled in."
  }

  assert {
    condition     = output.tags == tomap({ team = "x" }) && output.lake.bronze_root == "s3://lake/bronze"
    error_message = "Tags and the lake pass through to the pipelines."
  }
}

run "unlimited_concurrency" {
  command = plan

  variables {
    max_concurrency = null
  }

  assert {
    condition     = output.pool.slots == -1 && output.function.reserved_concurrency == null
    error_message = "max_concurrency = null: an unlimited pool (-1 slots, Airflow's infinite) and an unreserved function."
  }

  assert {
    condition     = output.source_system_name == "vendor"
    error_message = "source_system_name defaults to source_id."
  }
}

run "airflow_policy_invokes_the_function_and_starts_the_drain_loop" {
  command = plan

  assert {
    condition = jsondecode(output.airflow_policy_json) == {
      Version = "2012-10-17"
      Statement = [
        {
          Sid      = "InvokeIngestion"
          Effect   = "Allow"
          Action   = ["lambda:InvokeFunction"]
          Resource = ["arn:aws:lambda:eu-west-1:123456789012:function:bronze-api-vendor"]
        },
        {
          Sid      = "StartIngestion"
          Effect   = "Allow"
          Action   = ["states:StartExecution"]
          Resource = ["arn:aws:states:eu-west-1:123456789012:stateMachine:bronze-api-vendor-loop"]
        },
        {
          Sid      = "WatchIngestion"
          Effect   = "Allow"
          Action   = ["states:DescribeExecution"]
          Resource = ["arn:aws:states:eu-west-1:123456789012:execution:bronze-api-vendor-loop:*"]
        },
      ]
    }
    error_message = "The Airflow role may invoke the shared function, start the shared drain loop and watch its executions, nothing else."
  }
}

run "no_client_no_airflow_policy" {
  command = plan

  variables {
    client                    = null
    function                  = null
    create_function_role      = false
    create_state_machine_role = false
  }

  assert {
    condition     = output.airflow_policy_json == null && output.pool.name == "ingest__vendor"
    error_message = "Without a client there is nothing to invoke: no policy, but the pool still serves custom-ingestion pipelines."
  }
}

# --- Validation failures: each fails on the variable it is about ------------------------------

run "bad_kind" {
  command = plan

  variables {
    kind = "rest"
  }

  expect_failures = [var.kind]
}

run "client_needs_a_function" {
  command = plan

  variables {
    function = null
  }

  expect_failures = [var.function]
}

run "connection_is_db_only" {
  command = plan

  variables {
    connection = { dialect = "postgres", host = "db.example", database = "app" }
  }

  expect_failures = [var.connection]
}

run "db_networking_is_db_only" {
  command = plan

  variables {
    db = { vpc_id = "vpc-1", subnet_ids = ["subnet-1"], cidr_blocks = ["10.0.0.10/32"], port = 5432 }
  }

  expect_failures = [var.db]
}

run "state_machines_are_db_only" {
  command = plan

  variables {
    snapshot_state_machine = {}
    backfill_state_machine = {}
  }

  expect_failures = [var.snapshot_state_machine, var.backfill_state_machine]
}

run "client_is_api_only" {
  command = plan

  variables {
    kind = "db"
  }

  expect_failures = [var.client]
}

run "client_needs_base_url_and_paginator" {
  command = plan

  variables {
    client = { base_url = "https://api.vendor.example/v2/" }
  }

  expect_failures = [var.client]
}

run "client_rejects_unknown_keys" {
  command = plan

  variables {
    client = { base_url = "https://api.vendor.example/v2/", paginator = { type = "single_page" }, auht = {} }
  }

  expect_failures = [var.client]
}

run "client_needs_its_roles" {
  command = plan

  variables {
    create_function_role      = false
    create_state_machine_role = false
  }

  expect_failures = [var.create_function_role, var.create_state_machine_role]
}

run "source_id_has_no_double_underscore" {
  command = plan

  variables {
    source_id = "vendor__eu"
  }

  expect_failures = [var.source_id]
}

run "max_concurrency_is_a_whole_number" {
  command = plan

  variables {
    max_concurrency = 0
  }

  expect_failures = [var.max_concurrency]
}

run "writes_the_ingest_pool_import_file" {
  command = plan

  variables {
    dag_bucket = "airflow-dags"
    dag_prefix = "dags/vendor"
  }

  assert {
    condition = (
      aws_s3_object.ingest_pool[0].bucket == "airflow-dags"
      && aws_s3_object.ingest_pool[0].key == "dags/vendor/ingest__vendor.pools.json"
      && jsondecode(aws_s3_object.ingest_pool[0].content) == jsondecode(file("../../../tests/fixtures/pools/ingest__vendor.pools.json"))
    )
    error_message = "The ingest pool is written in the `airflow pools import` format: max_concurrency slots, deferred tasks counted."
  }
}

run "unlimited_ingest_pool_is_minus_one" {
  command = plan

  variables {
    dag_bucket      = "airflow-dags"
    max_concurrency = null
    function        = { image_uri = "123456789012.dkr.ecr.eu-west-1.amazonaws.com/api:v1" }
  }

  assert {
    condition     = jsondecode(aws_s3_object.ingest_pool[0].content)["ingest__vendor"].slots == -1
    error_message = "Unlimited ingest stays slots = -1."
  }
}

run "no_pool_file_without_a_dag_bucket" {
  command = plan

  assert {
    condition     = length(aws_s3_object.ingest_pool) == 0
    error_message = "Without a dag_bucket nothing is written."
  }
}

run "handoff_holds_what_the_other_repos_need" {
  command = plan

  assert {
    condition = (
      output.handoff.function_role.policy_json == output.function_role_policy_json
      && output.handoff.function_role.trust_principal == "lambda.amazonaws.com"
      && output.handoff.state_machine_role.policy_json == output.state_machine_role_policy_json
      && output.handoff.state_machine_role.trust_principal == "states.amazonaws.com"
    )
    error_message = "handoff holds both role policies and their trust principals."
  }

  assert {
    condition     = output.handoff.pool == { name = "ingest__vendor", slots = 2, include_deferred = true } && output.handoff.airflow_policy_json == output.airflow_policy_json
    error_message = "handoff holds the ingest pool and the Airflow policy JSON."
  }

  assert {
    condition     = jsonencode(output.handoff.secret_ids) == jsonencode(["ingest/vendor", "ingest/vendor-tenant"]) && length(output.handoff.security_group_ids) == 0
    error_message = "handoff holds the client's secret ids; an api function has no security groups."
  }
}
