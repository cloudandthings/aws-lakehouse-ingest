# Offline: mocked AWS provider, plan only. One db table as a pipeline on a data source built by
# the data_source module: with the paged-snapshot and windowed-backfill state machines (the first
# run) and without them (the second), with the repo's sample config.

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
  # The data source (first runs): the connection of the sample config.
  source_id                 = "core_banking"
  kind                      = "db"
  connection                = jsondecode(file("../../../tests/fixtures/configs/db/core_banking.json")).connection
  function                  = { image_uri = "123456789012.dkr.ecr.eu-west-1.amazonaws.com/db:v1" }
  max_concurrency           = 2
  create_function_role      = true
  create_state_machine_role = true
  db = {
    vpc_id      = "vpc-1"
    subnet_ids  = ["subnet-1"]
    cidr_blocks = ["10.0.0.10/32"]
  }
  lake = {
    bucket                      = "bronze-bucket"
    bronze_root                 = "s3://bronze-bucket/bronze"
    warehouse                   = "s3://bronze-bucket/silver"
    artifacts_root              = "s3://bronze-bucket/artifacts"
    silver_job_name             = "acme-silver"
    glue_role_arn               = "arn:aws:iam::123456789012:role/acme-silver-glue"
    silver_glue_zip             = "s3://bronze-bucket/artifacts/glue/silver_glue.zip"
    glue_security_configuration = null
    common_arguments            = { "--warehouse" = "s3://bronze-bucket/silver" }
    glue_job_defaults = {
      glue_version      = "6.0"
      worker_type       = "G.1X"
      number_of_workers = 2
      command           = "glueetl"
      python_version    = "3"
    }
  }

  # The pipeline: the sample's transactions table (a cursor table), without its name.
  name = "transactions"
  bronze = {
    standard = {
      for k, v in jsondecode(file("../../../tests/fixtures/configs/db/core_banking.json")).tables[0] : k => v if k != "name"
    }
  }
  silver = { config = jsondecode(file("../../../tests/fixtures/configs/silver/silver_core_banking_transactions.json")) }
}

run "data_source" {
  command = plan

  module {
    source = "../data_source"
  }

  variables {
    snapshot_state_machine = {}
    backfill_state_machine = {}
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
}

run "data_source_without_state_machines" {
  command = plan

  module {
    source = "../data_source"
  }
}

# --- The bronze configs: the pipeline's and its _parallel one -----------------------------------

run "renders_the_bronze_config" {
  command = plan

  variables {
    data_source = run.data_source
  }

  # The fixture is what tf:configs' checks validate with config.py (tests/orchestration/test_airflow.py).
  assert {
    condition     = jsondecode(output.bronze_config) == jsondecode(file("../../../tests/fixtures/configs/db/core_banking__transactions.json"))
    error_message = "One table named after the pipeline, dlt pipeline name <source_id>__<name>, the data source's connection with its secret references unresolved, bucket_url the lake's bronze root, dataset_name the source_id."
  }
}

run "renders_the_parallel_bronze_config" {
  command = plan

  variables {
    data_source = run.data_source
  }

  assert {
    condition     = jsondecode(output.parallel_bronze_config).pipeline_name == "core_banking__transactions_parallel"
    error_message = "Paged snapshots and windowed backfills run under <source_id>__<name>_parallel, never the incremental's dlt pipeline name."
  }

  assert {
    condition = (
      { for k, v in jsondecode(output.parallel_bronze_config) : k => v if k != "pipeline_name" }
      == { for k, v in jsondecode(file("../../../tests/fixtures/configs/db/core_banking__transactions.json")) : k => v if k != "pipeline_name" }
    )
    error_message = "Otherwise the _parallel config is the pipeline's bronze config."
  }
}

# --- page_size: a paged snapshot on the data source's snapshot state machine ---------------------

run "page_size_needs_the_snapshot_state_machine" {
  command = plan

  variables {
    data_source = run.data_source_without_state_machines
    schedule    = { cron = "@weekly", mode = "full", page_size = 500000 }
  }

  expect_failures = [var.schedule]
}

run "extra_page_size_needs_the_snapshot_state_machine" {
  command = plan

  variables {
    data_source     = run.data_source_without_state_machines
    extra_schedules = { weekly_full = { cron = "@weekly", mode = "full", page_size = 500000 } }
  }

  expect_failures = [var.extra_schedules]
}

run "page_size_is_a_full_snapshot" {
  command = plan

  variables {
    data_source = run.data_source
    schedule    = { cron = "@hourly", mode = "incremental", page_size = 500000 }
  }

  expect_failures = [var.schedule]
}

run "extra_page_size_is_a_full_snapshot" {
  command = plan

  variables {
    data_source     = run.data_source
    extra_schedules = { hourly = { cron = "@hourly", mode = "incremental", page_size = 500000 } }
  }

  expect_failures = [var.extra_schedules]
}

run "page_size_is_a_positive_whole_number" {
  command = plan

  variables {
    data_source = run.data_source
    schedule    = { cron = "@weekly", mode = "full", page_size = 0 }
  }

  expect_failures = [var.schedule]
}

run "extra_page_size_is_a_positive_whole_number" {
  command = plan

  variables {
    data_source     = run.data_source
    extra_schedules = { weekly_full = { cron = "@weekly", mode = "full", page_size = 2.5 } }
  }

  expect_failures = [var.extra_schedules]
}

run "page_size_on_a_data_source_with_the_snapshot_state_machine" {
  command = plan

  variables {
    data_source     = run.data_source
    schedule        = { cron = "@weekly", mode = "full", page_size = 500000 }
    extra_schedules = { monthly = { cron = "@monthly", mode = "full", page_size = 100000 } }
  }

  assert {
    condition     = output.schedule.page_size == 500000 && output.extra_schedules.monthly.page_size == 100000
    error_message = "page_size is accepted on a full schedule of a data source with the snapshot state machine."
  }
}
