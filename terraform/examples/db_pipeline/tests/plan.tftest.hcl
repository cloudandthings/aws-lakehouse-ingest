# Offline plan of the whole example against a mocked AWS provider: no credentials needed.
# Behaviour is asserted in the modules' own tests; this proves the example wires together.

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
    defaults = { arn = "arn:aws:lambda:eu-west-1:123456789012:function:db-bronze-core-banking" }
  }
  mock_resource "aws_sfn_state_machine" {
    defaults = { arn = "arn:aws:states:eu-west-1:123456789012:stateMachine:sm" }
  }
}

# Bucket names are computed; give the mock the name the platform would create.
override_resource {
  target          = module.platform.aws_s3_bucket.lake[0]
  override_during = plan
  values          = { id = "test-lake", arn = "arn:aws:s3:::test-lake" }
}

variables {
  name_prefix        = "test"
  image_tag          = "v1"
  vpc_id             = "vpc-1"
  subnet_ids         = ["subnet-1"]
  db_cidr_blocks     = ["10.0.0.10/32"]
  dag_bucket         = "airflow-dags"
  glue_artifacts_dir = "../../modules/lake_platform/tests/fixtures/silver" # stands in for `mise run silver:package` output
}

run "plan" {
  command = plan

  assert {
    condition     = jsondecode(output.configs.core_banking).bucket_url == "s3://test-lake/bronze"
    error_message = "The source lands under the lake bucket's bronze/ prefix."
  }

  assert {
    condition     = jsondecode(output.configs.core_banking_parallel).pipeline_name == "core_banking_parallel"
    error_message = "Paged snapshots and windowed backfills run under their own pipeline_name."
  }

  assert {
    condition     = toset(keys(yamldecode(output.dags.core_banking))) == toset(["core_banking__incremental", "core_banking__branches_full", "core_banking__weekly_full", "core_banking__manual"])
    error_message = "One DAG per schedule group plus the manual DAG."
  }

  assert {
    condition     = jsondecode(output.silver_configs.core_banking.transactions) == jsondecode(file("../../../config/examples/silver/silver_core_banking_transactions.json"))
    error_message = "Silver configs are the example files (validated by mise run config:validate config/examples/*/*.json)."
  }

  assert {
    condition     = output.backfill_state_machine_arn != null
    error_message = "The windowed backfill state machine is on."
  }

  assert {
    condition     = keys(yamldecode(output.dags.iceberg_maintenance)) == ["iceberg_maintenance"] && output.airflow_policy_json.iceberg_maintenance != null
    error_message = "The platform's weekly maintenance DAG is rendered and checked with the pipelines' DAGs."
  }
}
