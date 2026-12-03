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
    defaults = { arn = "arn:aws:lambda:eu-west-1:123456789012:function:bronze-api-shopfront" }
  }
  mock_resource "aws_sfn_state_machine" {
    defaults = { arn = "arn:aws:states:eu-west-1:123456789012:stateMachine:bronze-api-shopfront-loop" }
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
  dag_bucket         = "airflow-dags"
  glue_artifacts_dir = "../../modules/lake_platform/tests/fixtures/silver" # stands in for `mise run silver:package` output
}

run "plan" {
  command = plan

  assert {
    condition     = jsondecode(output.configs.shopfront).bucket_url == "s3://test-lake/bronze" && jsondecode(output.configs.shopfront).dataset_name == "shopfront"
    error_message = "Terraform sets bucket_url (the lake's bronze root) and dataset_name (the source_id)."
  }

  assert {
    condition     = jsondecode(output.configs.shopfront).client.base_url == "https://api.shopfront.example/v1/"
    error_message = "The per-environment base_url reaches the config."
  }

  assert {
    condition     = toset(keys(yamldecode(output.dags.shopfront))) == toset(["shopfront__incremental", "shopfront__daily_full", "shopfront__manual"])
    error_message = "One DAG per schedule group, plus the manual DAG."
  }

  assert {
    condition     = yamldecode(output.dags.shopfront).shopfront__incremental.tasks[1].operator == "airflow.providers.amazon.aws.operators.step_function.StepFunctionStartExecutionOperator"
    error_message = "The incremental group ingests through the drain loop."
  }

  assert {
    condition     = output.silver_jobs.shopfront == { orders = "test-silver", products = "test-silver", customers = "silver-shopfront" }
    error_message = "orders and products run on the shared job, customers on the source's custom job."
  }

  assert {
    condition     = jsondecode(output.silver_configs.shopfront.orders).source_id == "shopfront" && jsondecode(output.silver_configs.shopfront.orders).kind == "api"
    error_message = "source_id, table and kind are filled into each silver config."
  }

  assert {
    condition     = keys(yamldecode(output.dags.iceberg_maintenance)) == ["iceberg_maintenance"] && output.airflow_policy_json.iceberg_maintenance != null
    error_message = "The platform's weekly maintenance DAG is rendered and checked with the pipelines' DAGs."
  }
}
