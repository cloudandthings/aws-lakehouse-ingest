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
    defaults = { arn = "arn:aws:lambda:eu-west-1:123456789012:function:bronze-api-vendor" }
  }
  mock_resource "aws_sfn_state_machine" {
    defaults = { arn = "arn:aws:states:eu-west-1:123456789012:stateMachine:bronze-api-vendor-loop" }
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
    condition     = jsondecode(output.configs.vendor).bucket_url == "s3://test-lake/bronze" && jsondecode(output.configs.vendor).dataset_name == "vendor"
    error_message = "The source lands under the lake's bronze/, in the dataset silver reads."
  }

  assert {
    condition     = toset(keys(yamldecode(output.dags.vendor))) == toset(["vendor__incremental", "vendor__daily_full", "vendor__manual"])
    error_message = "The mixed source renders an incremental DAG, a daily full DAG and the manual DAG."
  }

  assert {
    condition     = jsondecode(output.silver_configs.vendor.countries_raw) == merge(jsondecode(file("../../../config/examples/silver/silver_vendor_countries.json")), { source_id = "vendor", table = "countries_raw", kind = "api" })
    error_message = "Silver configs are the example files (validated by mise run config:validate config/examples/*/*.json)."
  }

  assert {
    condition     = yamldecode(output.dags.vendor).vendor__incremental.tasks[2].job_name == "test-silver"
    error_message = "Silver runs on the platform's shared job."
  }

  assert {
    condition     = output.airflow_policy_json.vendor != null
    error_message = "The example outputs the Airflow role's policy."
  }

  assert {
    condition     = keys(yamldecode(output.dags.iceberg_maintenance)) == ["iceberg_maintenance"] && output.airflow_policy_json.iceberg_maintenance != null
    error_message = "The platform's weekly maintenance DAG is rendered and checked with the pipelines' DAGs."
  }
}
