# Offline plan of the whole walkthrough against a mocked AWS provider: no credentials needed.
# `mise run tf:test` runs it; `mise run tf:configs` also pushes its planned outputs through
# config.py and loads the DAGs into Airflow.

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
    defaults = { arn = "arn:aws:lambda:eu-west-1:123456789012:function:fn" }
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
  name_prefix              = "test"
  glue_artifacts_dir       = "../../modules/lake_platform/tests/fixtures/silver" # stands in for `mise run silver:package` output
  dag_bucket               = "airflow-dags"
  api_image_tag            = "v1"
  db_image_tag             = "v1"
  vpc_id                   = "vpc-1"
  subnet_ids               = ["subnet-1"]
  inventory_db_cidr_blocks = ["10.0.0.10/32"]
}

run "plan" {
  command = plan

  assert {
    condition = (
      [for r in jsondecode(output.configs.shopfront).resources : r.name] == ["orders", "products"]
      && [for t in jsondecode(output.configs.inventory).tables : t.name] == ["stock_movements", "warehouses"]
    )
    error_message = "Each tables/<name>/ folder is one resource or table."
  }

  assert {
    condition     = jsondecode(output.configs.inventory).bucket_url == "s3://test-lake/bronze" && jsondecode(output.configs.inventory).dataset_name == "inventory"
    error_message = "Terraform sets bucket_url (the lake's bronze root) and dataset_name (the source_id)."
  }

  assert {
    condition = (
      toset(keys(yamldecode(output.dags.shopfront))) == toset(["shopfront__incremental", "shopfront__daily_full", "shopfront__manual"])
      && toset(keys(yamldecode(output.dags.inventory))) == toset(["inventory__incremental", "inventory__nightly_full", "inventory__manual"])
    )
    error_message = "One DAG per schedules.yaml group, plus the manual DAG."
  }

  assert {
    condition     = jsondecode(output.silver_configs.inventory.stock_movements).source_id == "inventory" && jsondecode(output.silver_configs.inventory.stock_movements).kind == "db"
    error_message = "source_id, table and kind are filled into each silver.yaml."
  }

  assert {
    condition     = output.pools == ["silver__shopfront", "silver__inventory"]
    error_message = "One Airflow pool per source."
  }
}
