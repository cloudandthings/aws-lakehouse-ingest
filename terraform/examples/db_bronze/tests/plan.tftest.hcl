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
}

# Bucket names are computed; give the mock the name the platform would create.
override_resource {
  target          = module.platform.aws_s3_bucket.lake[0]
  override_during = plan
  values          = { id = "test-lake", arn = "arn:aws:s3:::test-lake" }
}

variables {
  name_prefix    = "test"
  image_tag      = "v1"
  vpc_id         = "vpc-1"
  subnet_ids     = ["subnet-1"]
  db_cidr_blocks = ["10.0.0.10/32"]
}

run "plan" {
  command = plan

  assert {
    condition     = output.bronze_root == "s3://test-lake/bronze"
    error_message = "Sources land under the lake bucket's bronze/ prefix."
  }

  assert {
    condition     = jsonencode(output.grants.core_banking.s3_data_urls) == jsonencode(["s3://test-lake/bronze/core_banking"])
    error_message = "core_banking must be granted its dataset under the platform bucket."
  }

  assert {
    condition     = jsondecode(output.configs.core_banking_snapshot).pipeline_name == "core_banking_snapshot"
    error_message = "The snapshot function's rendered config has its own pipeline_name."
  }
}
