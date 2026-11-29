# Offline: mocked AWS provider, plan only. Two variants of one environment: everything
# created ("create_all") and everything brought in ("bring_all"). Outputs must have the
# same shape either way.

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

override_resource {
  target          = aws_s3_bucket.lake[0]
  override_during = plan
  values          = { id = "test-lake", arn = "arn:aws:s3:::test-lake" }
}

variables {
  name_prefix = "test"
}

run "create_all" {
  command = plan

  assert {
    condition     = aws_s3_bucket.lake[0].bucket == "test-lake"
    error_message = "A created lake bucket is named <name_prefix>-lake."
  }

  assert {
    condition = (
      output.bucket == "test-lake" &&
      output.bronze_root == "s3://test-lake/bronze" &&
      output.warehouse == "s3://test-lake/silver" &&
      output.artifacts_root == "s3://test-lake/artifacts"
    )
    error_message = "Prefix roots are s3://<bucket>/<prefix>."
  }
}
