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
  mock_data "aws_ecr_repository" {
    defaults = { repository_url = "123456789012.dkr.ecr.eu-west-1.amazonaws.com/existing", arn = "arn:aws:ecr:eu-west-1:123456789012:repository/existing" }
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
    condition     = { for k, r in aws_ecr_repository.this : k => r.name } == { api = "test-api-bronze", db = "test-db-bronze" }
    error_message = "Created repositories are named <name_prefix>-api-bronze and <name_prefix>-db-bronze."
  }

  assert {
    condition     = aws_glue_catalog_database.silver[0].name == "silver" && output.database_name == "silver"
    error_message = "The created Glue database is `silver`: silver_glue.job writes there."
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

  assert {
    condition = (
      length(aws_s3_bucket_versioning.lake) == 1 &&
      length(aws_s3_bucket_server_side_encryption_configuration.lake) == 1 &&
      one(aws_s3_bucket_server_side_encryption_configuration.lake[0].rule).apply_server_side_encryption_by_default[0].sse_algorithm == "AES256"
    )
    error_message = "A created bucket is versioned and encrypted (SSE-S3 without kms_key_arn)."
  }

  assert {
    condition = {
      for r in aws_s3_bucket_lifecycle_configuration.lake[0].rule : r.filter[0].prefix => {
        transition = [for t in r.transition : { days = t.days, storage_class = t.storage_class }]
        expiration = length(r.expiration)
        abort      = r.abort_incomplete_multipart_upload[0].days_after_initiation
      }
      } == {
      "bronze/"    = { transition = [{ days = 30, storage_class = "INTELLIGENT_TIERING" }], expiration = 1, abort = 7 }
      "silver/"    = { transition = [], expiration = 1, abort = 7 }
      "artifacts/" = { transition = [], expiration = 1, abort = 7 }
    }
    error_message = "Lifecycle per O12: bronze tiers after 30 days, silver gets no transition, nothing expires a current object."
  }

  assert {
    condition = alltrue([
      for r in aws_s3_bucket_lifecycle_configuration.lake[0].rule :
      r.expiration[0].expired_object_delete_marker == true && r.noncurrent_version_expiration[0].noncurrent_days == 30
    ])
    error_message = "Expiration removes only expired delete markers and noncurrent versions (versioning is bucket-wide)."
  }

  assert {
    condition     = output.lifecycle_rules[1] == { id = "silver", prefix = "silver/", transition = null, noncurrent_version_expiration_days = 30, abort_incomplete_multipart_upload_days = 7, expired_object_delete_marker = true }
    error_message = "The required rules are output as data, for an existing bucket's owner to merge."
  }
}

run "bring_all" {
  command = plan

  variables {
    create_bucket                = false
    existing_bucket_name         = "test-lake"
    create_api_repository        = false
    existing_api_repository_name = "shared-api-bronze"
    create_db_repository         = false
    existing_db_repository_name  = "shared-db-bronze"
    create_database              = false
    existing_database_name       = "silver"
  }

  assert {
    condition     = length(aws_glue_catalog_database.silver) == 0 && output.database_name == run.create_all.database_name
    error_message = "An existing silver database is used as is."
  }

  assert {
    condition     = length(aws_ecr_repository.this) == 0 && output.api_repository_url != null && output.db_repository_url != null
    error_message = "Existing repositories are looked up, not created; their URLs are output."
  }

  assert {
    condition = (
      length(aws_s3_bucket.lake) == 0 &&
      length(aws_s3_bucket_lifecycle_configuration.lake) == 0 &&
      length(aws_s3_bucket_versioning.lake) == 0 &&
      length(aws_s3_bucket_server_side_encryption_configuration.lake) == 0 &&
      length(aws_s3_bucket_public_access_block.lake) == 0 &&
      length(aws_s3_bucket_ownership_controls.lake) == 0
    )
    error_message = "An existing bucket gets no bucket-level resources (lifecycle, versioning, encryption, access)."
  }

  assert {
    condition = (
      output.bucket == run.create_all.bucket &&
      output.bronze_root == run.create_all.bronze_root &&
      output.warehouse == run.create_all.warehouse &&
      output.artifacts_root == run.create_all.artifacts_root &&
      output.lifecycle_rules == run.create_all.lifecycle_rules
    )
    error_message = "Bucket outputs are the same whether the bucket is created or brought in."
  }
}

run "bucket_both_created_and_existing" {
  command = plan

  variables {
    existing_bucket_name = "other"
  }

  expect_failures = [var.create_bucket]
}

run "bucket_neither_created_nor_existing" {
  command = plan

  variables {
    create_bucket = false
  }

  expect_failures = [var.create_bucket]
}

run "api_repository_both_created_and_existing" {
  command = plan

  variables {
    existing_api_repository_name = "x"
  }

  expect_failures = [var.create_api_repository]
}

run "api_repository_neither_created_nor_existing" {
  command = plan

  variables {
    create_api_repository = false
  }

  expect_failures = [var.create_api_repository]
}

run "db_repository_both_created_and_existing" {
  command = plan

  variables {
    existing_db_repository_name = "x"
  }

  expect_failures = [var.create_db_repository]
}

run "db_repository_neither_created_nor_existing" {
  command = plan

  variables {
    create_db_repository = false
  }

  expect_failures = [var.create_db_repository]
}

run "database_both_created_and_existing" {
  command = plan

  variables {
    existing_database_name = "silver"
  }

  expect_failures = [var.create_database]
}

run "database_neither_created_nor_existing" {
  command = plan

  variables {
    create_database = false
  }

  expect_failures = [var.create_database]
}

run "database_existing_must_be_silver" {
  command = plan

  variables {
    create_database        = false
    existing_database_name = "lake_silver"
  }

  expect_failures = [var.existing_database_name]
}
