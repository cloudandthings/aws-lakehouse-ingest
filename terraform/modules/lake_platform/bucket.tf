# The lake bucket: bronze/ (dlt), silver/ (Iceberg), artifacts/ (Glue scripts and zip).
#
# Bucket-level settings (versioning, encryption, lifecycle, access) only on a bucket this
# module creates. An S3 bucket has one lifecycle configuration and Terraform replaces it
# whole, so touching an existing bucket's would delete other teams' rules. The required
# rules are output as data (lifecycle_rules) to merge wherever that bucket is managed.

locals {
  bucket     = var.create_bucket ? aws_s3_bucket.lake[0].id : var.existing_bucket_name
  bucket_arn = "arn:${data.aws_partition.current.partition}:s3:::${local.bucket}"

  # The required rules, one per prefix (docs/deployment.md "Lake bucket lifecycle").
  # Versioning is bucket-wide (artifacts/ needs it for rollback), so every prefix expires
  # noncurrent versions: those are objects dlt or Iceberg already deleted or replaced,
  # never a current one. No rule expires or archives a current object under silver/.
  lifecycle_rules = [
    {
      id                                     = "bronze"
      prefix                                 = "${var.bronze_prefix}/"
      transition                             = { days = 30, storage_class = "INTELLIGENT_TIERING" } # never expire: bronze is the replayable source of truth
      noncurrent_version_expiration_days     = var.noncurrent_version_days
      abort_incomplete_multipart_upload_days = 7
      expired_object_delete_marker           = true
    },
    {
      id                                     = "silver"
      prefix                                 = "${var.silver_prefix}/"
      transition                             = null
      noncurrent_version_expiration_days     = var.noncurrent_version_days
      abort_incomplete_multipart_upload_days = 7
      expired_object_delete_marker           = true
    },
    {
      id                                     = "artifacts"
      prefix                                 = "${var.artifacts_prefix}/"
      transition                             = null
      noncurrent_version_expiration_days     = var.noncurrent_version_days # the rollback window for a bad deploy
      abort_incomplete_multipart_upload_days = 7
      expired_object_delete_marker           = true
    },
  ]
}

data "aws_partition" "current" {}

resource "aws_s3_bucket" "lake" {
  count = var.create_bucket ? 1 : 0

  bucket        = "${var.name_prefix}-lake"
  force_destroy = var.force_destroy
  tags          = var.tags
}

resource "aws_s3_bucket_ownership_controls" "lake" {
  count = var.create_bucket ? 1 : 0

  bucket = aws_s3_bucket.lake[0].id
  rule {
    object_ownership = "BucketOwnerEnforced"
  }
}

resource "aws_s3_bucket_public_access_block" "lake" {
  count = var.create_bucket ? 1 : 0

  bucket                  = aws_s3_bucket.lake[0].id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "lake" {
  count = var.create_bucket ? 1 : 0

  bucket = aws_s3_bucket.lake[0].id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm     = var.kms_key_arn == null ? "AES256" : "aws:kms"
      kms_master_key_id = var.kms_key_arn
    }
    bucket_key_enabled = var.kms_key_arn != null
  }
}

resource "aws_s3_bucket_versioning" "lake" {
  count = var.create_bucket ? 1 : 0

  bucket = aws_s3_bucket.lake[0].id
  versioning_configuration {
    status = "Enabled"
  }
}

# silver/ (and any other Iceberg prefix, gold's included): NO expiration and NO transition
# rules, ever. Iceberg owns these files: deleting or archiving a data or metadata file
# corrupts the table. Retention is expire_snapshots / remove_orphan_files in the
# iceberg_maintenance job (docs/silver/maintenance.md). Expiring noncurrent versions is
# safe: Iceberg already deleted those objects.
resource "aws_s3_bucket_lifecycle_configuration" "lake" {
  count = var.create_bucket ? 1 : 0

  bucket = aws_s3_bucket.lake[0].id

  # Noncurrent version expiration needs versioning in place first.
  depends_on = [aws_s3_bucket_versioning.lake]

  dynamic "rule" {
    for_each = local.lifecycle_rules
    content {
      id     = rule.value.id
      status = "Enabled"

      filter {
        prefix = rule.value.prefix
      }

      dynamic "transition" {
        for_each = rule.value.transition == null ? [] : [rule.value.transition]
        content {
          days          = transition.value.days
          storage_class = transition.value.storage_class
        }
      }

      noncurrent_version_expiration {
        noncurrent_days = rule.value.noncurrent_version_expiration_days
      }

      expiration {
        expired_object_delete_marker = rule.value.expired_object_delete_marker
      }

      abort_incomplete_multipart_upload {
        days_after_initiation = rule.value.abort_incomplete_multipart_upload_days
      }
    }
  }
}
