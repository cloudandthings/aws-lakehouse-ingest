# The lake bucket: bronze/ (dlt), silver/ (Iceberg), artifacts/ (Glue scripts and zip).

locals {
  bucket = var.create_bucket ? aws_s3_bucket.lake[0].id : var.existing_bucket_name
}

resource "aws_s3_bucket" "lake" {
  count = var.create_bucket ? 1 : 0

  bucket        = "${var.name_prefix}-lake"
  force_destroy = var.force_destroy
  tags          = var.tags
}
