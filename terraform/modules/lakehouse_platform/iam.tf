# Glue roles: one for the silver and maintenance jobs by default, separable with
# create_maintenance_role / existing_maintenance_role_arn. A role this module creates gets
# exactly what its job needs; an existing role is used as is (nothing attached; the *_role_policy_json
# outputs are what the IAM repo attaches to it): docs/deployment.md "Lakehouse platform" lists what it must allow.

locals {
  # Created roles. The shared role also reads bronze (silver job); a separate maintenance
  # role only touches silver/ and the artifacts.
  glue_roles = merge(
    var.create_glue_role ? { silver = { name = "${var.name_prefix}-silver-glue", read_bronze = true } } : {},
    var.create_maintenance_role ? { maintenance = { name = "${var.name_prefix}-iceberg-maintenance", read_bronze = false } } : {},
  )

  # The two policy documents, whether or not a role is created: a created role gets its
  # document attached, and the *_role_policy_json outputs hand the same one to the IAM repo.
  glue_policies = {
    silver      = { read_bronze = true }
    maintenance = { read_bronze = false }
  }

  glue_role_arn = var.create_glue_role ? aws_iam_role.glue["silver"].arn : var.existing_glue_role_arn
  maintenance_role_arn = (
    var.create_maintenance_role ? aws_iam_role.glue["maintenance"].arn :
    var.existing_maintenance_role_arn != null ? var.existing_maintenance_role_arn : local.glue_role_arn
  )

  partition  = data.aws_partition.current.partition
  region     = data.aws_region.current.region
  account_id = data.aws_caller_identity.current.account_id
}

data "aws_region" "current" {}
data "aws_caller_identity" "current" {}

data "aws_iam_policy_document" "glue_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["glue.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "glue" {
  for_each = local.glue_roles

  name               = each.value.name
  assume_role_policy = data.aws_iam_policy_document.glue_assume.json
  tags               = var.tags
}

data "aws_iam_policy_document" "glue" {
  for_each = local.glue_policies

  statement {
    sid       = "ListLake"
    actions   = ["s3:ListBucket"]
    resources = [local.bucket_arn]
    condition {
      test     = "StringLike"
      variable = "s3:prefix"
      values = concat(
        each.value.read_bronze ? ["${var.bronze_prefix}/*"] : [],
        ["${var.silver_prefix}/*", "${var.artifacts_prefix}/*"],
      )
    }
  }

  dynamic "statement" {
    for_each = each.value.read_bronze ? [1] : []
    content {
      sid       = "ReadBronze"
      actions   = ["s3:GetObject"]
      resources = ["${local.bucket_arn}/${var.bronze_prefix}/*"]
    }
  }

  statement {
    sid       = "ReadArtifacts"
    actions   = ["s3:GetObject"]
    resources = ["${local.bucket_arn}/${var.artifacts_prefix}/*"]
  }

  # Iceberg writes data and metadata files; maintenance deletes expired and orphan ones.
  statement {
    sid       = "ReadWriteSilver"
    actions   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
    resources = ["${local.bucket_arn}/${var.silver_prefix}/*"]
  }

  # Iceberg's Glue catalog: the silver job creates and alters tables; maintenance lists
  # them and commits rewrites.
  statement {
    sid = "Catalog"
    actions = [
      "glue:GetDatabase",
      "glue:GetTable",
      "glue:GetTables",
      "glue:CreateTable",
      "glue:UpdateTable",
      "glue:DeleteTable",
    ]
    resources = [
      "arn:${local.partition}:glue:${local.region}:${local.account_id}:catalog",
      "arn:${local.partition}:glue:${local.region}:${local.account_id}:database/${local.database_name}",
      "arn:${local.partition}:glue:${local.region}:${local.account_id}:table/${local.database_name}/*",
    ]
  }

  statement {
    sid       = "Logs"
    actions   = ["logs:CreateLogGroup", "logs:CreateLogStream", "logs:PutLogEvents"]
    resources = ["arn:${local.partition}:logs:${local.region}:${local.account_id}:log-group:/aws-glue/*"]
  }

  statement {
    sid       = "Metrics"
    actions   = ["cloudwatch:PutMetricData"]
    resources = ["*"] # PutMetricData has no resource-level permissions
    condition {
      test     = "StringEquals"
      variable = "cloudwatch:namespace"
      values   = ["Glue"]
    }
  }

  dynamic "statement" {
    for_each = var.kms_key_arn == null ? [] : [var.kms_key_arn]
    content {
      sid       = "Kms"
      actions   = ["kms:Decrypt", "kms:GenerateDataKey"]
      resources = [statement.value]
    }
  }
}

resource "aws_iam_role_policy" "glue" {
  for_each = local.glue_roles

  name   = "lake"
  role   = aws_iam_role.glue[each.key].id
  policy = data.aws_iam_policy_document.glue[each.key].json
}
