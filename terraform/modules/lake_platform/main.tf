# The lake platform, once per environment: the lake bucket (bronze/, silver/, artifacts/),
# the ECR repositories, the Glue database `silver`, the Glue role(s) and the shared silver
# and maintenance Glue jobs. Every component is created or brought in (create_<x> or
# existing_<x>_name/_arn, exactly one); outputs are the same either way. Pipelines take
# the outputs; nothing here changes per source.

locals {
  repositories = merge(
    var.create_api_repository ? { api = "${var.name_prefix}-api-bronze" } : {},
    var.create_db_repository ? { db = "${var.name_prefix}-db-bronze" } : {},
  )
}

# --- ECR ----------------------------------------------------------------------------

resource "aws_ecr_repository" "this" {
  for_each = local.repositories

  name                 = each.value
  image_tag_mutability = "IMMUTABLE" # a function's image_uri must keep meaning the same image
  force_delete         = var.force_destroy

  image_scanning_configuration {
    scan_on_push = true
  }

  encryption_configuration {
    encryption_type = var.kms_key_arn == null ? "AES256" : "KMS"
    kms_key         = var.kms_key_arn
  }

  tags = var.tags
}

resource "aws_ecr_lifecycle_policy" "this" {
  for_each = aws_ecr_repository.this

  repository = each.value.name
  policy = jsonencode({
    rules = [{
      rulePriority = 1
      description  = "Keep the last ${var.ecr_keep_images} images"
      selection = {
        tagStatus   = "any"
        countType   = "imageCountMoreThan"
        countNumber = var.ecr_keep_images
      }
      action = { type = "expire" }
    }]
  })
}
