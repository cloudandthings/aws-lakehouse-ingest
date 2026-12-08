# ECR repositories for the bronze_api and bronze_db images.

locals {
  repositories = merge(
    var.create_api_repository ? { api = "${var.name_prefix}-bronze-api" } : {},
    var.create_db_repository ? { db = "${var.name_prefix}-bronze-db" } : {},
  )
  existing_repositories = merge(
    var.create_api_repository ? {} : { api = var.existing_api_repository_name },
    var.create_db_repository ? {} : { db = var.existing_db_repository_name },
  )

  repository_name = merge(local.repositories, local.existing_repositories)
  repository_url = merge(
    { for k, r in aws_ecr_repository.this : k => r.repository_url },
    { for k, r in data.aws_ecr_repository.existing : k => r.repository_url },
  )
  repository_arn = merge(
    { for k, r in aws_ecr_repository.this : k => r.arn },
    { for k, r in data.aws_ecr_repository.existing : k => r.arn },
  )
}

data "aws_ecr_repository" "existing" {
  for_each = local.existing_repositories

  name = each.value
}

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
