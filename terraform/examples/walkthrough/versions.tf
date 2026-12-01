# STEP 0 — Terraform and the AWS provider. Nothing pipeline-specific here.

terraform {
  required_version = ">= 1.9"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }
  }

  # In real use keep state remote and locked: one state per environment (this whole folder).
  # backend "s3" {
  #   bucket       = "my-terraform-state"
  #   key          = "lake/walkthrough.tfstate"
  #   region       = "eu-west-1"
  #   use_lockfile = true
  # }
}

provider "aws" {
  region = var.region

  default_tags {
    tags = var.tags
  }
}
