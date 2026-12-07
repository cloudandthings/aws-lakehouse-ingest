terraform {
  required_version = ">= 1.9"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }
  }

  # State is remote and locked. Fill in your state bucket and its region (a backend block cannot
  # read variables), or pass them at init: terraform init -backend-config=bucket=... -backend-config=region=...
  # Until then `terraform init` fails on the placeholders, on purpose: a copied example never
  # falls back to local state. The `mise run tf:*` tasks initialise with -backend=false.
  backend "s3" {
    bucket       = "REPLACE-ME-terraform-state-bucket"
    key          = "lake/api.tfstate"
    region       = "REPLACE-ME-state-bucket-region"
    use_lockfile = true
  }
}

provider "aws" {
  region = var.region

  default_tags {
    tags = var.tags
  }
}
