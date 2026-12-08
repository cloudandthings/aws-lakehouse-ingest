# One provider, pointed at the environment's account and region by the var file. assume_role_arn
# is the role Terraform assumes in that account (the pipeline's credentials only need to be allowed
# to assume it); null uses the credentials as they are, for a laptop already signed in to the account.
provider "aws" {
  region = var.region

  dynamic "assume_role" {
    for_each = var.assume_role_arn == null ? [] : [var.assume_role_arn]
    content {
      role_arn = assume_role.value
    }
  }

  default_tags {
    tags = var.tags
  }
}
