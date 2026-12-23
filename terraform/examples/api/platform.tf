# An API source, end to end: a runnable reference of one data source file (its own state
# placeholders and terraform.tfvars; in a real deployment the file lives in the terraform/ root, one
# state per environment through env/<env>.tfvars). Read the files in this order; each explains what it does.
#
#   versions.tf, variables.tf   step 0: provider and the inputs that differ per environment
#   platform.tf                 step 1: the shared lakehouse platform (this file)
#   shopfront.tf                step 2: the data source and one pipeline per table
#   glue/shopfront_customers.py         the custom silver job one of its pipelines runs on
#   outputs.tf                  step 3: what to inspect after `terraform plan` and hand over
#   tests/plan.tftest.hcl       an offline plan of all of it (mocked AWS)
#
# The database flavour of the same is ../db. Concepts: docs/terraform.md.
#
# A function needs its image in ECR before it can be created, so the first apply is two-phase:
# the platform alone, then `mise run docker:push`, then everything (terraform/README.md).

# STEP 1 — the lakehouse platform: created ONCE per root (the terraform/ root: once per environment), shared by every source.
#
# module "platform" creates (terraform/README.md "The lakehouse platform"):
#   - the lake bucket, with prefixes bronze/, silver/, artifacts/
#   - two ECR repositories: one for the bronze_api image, one for bronze_db
#   - the Glue database `silver` and a Glue role
#   - the shared silver Glue job (runs every table's silver config) and the Iceberg maintenance job
#   - the weekly maintenance DAG, written to dag_bucket beside the sources' DAGs
#
# Every data source takes `lake = module.platform`, and its pipelines get it through the data
# source: that is how they learn where bronze lives (bucket_url), which Glue job runs their
# silver, and the Glue defaults and arguments a custom silver job shares with the shared one.
# With a kms_key_arn here, each data source also grants its functions that key: no need to
# repeat it in the data source's kms_key_arns.
# More data sources in the same environment are more module blocks with the same `lake` (terraform/README.md "Several sources, one platform").

module "platform" {
  source = "../../modules/lakehouse_platform"

  # Roles are off by default. Created here so the example applies on its own; production
  # passes existing ARNs from the IAM repo (existing_*_role_arn, docs/deployment.md).
  create_glue_role = true

  name_prefix        = var.name_prefix
  glue_artifacts_dir = var.glue_artifacts_dir # `mise run silver:package` output, uploaded to artifacts/glue/
  dag_bucket         = var.dag_bucket

  # Every component can be created (default) or brought in, e.g. an existing bucket:
  #   create_bucket        = false
  #   existing_bucket_name = "my-existing-lake"
}

# The image every api data source's function runs, pinned by digest (docs/orchestration/design.md
# O18). `mise run docker:push --api-repo` builds and pushes it and prints its tag, which you pass
# as image_tag (terraform/README.md "Deploying"). The lookup turns the tag into the
# digest it points at: a plan fails here, before anything changes, when the tag was never pushed,
# and a function changes only when its image does.
data "aws_ecr_image" "bronze_api" {
  repository_name = module.platform.api_repository_name
  image_tag       = var.image_tag
}

locals {
  bronze_api_image_uri = "${module.platform.api_repository_url}@${data.aws_ecr_image.bronze_api.image_digest}"
}

# Alarms (Lambda errors, failed state machines, broken API pages) go here.
resource "aws_sns_topic" "alarms" {
  name = "${var.name_prefix}-ingest-alarms"
}

resource "aws_sns_topic_subscription" "alarm_email" {
  count = var.alarm_email == null ? 0 : 1

  topic_arn = aws_sns_topic.alarms.arn
  protocol  = "email"
  endpoint  = var.alarm_email
}
