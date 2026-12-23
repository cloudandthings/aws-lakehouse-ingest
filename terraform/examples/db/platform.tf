# A database source, end to end: a runnable reference of one data source file (its own state
# placeholders and terraform.tfvars; in a real deployment the file lives in the terraform/ root, one
# state per environment through env/<env>.tfvars). Read the files in this order; each explains what it does.
#
#   versions.tf, variables.tf   step 0: provider and the inputs that differ per environment
#   platform.tf                 step 1: the shared lakehouse platform (this file)
#   inventory.tf                step 2: the data source and one pipeline per table
#   outputs.tf                  step 3: what to inspect after `terraform plan` and hand over
#   tests/plan.tftest.hcl       an offline plan of all of it (mocked AWS)
#
# The API flavour of the same is ../api (it also shows a custom silver job). Concepts:
# docs/terraform.md. Before the first scheduled run, invoke the function with
# {"mode": "validate"} to check the database side (docs/db/preflight.md).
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
# source: that is how they learn where bronze lives (bucket_url) and which Glue job runs their
# silver (and, with a kms_key_arn here, which key their functions are granted). More data sources in the same environment are more module blocks with the same `lake`
# (terraform/README.md "Several sources, one platform").

module "platform" {
  source = "../../modules/lakehouse_platform"

  # Roles are off by default. Created here so the example applies on its own; production
  # passes existing ARNs from the IAM repo (existing_*_role_arn, docs/deployment.md).
  create_glue_role = true

  name_prefix        = var.name_prefix
  glue_artifacts_dir = var.glue_artifacts_dir # `mise run silver:package` output, uploaded to artifacts/glue/
  dag_bucket         = var.dag_bucket
}

# The image every db data source's function runs, pinned by digest (docs/orchestration/design.md
# O18). `mise run docker:push --db-repo` builds and pushes it and prints its tag, which you pass
# as image_tag (terraform/README.md "Deploying"). The lookup turns the tag into the
# digest it points at: a plan fails here, before anything changes, when the tag was never pushed,
# and a function changes only when its image does.
data "aws_ecr_image" "bronze_db" {
  repository_name = module.platform.db_repository_name
  image_tag       = var.image_tag
}

locals {
  bronze_db_image_uri = "${module.platform.db_repository_url}@${data.aws_ecr_image.bronze_db.image_digest}"
}

# Alarms (Lambda errors, failed state machines, failed snapshots and backfills) go here.
resource "aws_sns_topic" "alarms" {
  name = "${var.name_prefix}-ingest-alarms"
}

resource "aws_sns_topic_subscription" "alarm_email" {
  count = var.alarm_email == null ? 0 : 1

  topic_arn = aws_sns_topic.alarms.arn
  protocol  = "email"
  endpoint  = var.alarm_email
}
