# STEP 1 — the lake platform: created ONCE per environment, shared by every source.
#
# module "platform" creates (see terraform/README.md "The lake platform"):
#   - the lake bucket, with prefixes bronze/, silver/, artifacts/
#   - two ECR repositories: one for the bronze_api image, one for bronze_db
#   - the Glue database `silver` and a Glue role
#   - the shared silver Glue job (runs every table's silver.yaml) and the Iceberg maintenance job
#   - the weekly maintenance DAG, written to dag_bucket beside the sources' DAGs
#
# Each pipeline block below takes `lake = module.platform`: that is how a source learns where
# bronze lives (bucket_url), which Glue job runs its silver, and so on. The `lake` object also
# carries the Glue job defaults (glue_job_defaults: Glue 6.0, G.1X x 2) and the arguments every
# silver-reading job shares (common_arguments), so a source's own custom silver job is built
# exactly like the shared one.

module "platform" {
  source = "../../modules/lake_platform"

  # Roles are off by default. Created here so the example applies on its own; production
  # passes existing ARNs from the IAM repo (existing_*_role_arn, docs/deployment.md).
  create_glue_role = true

  name_prefix        = var.name_prefix
  glue_artifacts_dir = var.glue_artifacts_dir # uploaded to artifacts/glue/
  dag_bucket         = var.dag_bucket

  # Every component can be created (default) or brought in, e.g. an existing bucket:
  #   create_bucket        = false
  #   existing_bucket_name = "my-existing-lake"
}

# Alarms from both sources (Lambda errors, failed state machines, broken API pages) go here.
resource "aws_sns_topic" "alarms" {
  name = "${var.name_prefix}-ingest-alarms"
}

resource "aws_sns_topic_subscription" "alarm_email" {
  count = var.alarm_email == null ? 0 : 1

  topic_arn = aws_sns_topic.alarms.arn
  protocol  = "email"
  endpoint  = var.alarm_email
}
