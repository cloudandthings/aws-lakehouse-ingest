# The sample API source as one pipeline (kind = "api", docs/orchestration/design.md O8): tests/fixtures/configs/api/vendor.json,
# a mixed source with
#
#   orders_raw     incremental, sorted_ascending: every 15 min through the drain loop
#   countries_raw  snapshot endpoint: mode=full once a day
#
# and a silver table each (tests/fixtures/configs/silver/silver_vendor_*.json). Airflow runs it: one DAG per schedule
# group plus vendor__manual (backfills, ad hoc full reloads, silver re-runs for a past date),
# written to dag_bucket. A function needs its image in ECR, so the first apply is two-phase
# (see terraform/README.md).

module "platform" {
  source = "../../modules/lake_platform"

  # Roles are off by default. Created here so the example applies on its own; production
  # passes existing ARNs from the IAM repo (existing_*_role_arn, docs/deployment.md).
  create_glue_role = true

  name_prefix        = var.name_prefix
  glue_artifacts_dir = var.glue_artifacts_dir # `mise run silver:package` output
  dag_bucket         = var.dag_bucket         # the weekly maintenance DAG, next to the pipeline's
}

resource "aws_sns_topic" "alarms" {
  name = "${var.name_prefix}-bronze-alarms"
}

resource "aws_sns_topic_subscription" "alarm_email" {
  count = var.alarm_email == null ? 0 : 1

  topic_arn = aws_sns_topic.alarms.arn
  protocol  = "email"
  endpoint  = var.alarm_email
}

module "vendor" {
  source = "../../modules/pipeline"
  kind   = "api"

  # Roles are off by default. Created here so the example applies on its own; production
  # passes existing ARNs from the IAM repo (existing_*_role_arn, docs/deployment.md).
  create_function_role      = true
  create_state_machine_role = true

  source_id = "vendor"
  config    = jsondecode(file("${path.module}/../../../tests/fixtures/configs/api/vendor.json"))
  lake      = module.platform

  function      = { image_uri = "${module.platform.api_repository_url}:${var.image_tag}" }
  api           = { architecture = var.architecture }
  alarm_actions = [aws_sns_topic.alarms.arn]

  silver = {
    orders_raw    = { config = jsondecode(file("${path.module}/../../../tests/fixtures/configs/silver/silver_vendor_orders.json")) }
    countries_raw = { config = jsondecode(file("${path.module}/../../../tests/fixtures/configs/silver/silver_vendor_countries.json")) }
  }

  schedules = {
    incremental = { mode = "incremental", tables = ["orders_raw"], schedule = "*/15 * * * *", loop = true }
    daily_full  = { mode = "full", tables = ["countries_raw"], schedule = "0 2 * * *" }
  }

  dag_bucket = var.dag_bucket
}
