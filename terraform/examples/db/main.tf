# The sample database source as one pipeline (kind = "db", docs/orchestration/design.md O8):
# tests/fixtures/configs/db/core_banking.json with
#
#   transactions  (cursor, keyset) incremental every 30 min through the drain loop, and a weekly
#                 paged snapshot (plan -> Map over pages -> finalize) on the parallel function
#   branches      (no cursor: a snapshot table) mode=full once a day
#
# and a silver table each (tests/fixtures/configs/silver/silver_core_banking_*.json). The parallel function also has
# the windowed-backfill state machine: trigger core_banking__manual with mode=backfill and
# windows=12 (tables defaults to transactions, the only incremental table) to run it and then
# silver.
#
# A function needs its image in ECR, so the first apply is two-phase (see terraform/README.md).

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
  name = "${var.name_prefix}-bronze-db-alarms"
}

resource "aws_sns_topic_subscription" "alarm_email" {
  count = var.alarm_email == null ? 0 : 1

  topic_arn = aws_sns_topic.alarms.arn
  protocol  = "email"
  endpoint  = var.alarm_email
}

module "core_banking" {
  source = "../../modules/pipeline"
  kind   = "db"

  # Roles are off by default. Created here so the example applies on its own; production
  # passes existing ARNs from the IAM repo (existing_*_role_arn, docs/deployment.md).
  create_function_role      = true
  create_state_machine_role = true

  source_id = "core_banking"
  config    = jsondecode(file("${path.module}/../../../tests/fixtures/configs/db/core_banking.json"))
  lake      = module.platform

  function = { image_uri = "${module.platform.db_repository_url}:${var.image_tag}" }
  db = {
    vpc_id      = var.vpc_id
    subnet_ids  = var.subnet_ids
    cidr_blocks = var.db_cidr_blocks
    # The windowed-backfill state machine (see above).
    backfill_state_machine = true
  }
  alarm_actions = [aws_sns_topic.alarms.arn]

  silver = {
    transactions = { config = jsondecode(file("${path.module}/../../../tests/fixtures/configs/silver/silver_core_banking_transactions.json")) }
    branches     = { config = jsondecode(file("${path.module}/../../../tests/fixtures/configs/silver/silver_core_banking_branches.json")) }
  }

  schedules = {
    # A snapshot table cannot run incremental: each group names its tables.
    incremental   = { mode = "incremental", tables = ["transactions"], schedule = "*/30 * * * *", loop = true }
    branches_full = { mode = "full", tables = ["branches"], schedule = "0 3 * * *", timezone = "Africa/Johannesburg" }
    weekly_full   = { mode = "full", tables = ["transactions"], schedule = "0 4 * * 0", page_size = 500000 }
  }

  dag_bucket = var.dag_bucket
}
