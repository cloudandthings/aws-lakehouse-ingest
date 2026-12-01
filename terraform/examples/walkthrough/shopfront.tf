# STEP 3a — the API source "shopfront", from its folder sources/shopfront/.
#
# One module block = one source = (on apply):
#   - a Lambda function bronze-api-shopfront running the bronze_api image, its config in the
#     CONFIG_JSON environment variable (rendered from bronze.yaml + tables/*/bronze.yaml)
#   - its IAM role (S3 on bronze/shopfront/, Secrets Manager on the secret bronze.yaml names)
#   - the drain-loop state machine (because orders is incremental; the incremental DAG starts
#     it because its group has loop: true) and alarms
#   - one silver config per tables/*/silver.yaml, run by the platform's shared Glue job
#   - the DAG file dags/shopfront.yaml in dag_bucket (from schedules.yaml)
# Nothing in a source is shared with another source except the platform.

module "shopfront" {
  source = "../../modules/pipeline_api"

  # Roles are off by default. Created here so the example applies on its own; production
  # passes existing ARNs from the IAM repo (existing_*_role_arn, docs/deployment.md).
  create_function_role      = true
  create_state_machine_role = true

  # The id everything is named from: bronze/shopfront/..., silver.shopfront__<table>, DAGs
  # shopfront__<group>, pool silver__shopfront. ^[a-z][a-z0-9_]*$, no "__".
  source_id = "shopfront"

  # The folder with bronze.yaml, schedules.yaml and tables/<table>/{bronze,silver}.yaml.
  config_dir = "${path.module}/sources/shopfront"

  lake      = module.platform
  image_uri = "${module.platform.api_repository_url}:${var.api_image_tag}"

  # Function settings have defaults (terraform/README.md); set what you need.
  memory_mb     = 1536
  alarm_actions = [aws_sns_topic.alarms.arn]

  dag_bucket = var.dag_bucket

  # Per-environment overrides, merged over the folder (uncomment to try):
  #   schedules = { incremental = { schedule = "@hourly" } }   # one attribute of one group
  #   config    = { client = { base_url = "https://sandbox.shopfront.example/v1/", ... } }
  #               (a top-level key replaces bronze.yaml's whole `client`)
}
