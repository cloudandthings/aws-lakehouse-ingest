# STEP 3a — the API source "shopfront", from its folder sources/shopfront/.
#
# One module block = one source = (on apply):
#   - a Lambda function bronze-api-shopfront running the bronze_api image, its config in the
#     CONFIG_JSON environment variable (rendered from bronze.yaml + tables/*/bronze.yaml)
#   - the function's IAM role (S3 on bronze/shopfront/, Secrets Manager on the secret
#     bronze.yaml names)
#   - the drain-loop state machine (because orders is incremental; the incremental DAG starts
#     it because its group has loop: true), its IAM role (invoke the function) and alarms
#   - one silver config per tables/*/silver.yaml, run by the platform's shared Glue job
#   - the DAG file dags/shopfront.yaml in dag_bucket (from schedules.yaml)
# Nothing in a source is shared with another source except the platform.

module "shopfront" {
  source = "../../modules/pipeline"

  # api: a REST API source (the bronze_api function). The kind decides the config's shape
  # (`resources`) and which of the `api` / `db` objects applies.
  kind = "api"

  # Roles are off by default. Created here so the example applies on its own; production
  # passes existing ARNs from the IAM repo (existing_*_role_arn, docs/deployment.md).
  create_function_role      = true
  create_state_machine_role = true

  # The id everything is named from: bronze/shopfront/..., silver.shopfront__<table>, DAGs
  # shopfront__<group>, pool silver__shopfront. ^[a-z][a-z0-9_]*$, no "__".
  source_id = "shopfront"

  # The folder with bronze.yaml, schedules.yaml and tables/<table>/{bronze,silver}.yaml.
  config_dir = "${path.module}/sources/shopfront"

  lake = module.platform

  # The function's settings have defaults (terraform/README.md); image_uri is the only one you
  # must give. memory_mb defaults per kind (api 1536, db 1024); raised here as an example of
  # an override, for an API whose largest page needs more (docs/deployment.md "Memory sizing").
  function = {
    image_uri = "${module.platform.api_repository_url}:${var.api_image_tag}"
    memory_mb = 2048
  }
  # api-only settings, all defaulted; give the object only to change one:
  #   api = { architecture = "x86_64" }   # default arm64: must match the image's platform
  alarm_actions = [aws_sns_topic.alarms.arn]

  dag_bucket = var.dag_bucket

  # Per-environment overrides, merged over the folder (uncomment to try):
  #   schedules = { incremental = { schedule = "@hourly" } }   # one attribute of one group
  #   config    = { client = { base_url = "https://sandbox.shopfront.example/v1/", ... } }
  #               (a top-level key replaces bronze.yaml's whole `client`)
}
