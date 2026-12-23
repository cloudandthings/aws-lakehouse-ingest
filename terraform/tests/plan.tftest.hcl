# Offline plan of the root against a mocked AWS provider: no credentials needed. Behaviour is
# asserted in the modules' own tests; this proves the root wires together and that its dev var
# file's switch reaches the generated DAGs.

mock_provider "aws" {
  override_during = plan

  mock_data "aws_region" {
    defaults = { region = "af-south-1" }
  }
  mock_data "aws_caller_identity" {
    defaults = { account_id = "123456789012" }
  }
  mock_data "aws_partition" {
    defaults = { partition = "aws" }
  }
  mock_data "aws_iam_policy_document" {
    defaults = { json = "{\"Version\":\"2012-10-17\",\"Statement\":[]}" }
  }
}

override_resource {
  target          = module.platform.aws_s3_bucket.lake[0]
  override_during = plan
  values          = { id = "test-lake", arn = "arn:aws:s3:::test-lake" }
}

variables {
  region                 = "af-south-1"
  name_prefix            = "test"
  existing_glue_role_arn = "arn:aws:iam::123456789012:role/glue"
  dag_bucket             = "airflow-dags"
  glue_artifacts_dir     = "./modules/lakehouse_platform/tests/fixtures/silver" # stands in for `mise run silver:package` output
}

run "schedules_enabled_by_default" {
  command = plan

  assert {
    condition     = try(yamldecode(module.platform.maintenance_dag_yaml).iceberg_maintenance.is_paused_upon_creation, false) == false
    error_message = "By default the DAGs are created unpaused."
  }
}

run "schedules_disabled_creates_dags_paused" {
  command = plan

  variables {
    schedules_enabled = false
  }

  assert {
    condition     = yamldecode(module.platform.maintenance_dag_yaml).iceberg_maintenance.is_paused_upon_creation == true
    error_message = "schedules_enabled = false: the DAGs are created paused (is_paused_upon_creation)."
  }
}

run "outputs_the_platform_roles_for_the_iam_repo" {
  command = plan

  assert {
    condition = (
      output.glue_role_policy_json == module.platform.glue_role_policy_json
      && output.maintenance_role_policy_json == module.platform.maintenance_role_policy_json
      && output.glue_role_trust_principal == "glue.amazonaws.com"
      && output.maintenance_role_trust_principal == "glue.amazonaws.com"
    )
    error_message = "The root outputs the Glue and maintenance roles' policies and trust principals (the IAM repo attaches them)."
  }
}
