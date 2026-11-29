# Offline: mocked AWS provider, plan only. A mixed source: incremental orders (drain loop) and
# daily-full countries, with the repo's sample configs.

mock_provider "aws" {
  override_during = plan

  mock_data "aws_region" {
    defaults = { region = "eu-west-1" }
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
  mock_resource "aws_iam_role" {
    defaults = { arn = "arn:aws:iam::123456789012:role/created" }
  }
  mock_resource "aws_lambda_function" {
    defaults = { arn = "arn:aws:lambda:eu-west-1:123456789012:function:api-bronze-vendor" }
  }
  mock_resource "aws_sfn_state_machine" {
    defaults = { arn = "arn:aws:states:eu-west-1:123456789012:stateMachine:api-bronze-vendor-loop" }
  }
}

variables {
  source_id = "vendor"
  config    = jsondecode(file("../../../examples/vendor.json"))
  image_uri = "123456789012.dkr.ecr.eu-west-1.amazonaws.com/api:v1"

  lake = {
    bucket                      = "lake"
    bronze_root                 = "s3://lake/bronze"
    warehouse                   = "s3://lake/silver"
    artifacts_root              = "s3://lake/artifacts"
    silver_job_name             = "acme-silver"
    glue_role_arn               = "arn:aws:iam::123456789012:role/acme-silver-glue"
    silver_glue_zip             = "s3://lake/artifacts/glue/silver_glue.zip"
    spark_conf                  = "spark.sql.extensions=x"
    glue_security_configuration = null
  }

  silver = {
    orders_raw    = { config = jsondecode(file("../../../examples/silver_vendor_orders.json")) }
    countries_raw = { config = jsondecode(file("../../../examples/silver_vendor_countries.json")) }
  }

  schedules = {
    incremental = { mode = "incremental", tables = ["orders_raw"], schedule = "*/15 * * * *", loop = true }
    snapshot    = { mode = "full", tables = ["countries_raw"], schedule = "0 2 * * *" }
  }

  dag_bucket = "airflow-dags"
}

run "scheduled_dags" {
  command = plan

  assert {
    condition     = toset(keys(yamldecode(output.dag_yaml))) == toset(["vendor__incremental", "vendor__snapshot", "vendor__manual"])
    error_message = "One DAG per schedule group, plus <src>__manual for a source with incremental tables."
  }

  assert {
    condition     = yamldecode(output.dag_yaml).vendor__incremental.schedule == "*/15 * * * *" && yamldecode(output.dag_yaml).vendor__snapshot.schedule == "0 2 * * *"
    error_message = "Each group's DAG runs on its schedule."
  }

  assert {
    condition     = [for t in yamldecode(output.dag_yaml).vendor__incremental.tasks : t.task_id] == ["ingest_needed", "ingest", "silver__orders_raw"]
    error_message = "ingest_needed -> ingest -> one silver task per table of the group."
  }

  # Incremental with loop = true: the drain-loop state machine, waited for (deferrable).
  assert {
    condition = (
      yamldecode(output.dag_yaml).vendor__incremental.tasks[1].operator == "airflow.providers.amazon.aws.operators.step_function.StepFunctionStartExecutionOperator"
      && yamldecode(output.dag_yaml).vendor__incremental.tasks[1].state_machine_arn == output.loop_state_machine_arn
      && yamldecode(output.dag_yaml).vendor__incremental.tasks[1].deferrable
    )
    error_message = "A looping group starts the drain-loop state machine and waits for it."
  }

  assert {
    condition = jsondecode(yamldecode(output.dag_yaml).vendor__incremental.tasks[1].state_machine_input) == {
      event = {
        source_id      = "vendor"
        mode           = "incremental"
        tables         = ["orders_raw"]
        partition_date = "{{ (params.run_date or dag_run.run_after.strftime('%Y-%m-%d')) }}"
      }
    }
    error_message = "The loop gets {\"event\": <Lambda event>} with the group's tables and the run date."
  }

  # The snapshot group: one Lambda invocation with `tables`.
  assert {
    condition = (
      yamldecode(output.dag_yaml).vendor__snapshot.tasks[1].operator == "airflow.providers.amazon.aws.operators.lambda_function.LambdaInvokeFunctionOperator"
      && yamldecode(output.dag_yaml).vendor__snapshot.tasks[1].function_name == output.function_arn
    )
    error_message = "A single-invocation group invokes the Lambda directly."
  }

  assert {
    condition = jsondecode(yamldecode(output.dag_yaml).vendor__snapshot.tasks[1].payload) == {
      source_id      = "vendor"
      mode           = "full"
      tables         = ["countries_raw"]
      partition_date = "{{ (params.run_date or dag_run.run_after.strftime('%Y-%m-%d')) }}"
    }
    error_message = "The snapshot DAG passes its own tables, mode=full and the run date."
  }
}
