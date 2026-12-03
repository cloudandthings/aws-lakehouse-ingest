# Offline: mocked AWS provider, plan only. Custom ingestion (spec 8): a pipeline whose bronze is
# the operator's own Lambda function, on a data source with a connection (the first run) and on
# one without (data_source_without_client).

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
    defaults = { arn = "arn:aws:lambda:eu-west-1:123456789012:function:bronze-api-vendor" }
  }
  mock_resource "aws_sfn_state_machine" {
    defaults = { arn = "arn:aws:states:eu-west-1:123456789012:stateMachine:bronze-api-vendor-loop" }
  }
}

variables {
  # The data source (first run): the client of the sample config.
  source_id                 = "vendor"
  kind                      = "api"
  client                    = jsondecode(file("../../../tests/fixtures/configs/api/vendor.json")).client
  function                  = { image_uri = "123456789012.dkr.ecr.eu-west-1.amazonaws.com/api:v1" }
  create_function_role      = true
  create_state_machine_role = true
  lake = {
    bucket                      = "example-bronze-bucket"
    bronze_root                 = "s3://example-bronze-bucket/bronze"
    warehouse                   = "s3://example-bronze-bucket/silver"
    artifacts_root              = "s3://example-bronze-bucket/artifacts"
    silver_job_name             = "acme-silver"
    glue_role_arn               = "arn:aws:iam::123456789012:role/acme-silver-glue"
    silver_glue_zip             = "s3://example-bronze-bucket/artifacts/glue/silver_glue.zip"
    glue_security_configuration = null
    common_arguments            = { "--warehouse" = "s3://example-bronze-bucket/silver" }
    glue_job_defaults = {
      glue_version      = "6.0"
      worker_type       = "G.1X"
      number_of_workers = 2
      command           = "glueetl"
      python_version    = "3"
    }
  }

  # The pipeline: orders through the operator's own function, with its own config (secret
  # references and all, passed through verbatim).
  name = "orders_custom"
  bronze = {
    custom = {
      function_arn = "arn:aws:lambda:eu-west-1:123456789012:function:vendor-orders-ingest"
      timeout_s    = 600
      config = {
        tenant = "acme"
        token  = { secret_id = "ingest/vendor", key = "api_token" }
        pages  = [1, 2]
      }
    }
  }
  silver = { config = jsondecode(file("../../../tests/fixtures/configs/silver/silver_vendor_orders.json")) }
}

run "data_source" {
  command = plan

  module {
    source = "../data_source"
  }
}

run "ingest_invokes_the_custom_function" {
  command = plan

  variables {
    data_source = run.data_source
    name        = "orders_raw"
    schedule    = { cron = "0 * * * *", mode = "incremental" }
  }

  assert {
    condition     = [for t in yamldecode(output.dag_yaml).vendor__orders_raw.tasks : t.task_id] == ["ingest_needed", "ingest", "silver__orders_raw"]
    error_message = "A custom pipeline's main DAG is shaped like a standard one: ingest_needed -> ingest -> silver__<name>."
  }

  assert {
    condition = (
      yamldecode(output.dag_yaml).vendor__orders_raw.tasks[1].operator == "airflow.providers.amazon.aws.operators.lambda_function.LambdaInvokeFunctionOperator"
      && yamldecode(output.dag_yaml).vendor__orders_raw.tasks[1].function_name == "arn:aws:lambda:eu-west-1:123456789012:function:vendor-orders-ingest"
      && yamldecode(output.dag_yaml).vendor__orders_raw.tasks[1].pool == "ingest__vendor"
    )
    error_message = "ingest invokes the custom function, not the shared one, in the data source's ingest pool."
  }

  assert {
    condition     = yamldecode(output.dag_yaml).vendor__orders_raw.tasks[1].botocore_config == { read_timeout = 660, connect_timeout = 30, tcp_keepalive = true, retries = { total_max_attempts = 1 } }
    error_message = "botocore waits a minute past the custom function's timeout_s and never retries."
  }

  # The payload is a Jinja template: the params render into it, the config is a raw block.
  assert {
    condition = jsondecode(replace(replace(replace(replace(
      yamldecode(output.dag_yaml).vendor__orders_raw.tasks[1].payload,
      "{{ params.window_start | tojson }}", "null"), "{{ params.window_end | tojson }}", "null"),
      "{% raw %}", ""), "{% endraw %}", "")) == {
      source_id      = "vendor"
      table          = "orders_raw"
      bronze_root    = "s3://example-bronze-bucket/bronze"
      mode           = "{{ params.mode }}"
      window_start   = null
      window_end     = null
      partition_date = "{{ (params.run_date or dag_run.run_after.strftime('%Y-%m-%d')) }}"
      config = {
        tenant = "acme"
        token  = { secret_id = "ingest/vendor", key = "api_token" }
        pages  = [1, 2]
      }
    }
    error_message = "The standard event plus table and bronze_root; config is bronze.custom.config verbatim, secret references unresolved. The data source's connection is not sent."
  }

  assert {
    condition     = yamldecode(output.dag_yaml).vendor__orders_raw.tags == ["source:vendor", "source_system:vendor", "kind:api", "bronze:custom"]
    error_message = "Tagged bronze:custom."
  }

  assert {
    condition     = output.bronze_config == null
    error_message = "A custom pipeline renders no standard bronze config."
  }
}
