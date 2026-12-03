# Offline: mocked AWS provider, plan only. kind = "api": one data source, with and without a
# client.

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
  # Roles are off by default; these tests exercise the created-role path.
  create_function_role      = true
  create_state_machine_role = true

  source_id = "vendor"
  kind      = "api"

  client = {
    base_url  = "https://api.vendor.example/v2/"
    paginator = { type = "json_link", next_url_path = "pagination.next" }
    auth      = { type = "bearer", token = { secret_id = "ingest/vendor", key = "api_token" } }
    headers   = { "X-Tenant" = { secret_id = "ingest/vendor-tenant" }, Accept = "application/json" }
  }
  function        = { image_uri = "123456789012.dkr.ecr.eu-west-1.amazonaws.com/api:v1" }
  max_concurrency = 2

  lake = {
    bucket                      = "lake"
    bronze_root                 = "s3://lake/bronze"
    warehouse                   = "s3://lake/silver"
    artifacts_root              = "s3://lake/artifacts"
    silver_job_name             = "acme-silver"
    glue_role_arn               = "arn:aws:iam::123456789012:role/acme-silver-glue"
    silver_glue_zip             = "s3://lake/artifacts/glue/silver_glue.zip"
    glue_security_configuration = null
    common_arguments            = { "--warehouse" = "s3://lake/silver" }
    glue_job_defaults = {
      glue_version      = "6.0"
      worker_type       = "G.1X"
      number_of_workers = 2
      command           = "glueetl"
      python_version    = "3"
    }
  }
}

run "client_builds_the_shared_function" {
  command = plan

  assert {
    condition     = output.function.name == "bronze-api-vendor" && output.function.arn == "arn:aws:lambda:eu-west-1:123456789012:function:bronze-api-vendor"
    error_message = "A client builds the shared function bronze-api-<source_id>."
  }

  assert {
    condition     = output.function.reserved_concurrency == 2
    error_message = "The shared function's reserved concurrency is max_concurrency (the backstop behind the ingest pool)."
  }

  assert {
    condition     = output.function.timeout_s == 900 && output.function.memory_mb == 1536 && output.function.architecture == "arm64"
    error_message = "api function defaults: 900 s, 1536 MB, arm64."
  }
}

run "grants_come_from_the_data_source" {
  command = plan

  assert {
    condition = jsonencode(output.grants) == jsonencode({
      s3_data_urls = ["s3://lake/bronze/vendor", "s3://lake/bronze/_quarantine/vendor__*"]
      secret_ids   = ["ingest/vendor", "ingest/vendor-tenant"]
    })
    error_message = "S3 on the dataset prefix and the data source's pipelines' quarantine folders only; the client's secret references."
  }
}

run "client_builds_the_shared_drain_loop" {
  command = plan

  assert {
    condition     = output.drain_loop.arn == "arn:aws:states:eu-west-1:123456789012:stateMachine:bronze-api-vendor-loop"
    error_message = "A client builds the shared drain loop, whether or not a pipeline loops."
  }

  assert {
    condition     = output.drain_loop.role_arn == "arn:aws:iam::123456789012:role/created" && output.state_machine_role_arn == output.drain_loop.role_arn
    error_message = "The drain loop runs under the data source's states role."
  }
}

run "no_client_builds_nothing" {
  command = plan

  variables {
    client                    = null
    function                  = null
    create_function_role      = false
    create_state_machine_role = false
  }

  assert {
    condition     = output.function == null && output.drain_loop == null && output.state_machine_role_arn == null && output.grants == null
    error_message = "Without a client there is no shared function, drain loop or role: custom-ingestion pipelines only."
  }

  assert {
    condition     = length(module.bronze_api) == 0
    error_message = "No bronze component is built without a client."
  }

  assert {
    condition     = output.source_id == "vendor" && output.kind == "api" && output.client == null
    error_message = "The data source still identifies itself to its pipelines."
  }
}
