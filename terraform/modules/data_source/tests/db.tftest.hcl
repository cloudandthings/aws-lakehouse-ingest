# Offline: mocked AWS provider, plan only. kind = "db": one data source, with and without a
# connection, with and without the parallel function's state machines.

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
  mock_resource "aws_security_group" {
    defaults = { id = "sg-0123456789abcdef0" }
  }
  mock_resource "aws_lambda_function" {
    defaults = { arn = "arn:aws:lambda:eu-west-1:123456789012:function:bronze-db-core-banking" }
  }
  mock_resource "aws_sfn_state_machine" {
    defaults = { arn = "arn:aws:states:eu-west-1:123456789012:stateMachine:bronze-db-core-banking-loop" }
  }
}

variables {
  # Roles are off by default; these tests exercise the created-role path.
  create_function_role      = true
  create_state_machine_role = true

  source_id = "core_banking"
  kind      = "db"

  connection = {
    dialect         = "mssql"
    host            = "sql01.corp.example"
    port            = 1433
    database        = "CoreBanking"
    username        = { secret_id = "ingest/core_banking", key = "username" }
    password        = { secret_id = "ingest/core_banking", key = "password" }
    driver_options  = { Encrypt = "yes" }
    naive_timezone  = "Africa/Johannesburg"
    isolation_level = "READ COMMITTED"
  }
  function        = { image_uri = "123456789012.dkr.ecr.eu-west-1.amazonaws.com/db:v1" }
  max_concurrency = 2

  db = {
    vpc_id      = "vpc-1"
    subnet_ids  = ["subnet-1", "subnet-2"]
    cidr_blocks = ["10.0.0.10/32"]
  }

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

run "connection_builds_the_shared_function_in_the_vpc" {
  command = plan

  assert {
    condition     = output.function.name == "bronze-db-core-banking" && output.function.arn == "arn:aws:lambda:eu-west-1:123456789012:function:bronze-db-core-banking"
    error_message = "A connection builds the shared function bronze-db-<source_id>."
  }

  assert {
    condition     = output.function.reserved_concurrency == 2
    error_message = "The shared function's reserved concurrency is max_concurrency (the backstop behind the ingest pool)."
  }

  assert {
    condition     = output.function.timeout_s == 900 && output.function.memory_mb == 1024 && output.function.architecture == "x86_64"
    error_message = "db function defaults: 900 s, 1024 MB, x86_64 (the db image is amd64 only)."
  }

  assert {
    condition = output.function.vpc_config == {
      subnet_ids         = tolist(["subnet-1", "subnet-2"])
      security_group_ids = tolist(["sg-0123456789abcdef0"])
    }
    error_message = "The shared function runs in the data source's subnets, under its own security group."
  }

  assert {
    condition     = module.bronze_db[0].config_json == null
    error_message = "The shared function has no CONFIG_JSON: each pipeline's event carries its config."
  }

  assert {
    condition     = output.connection.dialect == "mssql" && output.connection.password == { secret_id = "ingest/core_banking", key = "password" }
    error_message = "The connection passes through to the pipelines, secret references unresolved."
  }
}
