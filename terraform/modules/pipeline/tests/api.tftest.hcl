# Offline: mocked AWS provider, plan only. One api table as a pipeline on a data source built by
# the data_source module (the first run), with the repo's sample configs.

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

  # The pipeline: the sample's orders resource, without its name.
  name = "orders_raw"
  bronze = {
    standard = {
      for k, v in jsondecode(file("../../../tests/fixtures/configs/api/vendor.json")).resources[0] : k => v if k != "name"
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

run "renders_the_bronze_config" {
  command = plan

  variables {
    data_source = run.data_source
  }

  # The fixture is what tf:configs' checks validate with config.py (tests/orchestration/test_airflow.py).
  assert {
    condition     = jsondecode(output.bronze_config) == jsondecode(file("../../../tests/fixtures/configs/api/vendor__orders_raw.json"))
    error_message = "One resource named after the pipeline, dlt pipeline name <source_id>__<name>, the data source's client with its secret references unresolved, bucket_url the lake's bronze root, dataset_name the source_id."
  }
}

run "renders_the_silver_config" {
  command = plan

  variables {
    data_source = run.data_source
  }

  assert {
    condition     = jsondecode(output.silver_config) == jsondecode(file("../../../tests/fixtures/configs/silver/silver_vendor_orders.json"))
    error_message = "The silver config as given (its source_id, table and kind match the pipeline)."
  }
}

run "silver_config_gets_its_table_filled_in" {
  command = plan

  variables {
    data_source = run.data_source
    silver = {
      config = {
        for k, v in jsondecode(file("../../../tests/fixtures/configs/silver/silver_vendor_orders.json")) : k => v if !contains(["source_id", "table", "kind"], k)
      }
    }
  }

  assert {
    condition     = jsondecode(output.silver_config) == jsondecode(file("../../../tests/fixtures/configs/silver/silver_vendor_orders.json"))
    error_message = "source_id, table and kind are filled in from the data source and the pipeline name."
  }
}

run "no_silver" {
  command = plan

  variables {
    data_source = run.data_source
    silver      = null
  }

  assert {
    condition     = output.silver_config == null
    error_message = "silver = null: a bronze-only pipeline."
  }
}

# --- Validation failures: each fails on the variable it is about ------------------------------

run "data_source_without_client" {
  command = plan

  module {
    source = "../data_source"
  }

  variables {
    client                    = null
    function                  = null
    create_function_role      = false
    create_state_machine_role = false
  }
}

run "standard_needs_a_connection" {
  command = plan

  variables {
    data_source = run.data_source_without_client
  }

  expect_failures = [var.bronze]
}

run "standard_has_no_pipeline_name" {
  command = plan

  variables {
    data_source = run.data_source
    bronze      = { standard = { path = "orders", records_path = "data", pipeline_name = "vendor_orders" } }
  }

  expect_failures = [var.bronze]
}

run "standard_has_no_name" {
  command = plan

  variables {
    data_source = run.data_source
    bronze      = { standard = { name = "orders", path = "orders", records_path = "data" } }
  }

  expect_failures = [var.bronze]
}

run "bronze_is_not_both" {
  command = plan

  variables {
    data_source = run.data_source
    bronze = {
      standard = { path = "orders", records_path = "data" }
      custom   = { function_arn = "arn:aws:lambda:eu-west-1:123456789012:function:mine", timeout_s = 900, config = {} }
    }
  }

  expect_failures = [var.bronze]
}

run "bronze_is_not_neither" {
  command = plan

  variables {
    data_source = run.data_source
    bronze      = {}
  }

  expect_failures = [var.bronze]
}

run "bronze_rejects_unknown_keys" {
  command = plan

  variables {
    data_source = run.data_source
    bronze      = { standrad = { path = "orders", records_path = "data" } }
  }

  expect_failures = [var.bronze]
}

run "custom_ingestion_is_not_built_yet" {
  command = plan

  variables {
    data_source = run.data_source
    bronze      = { custom = { function_arn = "arn:aws:lambda:eu-west-1:123456789012:function:mine", timeout_s = 900, config = {} } }
  }

  expect_failures = [var.bronze]
}

run "name_has_no_double_underscore" {
  command = plan

  variables {
    data_source = run.data_source
    name        = "orders__raw"
  }

  expect_failures = [var.name]
}

run "silver_is_not_both" {
  command = plan

  variables {
    data_source = run.data_source
    silver = {
      config = jsondecode(file("../../../tests/fixtures/configs/silver/silver_vendor_orders.json"))
      custom = { script = "glue/orders.py" }
    }
  }

  expect_failures = [var.silver]
}

run "silver_is_not_neither" {
  command = plan

  variables {
    data_source = run.data_source
    silver      = {}
  }

  expect_failures = [var.silver]
}

run "custom_silver_is_not_built_yet" {
  command = plan

  variables {
    data_source = run.data_source
    silver      = { custom = { script = "glue/orders.py" } }
  }

  expect_failures = [var.silver]
}

run "silver_config_needs_columns" {
  command = plan

  variables {
    data_source = run.data_source
    silver      = { config = { key = ["order_id"] } }
  }

  expect_failures = [var.silver]
}

run "silver_config_is_about_this_table" {
  command = plan

  variables {
    data_source = run.data_source
    silver      = { config = merge(jsondecode(file("../../../tests/fixtures/configs/silver/silver_vendor_orders.json")), { table = "countries_raw" }) }
  }

  expect_failures = [var.silver]
}

run "silver_config_reads_the_data_sources_kind" {
  command = plan

  variables {
    data_source = run.data_source
    silver      = { config = merge(jsondecode(file("../../../tests/fixtures/configs/silver/silver_vendor_orders.json")), { kind = "db" }) }
  }

  expect_failures = [var.silver]
}

run "silver_config_needs_the_shared_job" {
  command = plan

  variables {
    data_source = merge(run.data_source, { lake = merge(run.data_source.lake, { silver_job_name = null }) })
  }

  expect_failures = [var.silver]
}
