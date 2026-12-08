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
    common_arguments            = { "--warehouse" = "s3://example-bronze-bucket/silver", "--extra-py-files" = "s3://example-bronze-bucket/artifacts/glue/silver_glue.zip" }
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

run "schedule_defaults" {
  command = plan

  variables {
    data_source = run.data_source
    schedule    = { cron = "*/15 * * * *", mode = "incremental", loop = true }
  }

  assert {
    condition     = output.schedule == { cron = "*/15 * * * *", timezone = "UTC", mode = "incremental", loop = true, page_size = null }
    error_message = "A schedule with timezone UTC and no page_size by default."
  }
}

run "manual_only" {
  command = plan

  variables {
    data_source = run.data_source
  }

  assert {
    condition     = output.schedule == null
    error_message = "schedule = null (the default): a manual-only pipeline."
  }
}

# --- Delivery and Airflow defaults: the data source's, overridden per pipeline -----------------

run "data_source_with_defaults" {
  command = plan

  module {
    source = "../data_source"
  }

  variables {
    dag_bucket = "airflow-dags"
    airflow    = { start_date = "2026-02-01", aws_conn_id = "aws_lake", tags = ["team:x"] }
    tags       = { team = "x", env = "dev" }
  }
}

run "inherits_the_data_sources_defaults" {
  command = plan

  variables {
    data_source = run.data_source_with_defaults
  }

  assert {
    condition     = output.dag_bucket == "airflow-dags" && output.dag_prefix == "dags"
    error_message = "DAG delivery defaults to the data source's."
  }

  assert {
    condition     = output.airflow == run.data_source_with_defaults.airflow
    error_message = "Airflow settings default to the data source's."
  }

  assert {
    condition     = output.tags == tomap({ team = "x", env = "dev" })
    error_message = "Tags default to the data source's."
  }
}

run "overrides_the_data_sources_defaults" {
  command = plan

  variables {
    data_source = run.data_source_with_defaults
    dag_prefix  = "dags/vendor"
    airflow     = { ingest_timeout_min = 60, tags = ["table:orders"] }
    tags        = { env = "prod", owner = "y" }
  }

  assert {
    condition     = output.dag_bucket == "airflow-dags" && output.dag_prefix == "dags/vendor"
    error_message = "dag_prefix overridden, dag_bucket inherited."
  }

  assert {
    condition = (
      output.airflow.ingest_timeout_min == 60
      && output.airflow.start_date == "2026-02-01" && output.airflow.aws_conn_id == "aws_lake"
      && output.airflow.ingest_needed_callable == "lake_airflow.ingest_needed"
    )
    error_message = "Airflow settings given override the data source's; the others are inherited."
  }

  assert {
    condition     = output.airflow.tags == tolist(["team:x", "table:orders"])
    error_message = "Airflow tags merge: the data source's, then the pipeline's."
  }

  assert {
    condition     = output.tags == tomap({ team = "x", env = "prod", owner = "y" })
    error_message = "Tags merge, the pipeline's over the data source's."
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

run "custom_silver_needs_a_script" {
  command = plan

  variables {
    data_source = run.data_source
    silver      = { custom = { arguments = { "--x" = "1" } } }
  }

  expect_failures = [var.silver]
}

run "custom_silver_rejects_unknown_attributes" {
  command = plan

  variables {
    data_source = run.data_source
    silver      = { custom = { script = "tests/fixtures/custom_silver.py", bogus = "G.2X" } }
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

run "schedule_rejects_unknown_keys" {
  command = plan

  variables {
    data_source = run.data_source
    schedule    = { schedule = "@daily", mode = "full" }
  }

  expect_failures = [var.schedule]
}

run "schedule_needs_a_cron" {
  command = plan

  variables {
    data_source = run.data_source
    schedule    = { mode = "full" }
  }

  expect_failures = [var.schedule]
}

run "schedule_mode_is_incremental_or_full" {
  command = plan

  variables {
    data_source = run.data_source
    schedule    = { cron = "@daily", mode = "backfill" }
  }

  expect_failures = [var.schedule]
}

run "only_incremental_schedules_loop" {
  command = plan

  variables {
    data_source = run.data_source
    schedule    = { cron = "@daily", mode = "full", loop = true }
  }

  expect_failures = [var.schedule]
}

run "incremental_schedule_needs_an_incremental_resource" {
  command = plan

  variables {
    data_source = run.data_source
    bronze = {
      standard = { for k, v in jsondecode(file("../../../tests/fixtures/configs/api/vendor.json")).resources[1] : k => v if k != "name" }
    }
    silver   = null
    schedule = { cron = "@daily", mode = "incremental" }
  }

  expect_failures = [var.schedule]
}

run "loop_needs_a_sorted_resource" {
  command = plan

  variables {
    data_source = run.data_source
    bronze = {
      standard = merge(
        { for k, v in jsondecode(file("../../../tests/fixtures/configs/api/vendor.json")).resources[0] : k => v if k != "name" },
        { incremental = merge(jsondecode(file("../../../tests/fixtures/configs/api/vendor.json")).resources[0].incremental, { sorted_ascending = false }) },
      )
    }
    schedule = { cron = "*/15 * * * *", mode = "incremental", loop = true }
  }

  expect_failures = [var.schedule]
}

run "page_size_is_db_only" {
  command = plan

  variables {
    data_source = run.data_source
    schedule    = { cron = "@weekly", mode = "full", page_size = 100000 }
  }

  expect_failures = [var.schedule]
}

# --- The main DAG: one file per pipeline, <dag_prefix>/<source_id>__<name>.yaml -----------------

run "main_dag" {
  command = plan

  variables {
    data_source = run.data_source
    schedule    = { cron = "0 * * * *", mode = "incremental" }
  }

  assert {
    condition     = output.dag_ids == tolist(["vendor__orders_raw"])
    error_message = "One main DAG, <source_id>__<name>."
  }

  assert {
    condition     = [for t in yamldecode(output.dag_yaml).vendor__orders_raw.tasks : t.task_id] == ["ingest_needed", "ingest", "silver__orders_raw"]
    error_message = "ingest_needed -> ingest -> silver__<name>."
  }

  assert {
    condition = (
      yamldecode(output.dag_yaml).vendor__orders_raw.tasks[1].operator == "airflow.providers.amazon.aws.operators.lambda_function.LambdaInvokeFunctionOperator"
      && yamldecode(output.dag_yaml).vendor__orders_raw.tasks[1].function_name == "arn:aws:lambda:eu-west-1:123456789012:function:bronze-api-vendor"
      && yamldecode(output.dag_yaml).vendor__orders_raw.tasks[1].dependencies == ["ingest_needed"]
      && yamldecode(output.dag_yaml).vendor__orders_raw.tasks[1].botocore_config == { read_timeout = 960, connect_timeout = 30, tcp_keepalive = true, retries = { total_max_attempts = 1 } }
    )
    error_message = "ingest invokes the data source's shared function once; botocore waits a minute past its timeout and never retries."
  }

  # The payload is a Jinja template: the params render into it, the config is a raw block.
  assert {
    condition = jsondecode(replace(replace(replace(replace(
      yamldecode(output.dag_yaml).vendor__orders_raw.tasks[1].payload,
      "{{ params.window_start | tojson }}", "null"), "{{ params.window_end | tojson }}", "null"),
      "{% raw %}", ""), "{% endraw %}", "")) == {
      source_id      = "vendor"
      mode           = "{{ params.mode }}"
      window_start   = null
      window_end     = null
      partition_date = "{{ (params.run_date or dag_run.run_after.strftime('%Y-%m-%d')) }}"
      config         = jsondecode(file("../../../tests/fixtures/configs/api/vendor__orders_raw.json"))
    }
    error_message = "The event carries the pipeline's bronze config inline, the mode and window params, and the run date."
  }
}

run "main_dag_schedule_params_and_pool" {
  command = plan

  variables {
    data_source = run.data_source
    schedule    = { cron = "0 2 * * *", timezone = "Europe/London", mode = "full" }
  }

  assert {
    condition = (
      yamldecode(output.dag_yaml).vendor__orders_raw.schedule == "0 2 * * *"
      && yamldecode(output.dag_yaml).vendor__orders_raw.timezone == "Europe/London"
      && yamldecode(output.dag_yaml).vendor__orders_raw.max_active_runs == 1
      && yamldecode(output.dag_yaml).vendor__orders_raw.catchup == false
    )
    error_message = "Scheduled by schedule.cron in its timezone; max_active_runs = 1 guards the pipeline's state."
  }

  assert {
    condition     = sort(keys(yamldecode(output.dag_yaml).vendor__orders_raw.params)) == tolist(["force_ingest", "mode", "run_date", "window_end", "window_start"])
    error_message = "Manual runs fold into the main DAG: params run_date, mode, window_start, window_end, force_ingest."
  }

  assert {
    condition = (
      yamldecode(output.dag_yaml).vendor__orders_raw.params.mode.default == "full"
      && yamldecode(output.dag_yaml).vendor__orders_raw.params.mode.enum == ["incremental", "full", "backfill"]
      && yamldecode(output.dag_yaml).vendor__orders_raw.params.force_ingest.default == false
      && yamldecode(output.dag_yaml).vendor__orders_raw.params.window_start.default == null
    )
    error_message = "mode defaults to the schedule's; an incremental resource may also run incremental and backfill."
  }

  assert {
    condition = (
      yamldecode(output.dag_yaml).vendor__orders_raw.tasks[0].op_kwargs.force_ingest == "{{ params.force_ingest }}"
      && yamldecode(output.dag_yaml).vendor__orders_raw.tasks[0].op_kwargs.run_after == "{{ dag_run.run_after.isoformat() }}"
      && yamldecode(output.dag_yaml).vendor__orders_raw.tasks[2].script_args["--mode"] == "{{ params.mode }}"
    )
    error_message = "ingest_needed compares run_date with the run's own run_after and honours force_ingest; silver reads the run's mode folder."
  }

  assert {
    condition     = yamldecode(output.dag_yaml).vendor__orders_raw.tasks[1].pool == "ingest__vendor"
    error_message = "The ingest task runs in the data source's pool ingest__<source_id>."
  }

  assert {
    condition     = yamldecode(output.dag_yaml).vendor__orders_raw.tags == ["source:vendor", "source_system:vendor", "kind:api", "bronze:standard"]
    error_message = "Tagged with the source, source system, kind and bronze ingestion."
  }
}

run "manual_only_dag" {
  command = plan

  variables {
    data_source = run.data_source
  }

  assert {
    condition = (
      yamldecode(output.dag_yaml).vendor__orders_raw.schedule == null
      && yamldecode(output.dag_yaml).vendor__orders_raw.params.mode.default == "incremental"
    )
    error_message = "schedule = null: no schedule; a manual run of an incremental resource defaults to incremental."
  }
}

run "snapshot_resource_runs_full_only" {
  command = plan

  variables {
    data_source = run.data_source
    name        = "countries_raw"
    bronze = {
      standard = { for k, v in jsondecode(file("../../../tests/fixtures/configs/api/vendor.json")).resources[1] : k => v if k != "name" }
    }
    silver = null
  }

  assert {
    condition = (
      yamldecode(output.dag_yaml).vendor__countries_raw.params.mode.enum == ["full"]
      && yamldecode(output.dag_yaml).vendor__countries_raw.params.mode.default == "full"
    )
    error_message = "A snapshot resource runs mode = full only."
  }

  assert {
    condition     = [for t in yamldecode(output.dag_yaml).vendor__countries_raw.tasks : t.task_id] == ["ingest_needed", "ingest"]
    error_message = "silver = null: no silver task."
  }
}

run "silver_task" {
  command = plan

  variables {
    data_source = run.data_source
    schedule    = { cron = "@daily", mode = "full" }
  }

  assert {
    condition = (
      yamldecode(output.dag_yaml).vendor__orders_raw.tasks[2].operator == "airflow.providers.amazon.aws.operators.glue.GlueJobOperator"
      && yamldecode(output.dag_yaml).vendor__orders_raw.tasks[2].job_name == "acme-silver"
      && yamldecode(output.dag_yaml).vendor__orders_raw.tasks[2].script_args == {
        "--pipeline_config" = base64encode(output.silver_config)
        "--mode"            = "{{ params.mode }}"
        "--partition_date"  = "{{ (params.run_date or dag_run.run_after.strftime('%Y-%m-%d')) }}"
        "--bronze_root"     = "s3://example-bronze-bucket/bronze"
        "--warehouse"       = "s3://example-bronze-bucket/silver"
      }
    )
    error_message = "silver__<name> runs the lake's shared job on the pipeline's silver config, for the run's mode and date."
  }

  assert {
    condition = (
      yamldecode(output.dag_yaml).vendor__orders_raw.tasks[2].trigger_rule == "none_failed"
      && yamldecode(output.dag_yaml).vendor__orders_raw.tasks[2].outlets == [{
        __type__ = "airflow.sdk.Asset"
        name     = "silver.vendor__orders_raw"
        uri      = "iceberg://glue_catalog/silver/vendor__orders_raw"
      }]
    )
    error_message = "Silver runs after a skipped ingest (none_failed) and emits the Asset silver.<source_id>__<name>."
  }

  assert {
    condition     = yamldecode(output.dag_yaml).vendor__orders_raw.tasks[2].pool == "silver__vendor__orders_raw"
    error_message = "The silver task runs in the pipeline's own pool silver__<source_id>__<name> (one writer per silver table, S13)."
  }

  assert {
    condition     = output.silver_pool == { name = "silver__vendor__orders_raw", slots = 1, include_deferred = true, description = "Silver writes of vendor__orders_raw: one at a time." }
    error_message = "The pipeline outputs its silver pool: name, 1 slot, include_deferred (a deferred Glue wait holds its slot), description."
  }

  assert {
    condition     = output.silver_table == "silver.vendor__orders_raw"
    error_message = "The silver table is silver.<source_id>__<name>."
  }

  assert {
    condition     = output.dag_key == "dags/vendor__orders_raw.yaml"
    error_message = "The DAG file is <dag_prefix>/<source_id>__<name>.yaml."
  }
}

run "silver_task_sizing_from_the_config" {
  command = plan

  variables {
    data_source = run.data_source
    silver = { config = merge(jsondecode(file("../../../tests/fixtures/configs/silver/silver_vendor_orders.json")), {
      glue = { worker_type = "G.2X", workers = 4, timeout_min = 90 }
    }) }
  }

  assert {
    condition     = yamldecode(output.dag_yaml).vendor__orders_raw.tasks[2].run_job_kwargs == { WorkerType = "G.2X", NumberOfWorkers = 4, Timeout = 90 }
    error_message = "The shared job's run takes its worker type, count and timeout from the silver config's glue (S9)."
  }

  assert {
    condition = (
      yamldecode(output.dag_yaml).vendor__orders_raw.tasks[2].durable == true
      && yamldecode(output.dag_yaml).vendor__orders_raw.tasks[2].resume_glue_job_on_retry == true
      && yamldecode(output.dag_yaml).vendor__orders_raw.tasks[2].waiter_delay == 60
      && yamldecode(output.dag_yaml).vendor__orders_raw.tasks[2].waiter_max_attempts == 105
      && !contains(keys(yamldecode(output.dag_yaml).vendor__orders_raw.tasks[2]), "stop_job_run_on_kill")
    )
    error_message = "The silver task waits the job's whole timeout plus a margin (90 + 15 one-minute polls) and reattaches to its run on a retry (durable, and resume_glue_job_on_retry below Airflow 3.3; no stop_job_run_on_kill), so a retry never starts a second run (O17)."
  }
}

run "silver_timeout_has_an_upper_bound" {
  command = plan

  variables {
    data_source = run.data_source
    silver = { config = merge(jsondecode(file("../../../tests/fixtures/configs/silver/silver_vendor_orders.json")), {
      glue = { timeout_min = 2881 }
    }) }
  }

  expect_failures = [var.silver]
}

run "delivery_overrides" {
  command = plan

  variables {
    data_source = run.data_source_with_defaults
    dag_prefix  = "dags/vendor"
    airflow     = { tags = ["table:orders"] }
  }

  assert {
    condition = (
      yamldecode(output.dag_yaml).vendor__orders_raw.tags == ["source:vendor", "source_system:vendor", "kind:api", "bronze:standard", "team:x", "table:orders"]
      && yamldecode(output.dag_yaml).vendor__orders_raw.start_date == "2026-02-01"
      && yamldecode(output.dag_yaml).vendor__orders_raw.tasks[1].aws_conn_id == "aws_lake"
    )
    error_message = "The merged Airflow settings apply: tags appended, start_date and aws_conn_id inherited."
  }

  assert {
    condition     = output.dag_key == "dags/vendor/vendor__orders_raw.yaml"
    error_message = "The DAG file goes under the pipeline's dag_prefix."
  }
}

run "no_silver_table" {
  command = plan

  variables {
    data_source = run.data_source
    silver      = null
  }

  assert {
    condition     = output.silver_table == null && output.silver_pool == null
    error_message = "silver = null: no silver table and no silver pool."
  }
}

run "loop_starts_the_drain_loop" {
  command = plan

  variables {
    data_source = run.data_source
    schedule    = { cron = "*/15 * * * *", mode = "incremental", loop = true }
  }

  assert {
    condition     = [for t in yamldecode(output.dag_yaml).vendor__orders_raw.tasks : t.task_id] == ["ingest_needed", "ingest_route", "ingest", "ingest_loop", "silver__orders_raw"]
    error_message = "loop = true: ingest_route picks ingest_loop (the drain loop) or ingest (one invocation), then silver."
  }

  assert {
    condition = (
      yamldecode(output.dag_yaml).vendor__orders_raw.tasks[1].operator == "airflow.providers.standard.operators.python.BranchPythonOperator"
      && yamldecode(output.dag_yaml).vendor__orders_raw.tasks[1].python_callable == "lake_airflow.ingest_route"
      && yamldecode(output.dag_yaml).vendor__orders_raw.tasks[1].op_kwargs == { mode = "{{ params.mode }}", loop = "{{ params.loop }}" }
      && yamldecode(output.dag_yaml).vendor__orders_raw.tasks[1].dependencies == ["ingest_needed"]
    )
    error_message = "ingest_route gets the run's mode: only an incremental run drains, any other invokes once."
  }

  assert {
    condition = (
      yamldecode(output.dag_yaml).vendor__orders_raw.tasks[3].operator == "airflow.providers.amazon.aws.operators.step_function.StepFunctionStartExecutionOperator"
      && yamldecode(output.dag_yaml).vendor__orders_raw.tasks[3].state_machine_arn == "arn:aws:states:eu-west-1:123456789012:stateMachine:bronze-api-vendor-loop"
      && yamldecode(output.dag_yaml).vendor__orders_raw.tasks[3].pool == "ingest__vendor"
      && yamldecode(output.dag_yaml).vendor__orders_raw.tasks[3].deferrable == true
      && yamldecode(output.dag_yaml).vendor__orders_raw.tasks[3].waiter_max_attempts == 720
      && yamldecode(output.dag_yaml).vendor__orders_raw.tasks[3].dependencies == ["ingest_route"]
      && yamldecode(output.dag_yaml).vendor__orders_raw.tasks[2].dependencies == ["ingest_route"]
    )
    error_message = "ingest_loop starts the data source's shared drain loop, deferred, in the ingest pool."
  }

  assert {
    condition = jsondecode(replace(replace(replace(replace(
      yamldecode(output.dag_yaml).vendor__orders_raw.tasks[3].state_machine_input,
      "{{ params.window_start | tojson }}", "null"), "{{ params.window_end | tojson }}", "null"),
      "{% raw %}", ""), "{% endraw %}", "")) == {
      event = {
        source_id      = "vendor"
        mode           = "{{ params.mode }}"
        window_start   = null
        window_end     = null
        partition_date = "{{ (params.run_date or dag_run.run_after.strftime('%Y-%m-%d')) }}"
        config         = jsondecode(file("../../../tests/fixtures/configs/api/vendor__orders_raw.json"))
      }
    }
    error_message = "The drain loop gets {\"event\": <the event ingest sends>}, the config inline."
  }

  assert {
    condition     = yamldecode(output.dag_yaml).vendor__orders_raw.tasks[4].dependencies == ["ingest", "ingest_loop"]
    error_message = "Silver waits for whichever ingest ran (none_failed)."
  }
}

# --- Extra schedules (spec 6.4): one trigger DAG per entry, starting the main DAG ----------------

run "extra_schedules_render_trigger_dags" {
  command = plan

  variables {
    data_source = run.data_source
    schedule    = { cron = "*/15 * * * *", mode = "incremental", loop = true }
    extra_schedules = {
      weekly_full = { cron = "0 3 * * 0", timezone = "Europe/Paris", mode = "full" }
      hourly      = { cron = "@hourly", mode = "incremental" }
    }
  }

  assert {
    condition     = output.dag_ids == tolist(["vendor__orders_raw", "vendor__orders_raw__hourly", "vendor__orders_raw__weekly_full"])
    error_message = "One trigger DAG <source_id>__<name>__<key> per entry beside the main DAG."
  }

  assert {
    condition = (
      yamldecode(output.dag_yaml).vendor__orders_raw__weekly_full.schedule == "0 3 * * 0"
      && yamldecode(output.dag_yaml).vendor__orders_raw__weekly_full.timezone == "Europe/Paris"
      && yamldecode(output.dag_yaml).vendor__orders_raw__hourly.timezone == "UTC"
      && yamldecode(output.dag_yaml).vendor__orders_raw__hourly.catchup == false
    )
    error_message = "A trigger DAG runs on its entry's cron and timezone (default UTC)."
  }

  assert {
    condition = (
      length(yamldecode(output.dag_yaml).vendor__orders_raw__weekly_full.tasks) == 1
      && yamldecode(output.dag_yaml).vendor__orders_raw__weekly_full.tasks[0].operator == "airflow.providers.standard.operators.trigger_dagrun.TriggerDagRunOperator"
      && yamldecode(output.dag_yaml).vendor__orders_raw__weekly_full.tasks[0].trigger_dag_id == "vendor__orders_raw"
      && yamldecode(output.dag_yaml).vendor__orders_raw__weekly_full.tasks[0].conf == { mode = "full", loop = false }
      && yamldecode(output.dag_yaml).vendor__orders_raw__hourly.tasks[0].conf == { mode = "incremental", loop = false }
    )
    error_message = "The one task starts the main DAG with conf { mode, loop } (page_size only when set)."
  }

  assert {
    condition = (
      yamldecode(output.dag_yaml).vendor__orders_raw__weekly_full.tags == yamldecode(output.dag_yaml).vendor__orders_raw.tags
      && yamldecode(output.dag_yaml).vendor__orders_raw__weekly_full.max_active_runs == 1
    )
    error_message = "Trigger DAGs carry the pipeline's tags."
  }

  assert {
    condition     = output.extra_schedules.hourly == { cron = "@hourly", timezone = "UTC", mode = "incremental", loop = false, page_size = null }
    error_message = "extra_schedules output has defaults filled in."
  }
}

run "no_extra_schedules_no_trigger_dags" {
  command = plan

  variables {
    data_source = run.data_source
    schedule    = { cron = "0 * * * *", mode = "incremental" }
  }

  assert {
    condition     = output.dag_ids == tolist(["vendor__orders_raw"]) && length(output.extra_schedules) == 0
    error_message = "No extra_schedules: only the main DAG."
  }
}

run "extra_schedule_on_a_manual_only_pipeline" {
  command = plan

  variables {
    data_source = run.data_source
    extra_schedules = {
      nightly = { cron = "@daily", mode = "incremental" }
    }
  }

  assert {
    condition     = yamldecode(output.dag_yaml).vendor__orders_raw.schedule == null && yamldecode(output.dag_yaml).vendor__orders_raw__nightly.schedule == "@daily"
    error_message = "A pipeline with no main schedule can still have extra schedules."
  }

  # Airflow adds a conf key the main DAG has no param for as a new param, silently: send only
  # keys the main DAG declares, so a trigger's conf always means what it says.
  assert {
    condition = (
      !contains(keys(yamldecode(output.dag_yaml).vendor__orders_raw.params), "loop")
      && yamldecode(output.dag_yaml).vendor__orders_raw__nightly.tasks[0].conf == { mode = "incremental" }
    )
    error_message = "Nothing loops: the main DAG has no loop param, and the trigger's conf no loop."
  }
}

run "extra_looping_schedule_gives_the_main_dag_a_loop_route" {
  command = plan

  variables {
    data_source = run.data_source
    schedule    = { cron = "@daily", mode = "full" }
    extra_schedules = {
      drain = { cron = "*/15 * * * *", mode = "incremental", loop = true }
    }
  }

  assert {
    condition = (
      [for t in yamldecode(output.dag_yaml).vendor__orders_raw.tasks : t.task_id] == ["ingest_needed", "ingest_route", "ingest", "ingest_loop", "silver__orders_raw"]
      && yamldecode(output.dag_yaml).vendor__orders_raw.params.loop.default == false
      && yamldecode(output.dag_yaml).vendor__orders_raw__drain.tasks[0].conf == { mode = "incremental", loop = true }
    )
    error_message = "An extra schedule that loops needs ingest_route and ingest_loop on the main DAG; its loop param defaults to the main schedule's."
  }

  assert {
    condition     = yamldecode(output.dag_yaml).vendor__orders_raw.tasks[1].op_kwargs == { mode = "{{ params.mode }}", loop = "{{ params.loop }}" }
    error_message = "The route honours the run's loop param, which a trigger's conf sets."
  }
}

run "extra_schedule_rejects_a_bad_mode" {
  command = plan

  variables {
    data_source     = run.data_source
    extra_schedules = { weekly = { cron = "@weekly", mode = "backfill" } }
  }

  expect_failures = [var.extra_schedules]
}

run "extra_schedule_key_must_make_a_dag_id" {
  command = plan

  variables {
    data_source     = run.data_source
    extra_schedules = { "weekly full" = { cron = "@weekly", mode = "full" } }
  }

  expect_failures = [var.extra_schedules]
}

run "extra_schedule_key_has_no_double_underscore" {
  command = plan

  variables {
    data_source     = run.data_source
    extra_schedules = { "a__b" = { cron = "@weekly", mode = "full" } }
  }

  expect_failures = [var.extra_schedules]
}

run "extra_schedule_needs_a_cron" {
  command = plan

  variables {
    data_source     = run.data_source
    extra_schedules = { weekly = { mode = "full" } }
  }

  expect_failures = [var.extra_schedules]
}

run "extra_schedule_rejects_unknown_attributes" {
  command = plan

  variables {
    data_source     = run.data_source
    extra_schedules = { weekly = { cron = "@weekly", mode = "full", cronn = "x" } }
  }

  expect_failures = [var.extra_schedules]
}

run "only_incremental_extra_schedules_loop" {
  command = plan

  variables {
    data_source     = run.data_source
    extra_schedules = { weekly = { cron = "@weekly", mode = "full", loop = true } }
  }

  expect_failures = [var.extra_schedules]
}

run "extra_incremental_schedule_needs_an_incremental_resource" {
  command = plan

  variables {
    data_source = run.data_source
    bronze = {
      standard = { for k, v in jsondecode(file("../../../tests/fixtures/configs/api/vendor.json")).resources[1] : k => v if k != "name" }
    }
    silver          = null
    extra_schedules = { often = { cron = "@hourly", mode = "incremental" } }
  }

  expect_failures = [var.extra_schedules]
}

run "extra_page_size_is_db_only" {
  command = plan

  variables {
    data_source     = run.data_source
    extra_schedules = { weekly = { cron = "@weekly", mode = "full", page_size = 100000 } }
  }

  expect_failures = [var.extra_schedules]
}

# --- The DAG files tests/orchestration/test_airflow.py loads into a DagBag ----------------------

run "dag_file_scheduled" {
  command = plan

  variables {
    data_source = run.data_source
    schedule    = { cron = "*/15 * * * *", mode = "incremental", loop = true }
  }

  assert {
    condition     = yamldecode(output.dag_yaml) == yamldecode(file("../../../tests/fixtures/dags/vendor__orders_raw.yaml"))
    error_message = "The scheduled, looping orders_raw pipeline renders the DAG file the DagBag test loads."
  }
}

run "dag_file_extra_schedules" {
  command = plan

  variables {
    data_source = run.data_source
    schedule    = { cron = "*/15 * * * *", mode = "incremental", loop = true }
    extra_schedules = {
      weekly_full = { cron = "0 3 * * 0", timezone = "Europe/Paris", mode = "full" }
    }
  }

  assert {
    condition     = yamldecode(output.dag_yaml) == yamldecode(file("../../../tests/fixtures/dags/vendor__orders_raw_extra.yaml"))
    error_message = "The orders_raw pipeline with a weekly full reload renders the DAG file the DagBag test loads."
  }
}

run "dag_file_manual_only" {
  command = plan

  variables {
    data_source = run.data_source
    name        = "countries_raw"
    bronze = {
      standard = { for k, v in jsondecode(file("../../../tests/fixtures/configs/api/vendor.json")).resources[1] : k => v if k != "name" }
    }
    silver = { config = jsondecode(file("../../../tests/fixtures/configs/silver/silver_vendor_countries.json")) }
  }

  assert {
    condition     = yamldecode(output.dag_yaml) == yamldecode(file("../../../tests/fixtures/dags/vendor__countries_raw.yaml"))
    error_message = "The manual-only countries_raw pipeline renders the DAG file the DagBag test loads."
  }
}

# --- Custom silver (spec 9): the pipeline's own Glue job ------------------------------------------

run "custom_silver_job" {
  command = plan

  variables {
    data_source = run.data_source
    silver = { custom = {
      script      = "tests/fixtures/custom_silver.py"
      arguments   = { "--extra" = "1" }
      role_arn    = "arn:aws:iam::123456789012:role/custom-glue"
      max_retries = 1
    } }
  }

  assert {
    condition     = output.silver_job.name == "silver-vendor-orders-raw" && output.silver_job.role_arn == "arn:aws:iam::123456789012:role/custom-glue"
    error_message = "The job is silver-<source_id>-<name> (underscores as dashes), running as custom.role_arn."
  }

  assert {
    condition     = output.silver_job.script_location == "s3://example-bronze-bucket/artifacts/glue/pipelines/vendor/orders_raw/custom_silver.py"
    error_message = "The script is uploaded under the pipeline's own artifacts prefix."
  }

  assert {
    condition = (
      output.silver_job.default_arguments["--bronze_root"] == "s3://example-bronze-bucket/bronze"
      && output.silver_job.default_arguments["--extra"] == "1"
      && output.silver_job.default_arguments["--warehouse"] == "s3://example-bronze-bucket/silver"
      && !contains(keys(output.silver_job.default_arguments), "--pipeline_config")
    )
    error_message = "The lake's common arguments, --bronze_root and custom.arguments; no --pipeline_config without config."
  }

  assert {
    condition     = output.silver_job.max_concurrent_runs == 2 && output.silver_job.max_retries == 1
    error_message = "max_concurrent_runs = 2 (a run and a re-run); max_retries from the custom block."
  }

  assert {
    condition     = output.silver_config == null && output.silver_table == "silver.vendor__orders_raw"
    error_message = "A custom silver has no silver config document, but still emits the table's Asset."
  }
}

run "custom_silver_glue_settings_reach_the_job" {
  command = plan

  variables {
    data_source = run.data_source
    silver = { custom = {
      script            = "tests/fixtures/custom_silver.py"
      glue_version      = "5.0"
      worker_type       = "G.2X"
      number_of_workers = 10
      timeout_min       = 180
      connections       = ["jdbc-conn"]
      max_concurrency   = 3
    } }
  }

  assert {
    condition = (
      output.silver_job.glue_version == "5.0"
      && output.silver_job.worker_type == "G.2X"
      && output.silver_job.number_of_workers == 10
      && output.silver_job.timeout == 180
      && output.silver_job.connections == tolist(["jdbc-conn"])
      && output.silver_job.max_concurrent_runs == 3
    )
    error_message = "Each custom silver Glue setting reaches the job."
  }
}

run "custom_silver_omitted_settings_take_the_shared_values" {
  command = plan

  variables {
    data_source = run.data_source
    silver      = { custom = { script = "tests/fixtures/custom_silver.py" } }
  }

  assert {
    condition = (
      output.silver_job.glue_version == var.data_source.lake.glue_job_defaults.glue_version
      && output.silver_job.worker_type == var.data_source.lake.glue_job_defaults.worker_type
      && output.silver_job.number_of_workers == var.data_source.lake.glue_job_defaults.number_of_workers
      && output.silver_job.timeout == 60
      && length(output.silver_job.connections) == 0
      && output.silver_job.max_concurrent_runs == 2
    )
    error_message = "Omitted settings take the shared job's values (timeout 60 minutes)."
  }
}

run "custom_silver_dag_wait_follows_timeout_min" {
  command = plan

  variables {
    data_source = run.data_source
    silver      = { custom = { script = "tests/fixtures/custom_silver.py", timeout_min = 180 } }
  }

  assert {
    condition     = yamldecode(output.dag_yaml).vendor__orders_raw.tasks[2].waiter_max_attempts > 180 * 60 / yamldecode(output.dag_yaml).vendor__orders_raw.tasks[2].waiter_delay
    error_message = "The silver wait covers timeout_min (plus a margin)."
  }
}

run "custom_silver_extra_py_files_is_appended" {
  command = plan

  variables {
    data_source = run.data_source
    silver = { custom = {
      script    = "tests/fixtures/custom_silver.py"
      arguments = { "--extra-py-files" = "s3://x/mine.zip" }
    } }
  }

  assert {
    condition     = output.silver_job.default_arguments["--extra-py-files"] == "${var.data_source.lake.common_arguments["--extra-py-files"]},s3://x/mine.zip"
    error_message = "A custom --extra-py-files follows silver_glue.zip, comma-separated, and never replaces it."
  }
}

run "custom_silver_role_defaults_to_the_lakes" {
  command = plan

  variables {
    data_source = run.data_source
    silver      = { custom = { script = "tests/fixtures/custom_silver.py" } }
  }

  assert {
    condition     = output.silver_job.role_arn == "arn:aws:iam::123456789012:role/acme-silver-glue"
    error_message = "Without role_arn the job runs as the lake's Glue role."
  }
}

run "custom_silver_config_is_passed_as_pipeline_config" {
  command = plan

  variables {
    data_source = run.data_source
    silver      = { custom = { script = "tests/fixtures/custom_silver.py", config = { tenant = "acme" } } }
  }

  assert {
    condition     = jsondecode(base64decode(output.silver_job.default_arguments["--pipeline_config"])) == { tenant = "acme" }
    error_message = "custom.config reaches the job base64 in --pipeline_config, as given."
  }

  assert {
    condition     = jsondecode(base64decode(yamldecode(output.dag_yaml).vendor__orders_raw.tasks[2].script_args["--pipeline_config"])) == { tenant = "acme" }
    error_message = "The DAG's silver task passes it too."
  }
}

run "no_custom_silver_job_for_a_shared_silver" {
  command = plan

  variables {
    data_source = run.data_source
  }

  assert {
    condition     = output.silver_job == null && output.airflow_policy_json == null
    error_message = "silver.config runs the lake's shared job: no job, no policy of the pipeline's."
  }
}

run "custom_silver_dag_task" {
  command = plan

  variables {
    data_source = run.data_source
    name        = "countries_raw"
    bronze = {
      standard = { for k, v in jsondecode(file("../../../tests/fixtures/configs/api/vendor.json")).resources[1] : k => v if k != "name" }
    }
    silver = { custom = { script = "tests/fixtures/custom_silver.py", config = { tenant = "acme" } } }
  }

  assert {
    condition     = yamldecode(output.dag_yaml).vendor__countries_raw.tasks[2].task_id == "silver__countries_raw" && yamldecode(output.dag_yaml).vendor__countries_raw.tasks[2].job_name == "silver-vendor-countries-raw"
    error_message = "The silver task runs the pipeline's custom job, not the shared one."
  }

  assert {
    condition     = yamldecode(output.dag_yaml) == yamldecode(file("../../../tests/fixtures/dags/vendor__countries_custom.yaml"))
    error_message = "The custom-silver countries_raw pipeline renders the DAG file the DagBag test loads."
  }
}

run "custom_silver_policy" {
  command = plan

  variables {
    data_source = run.data_source
    silver      = { custom = { script = "tests/fixtures/custom_silver.py" } }
  }

  assert {
    condition = jsondecode(output.airflow_policy_json).Statement == [{
      Sid      = "RunSilver"
      Effect   = "Allow"
      Action   = ["glue:StartJobRun", "glue:GetJobRun", "glue:GetJobRuns", "glue:GetJob", "glue:BatchStopJobRun"]
      Resource = ["arn:aws:glue:eu-west-1:123456789012:job/silver-vendor-orders-raw"]
    }]
    error_message = "The policy grants the job-run actions on exactly the pipeline's custom job."
  }
}

run "writes_the_silver_pool_import_file" {
  command = plan

  variables {
    data_source = run.data_source
    dag_bucket  = "airflow-dags"
    dag_prefix  = "dags/vendor"
  }

  assert {
    condition = (
      aws_s3_object.silver_pools[0].bucket == "airflow-dags"
      && aws_s3_object.silver_pools[0].key == "dags/vendor/silver__vendor__orders_raw.pools.json"
      && jsondecode(aws_s3_object.silver_pools[0].content) == jsondecode(file("../../../tests/fixtures/pools/silver__vendor__orders_raw.pools.json"))
    )
    error_message = "The silver pool is written in the `airflow pools import` format beside the DAG: one slot, held while the Glue wait is deferred."
  }
}

run "no_silver_pool_file_without_a_dag_bucket" {
  command = plan

  variables {
    data_source = run.data_source
  }

  assert {
    condition     = length(aws_s3_object.silver_pools) == 0
    error_message = "Without a dag_bucket nothing is written (the silver_pool output remains)."
  }
}

run "no_silver_pool_file_without_silver" {
  command = plan

  variables {
    data_source = run.data_source
    dag_bucket  = "airflow-dags"
    silver      = null
  }

  assert {
    condition     = length(aws_s3_object.silver_pools) == 0
    error_message = "A pipeline without silver has no silver pool."
  }
}
