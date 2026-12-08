# Offline: mocked AWS provider, plan only. One db table as a pipeline on a data source built by
# the data_source module: with the paged-snapshot and windowed-backfill state machines (the first
# run) and without them (the second), with the repo's sample config.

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
  # The data source (first runs): the connection of the sample config.
  source_id                 = "core_banking"
  kind                      = "db"
  connection                = jsondecode(file("../../../tests/fixtures/configs/db/core_banking.json")).connection
  function                  = { image_uri = "123456789012.dkr.ecr.eu-west-1.amazonaws.com/db:v1" }
  max_concurrency           = 2
  create_function_role      = true
  create_state_machine_role = true
  db = {
    vpc_id      = "vpc-1"
    subnet_ids  = ["subnet-1"]
    cidr_blocks = ["10.0.0.10/32"]
  }
  lake = {
    bucket                      = "bronze-bucket"
    bronze_root                 = "s3://bronze-bucket/bronze"
    warehouse                   = "s3://bronze-bucket/silver"
    artifacts_root              = "s3://bronze-bucket/artifacts"
    silver_job_name             = "acme-silver"
    glue_role_arn               = "arn:aws:iam::123456789012:role/acme-silver-glue"
    silver_glue_zip             = "s3://bronze-bucket/artifacts/glue/silver_glue.zip"
    glue_security_configuration = null
    common_arguments            = { "--warehouse" = "s3://bronze-bucket/silver" }
    glue_job_defaults = {
      glue_version      = "6.0"
      worker_type       = "G.1X"
      number_of_workers = 2
      command           = "glueetl"
      python_version    = "3"
    }
  }

  # The pipeline: the sample's transactions table (a cursor table), without its name.
  name = "transactions"
  bronze = {
    standard = {
      for k, v in jsondecode(file("../../../tests/fixtures/configs/db/core_banking.json")).tables[0] : k => v if k != "name"
    }
  }
  silver = { config = jsondecode(file("../../../tests/fixtures/configs/silver/silver_core_banking_transactions.json")) }
}

run "data_source" {
  command = plan

  module {
    source = "../data_source"
  }

  variables {
    snapshot_state_machine = {}
    backfill_state_machine = {}
    alarm_actions          = ["arn:aws:sns:eu-west-1:123456789012:lake-alerts"]
  }

  override_resource {
    target          = module.bronze_db[0].aws_sfn_state_machine.snapshot[0]
    override_during = plan
    values          = { arn = "arn:aws:states:eu-west-1:123456789012:stateMachine:bronze-db-core-banking-parallel-snapshot" }
  }

  override_resource {
    target          = module.bronze_db[0].aws_sfn_state_machine.backfill[0]
    override_during = plan
    values          = { arn = "arn:aws:states:eu-west-1:123456789012:stateMachine:bronze-db-core-banking-parallel-backfill" }
  }
}

run "data_source_without_state_machines" {
  command = plan

  module {
    source = "../data_source"
  }
}

# --- The bronze configs: the pipeline's and its _parallel one -----------------------------------

run "renders_the_bronze_config" {
  command = plan

  variables {
    data_source = run.data_source
  }

  # The fixture is what tf:configs' checks validate with config.py (tests/orchestration/test_airflow.py).
  assert {
    condition     = jsondecode(output.bronze_config) == jsondecode(file("../../../tests/fixtures/configs/db/core_banking__transactions.json"))
    error_message = "One table named after the pipeline, dlt pipeline name <source_id>__<name>, the data source's connection with its secret references unresolved, bucket_url the lake's bronze root, dataset_name the source_id."
  }
}

run "renders_the_parallel_bronze_config" {
  command = plan

  variables {
    data_source = run.data_source
  }

  assert {
    condition     = jsondecode(output.parallel_bronze_config).pipeline_name == "core_banking__transactions_parallel"
    error_message = "Paged snapshots and windowed backfills run under <source_id>__<name>_parallel, never the incremental's dlt pipeline name."
  }

  assert {
    condition = (
      { for k, v in jsondecode(output.parallel_bronze_config) : k => v if k != "pipeline_name" }
      == { for k, v in jsondecode(file("../../../tests/fixtures/configs/db/core_banking__transactions.json")) : k => v if k != "pipeline_name" }
    )
    error_message = "Otherwise the _parallel config is the pipeline's bronze config."
  }
}

# --- page_size: a paged snapshot on the data source's snapshot state machine ---------------------

run "page_size_needs_the_snapshot_state_machine" {
  command = plan

  variables {
    data_source = run.data_source_without_state_machines
    schedule    = { cron = "@weekly", mode = "full", page_size = 500000 }
  }

  expect_failures = [var.schedule]
}

run "extra_page_size_needs_the_snapshot_state_machine" {
  command = plan

  variables {
    data_source     = run.data_source_without_state_machines
    extra_schedules = { weekly_full = { cron = "@weekly", mode = "full", page_size = 500000 } }
  }

  expect_failures = [var.extra_schedules]
}

run "page_size_is_a_full_snapshot" {
  command = plan

  variables {
    data_source = run.data_source
    schedule    = { cron = "@hourly", mode = "incremental", page_size = 500000 }
  }

  expect_failures = [var.schedule]
}

run "extra_page_size_is_a_full_snapshot" {
  command = plan

  variables {
    data_source     = run.data_source
    extra_schedules = { hourly = { cron = "@hourly", mode = "incremental", page_size = 500000 } }
  }

  expect_failures = [var.extra_schedules]
}

run "page_size_is_a_positive_whole_number" {
  command = plan

  variables {
    data_source = run.data_source
    schedule    = { cron = "@weekly", mode = "full", page_size = 0 }
  }

  expect_failures = [var.schedule]
}

run "extra_page_size_is_a_positive_whole_number" {
  command = plan

  variables {
    data_source     = run.data_source
    extra_schedules = { weekly_full = { cron = "@weekly", mode = "full", page_size = 2.5 } }
  }

  expect_failures = [var.extra_schedules]
}

run "page_size_on_a_data_source_with_the_snapshot_state_machine" {
  command = plan

  variables {
    data_source     = run.data_source
    schedule        = { cron = "@weekly", mode = "full", page_size = 500000 }
    extra_schedules = { monthly = { cron = "@monthly", mode = "full", page_size = 100000 } }
  }

  assert {
    condition     = output.schedule.page_size == 500000 && output.extra_schedules.monthly.page_size == 100000
    error_message = "page_size is accepted on a full schedule of a data source with the snapshot state machine."
  }
}

# --- The main DAG: routes to the paged-snapshot and windowed-backfill state machines --------------

run "main_dag_routes_to_the_state_machines" {
  command = plan

  variables {
    data_source = run.data_source
    schedule    = { cron = "*/15 * * * *", mode = "incremental", loop = true }
  }

  assert {
    condition     = [for t in yamldecode(output.dag_yaml).core_banking__transactions.tasks : t.task_id] == ["ingest_needed", "ingest_route", "ingest", "ingest_loop", "ingest_snapshot", "ingest_windows", "silver__transactions"]
    error_message = "ingest_route picks ingest, ingest_loop (drain loop), ingest_snapshot (paged snapshot) or ingest_windows (windowed backfill); silver after whichever ran."
  }

  assert {
    condition = yamldecode(output.dag_yaml).core_banking__transactions.tasks[1].op_kwargs == {
      mode      = "{{ params.mode }}"
      loop      = "{{ params.loop }}"
      page_size = "{{ params.page_size | tojson }}"
      windows   = "{{ params.windows | tojson }}"
    }
    error_message = "The route gets the run's mode, loop, page_size and windows."
  }

  assert {
    condition = (
      yamldecode(output.dag_yaml).core_banking__transactions.params.page_size.default == null
      && yamldecode(output.dag_yaml).core_banking__transactions.params.page_size.type == ["null", "integer"]
      && yamldecode(output.dag_yaml).core_banking__transactions.params.page_size.minimum == 1
      && yamldecode(output.dag_yaml).core_banking__transactions.params.windows.default == null
      && yamldecode(output.dag_yaml).core_banking__transactions.params.windows.type == ["null", "integer"]
      && yamldecode(output.dag_yaml).core_banking__transactions.params.windows.minimum == 1
    )
    error_message = "page_size and windows are params (manual runs and trigger confs set them), unset by default."
  }

  assert {
    condition = (
      yamldecode(output.dag_yaml).core_banking__transactions.tasks[4].operator == "airflow.providers.amazon.aws.operators.step_function.StepFunctionStartExecutionOperator"
      && yamldecode(output.dag_yaml).core_banking__transactions.tasks[4].state_machine_arn == "arn:aws:states:eu-west-1:123456789012:stateMachine:bronze-db-core-banking-parallel-snapshot"
      && yamldecode(output.dag_yaml).core_banking__transactions.tasks[4].pool == "ingest__core_banking"
      && yamldecode(output.dag_yaml).core_banking__transactions.tasks[4].deferrable == true
      && yamldecode(output.dag_yaml).core_banking__transactions.tasks[4].dependencies == ["ingest_route"]
      && yamldecode(output.dag_yaml).core_banking__transactions.tasks[5].operator == "airflow.providers.amazon.aws.operators.step_function.StepFunctionStartExecutionOperator"
      && yamldecode(output.dag_yaml).core_banking__transactions.tasks[5].state_machine_arn == "arn:aws:states:eu-west-1:123456789012:stateMachine:bronze-db-core-banking-parallel-backfill"
      && yamldecode(output.dag_yaml).core_banking__transactions.tasks[5].pool == "ingest__core_banking"
      && yamldecode(output.dag_yaml).core_banking__transactions.tasks[5].deferrable == true
      && yamldecode(output.dag_yaml).core_banking__transactions.tasks[5].dependencies == ["ingest_route"]
    )
    error_message = "ingest_snapshot and ingest_windows start the data source's state machines, deferred, in the ingest pool."
  }

  assert {
    condition = jsondecode(replace(replace(replace(
      yamldecode(output.dag_yaml).core_banking__transactions.tasks[4].state_machine_input,
      "{{ params.page_size | tojson }}", "500000"), "{% raw %}", ""), "{% endraw %}", "")) == {
      source_id      = "core_banking"
      table          = "transactions"
      page_size      = 500000
      partition_date = "{{ (params.run_date or dag_run.run_after.strftime('%Y-%m-%d')) }}"
      config         = jsondecode(output.parallel_bronze_config)
    }
    error_message = "The paged snapshot's execution input: the table, page_size, the run date and the _parallel config inline."
  }

  assert {
    condition = jsondecode(replace(replace(replace(
      yamldecode(output.dag_yaml).core_banking__transactions.tasks[5].state_machine_input,
      "{{ params.windows | tojson }}", "12"), "{% raw %}", ""), "{% endraw %}", "")) == {
      source_id      = "core_banking"
      table          = "transactions"
      windows        = 12
      partition_date = "{{ (params.run_date or dag_run.run_after.strftime('%Y-%m-%d')) }}"
      config         = jsondecode(output.parallel_bronze_config)
    }
    error_message = "The windowed backfill's execution input: the table, windows, the run date and the _parallel config inline."
  }

  assert {
    condition     = yamldecode(output.dag_yaml).core_banking__transactions.tasks[6].dependencies == ["ingest", "ingest_loop", "ingest_snapshot", "ingest_windows"]
    error_message = "Silver waits for whichever ingest ran (none_failed)."
  }
}

run "a_full_schedule_with_page_size_defaults_the_param" {
  command = plan

  variables {
    data_source = run.data_source
    schedule    = { cron = "@weekly", mode = "full", page_size = 500000 }
  }

  assert {
    condition     = yamldecode(output.dag_yaml).core_banking__transactions.params.page_size.default == 500000
    error_message = "A scheduled run takes the schedule's page_size."
  }
}

run "main_dag_without_state_machines" {
  command = plan

  variables {
    data_source = run.data_source_without_state_machines
    schedule    = { cron = "@hourly", mode = "incremental" }
  }

  assert {
    condition     = [for t in yamldecode(output.dag_yaml).core_banking__transactions.tasks : t.task_id] == ["ingest_needed", "ingest", "silver__transactions"]
    error_message = "Without the state machines: no route, no ingest_snapshot or ingest_windows."
  }

  assert {
    condition     = !contains(keys(yamldecode(output.dag_yaml).core_banking__transactions.params), "page_size") && !contains(keys(yamldecode(output.dag_yaml).core_banking__transactions.params), "windows")
    error_message = "Nor the page_size and windows params."
  }
}

run "a_snapshot_table_has_no_windowed_backfill" {
  command = plan

  variables {
    data_source = run.data_source
    name        = "branches"
    bronze = {
      standard = { for k, v in jsondecode(file("../../../tests/fixtures/configs/db/core_banking.json")).tables[1] : k => v if k != "name" }
    }
    silver   = null
    schedule = { cron = "@daily", mode = "full" }
  }

  assert {
    condition     = [for t in yamldecode(output.dag_yaml).core_banking__branches.tasks : t.task_id] == ["ingest_needed", "ingest_route", "ingest", "ingest_snapshot"]
    error_message = "A table without a cursor never backfills: a paged snapshot, but no ingest_windows."
  }

  assert {
    condition     = yamldecode(output.dag_yaml).core_banking__branches.tasks[1].op_kwargs == { mode = "{{ params.mode }}", page_size = "{{ params.page_size | tojson }}" }
    error_message = "The route gets the mode and page_size only."
  }
}

# --- The table's alarms: the EMF metrics bronze_db emits when an error ends a run -----------------

run "emf_alarms_per_table" {
  command = plan

  variables {
    data_source = run.data_source
  }

  assert {
    condition = jsonencode({ for k, a in aws_cloudwatch_metric_alarm.emf : a.alarm_name => [a.namespace, a.metric_name, a.dimensions] }) == jsonencode({
      "bronze-db-core-banking-transactions-preflightfailed"           = ["bronze_db", "PreflightFailed", { pipeline = "core_banking__transactions", table = "transactions" }]
      "bronze-db-core-banking-transactions-connectorxfailed"          = ["bronze_db", "ConnectorXFailed", { pipeline = "core_banking__transactions", table = "transactions" }]
      "bronze-db-core-banking-transactions-backendchanged"            = ["bronze_db", "BackendChanged", { pipeline = "core_banking__transactions", table = "transactions" }]
      "bronze-db-core-banking-parallel-transactions-preflightfailed"  = ["bronze_db", "PreflightFailed", { pipeline = "core_banking__transactions_parallel", table = "transactions" }]
      "bronze-db-core-banking-parallel-transactions-connectorxfailed" = ["bronze_db", "ConnectorXFailed", { pipeline = "core_banking__transactions_parallel", table = "transactions" }]
      "bronze-db-core-banking-parallel-transactions-backendchanged"   = ["bronze_db", "BackendChanged", { pipeline = "core_banking__transactions_parallel", table = "transactions" }]
    })
    error_message = "One alarm per metric for each dlt pipeline name the table runs under (the parallel function's _parallel one with the state machines), named after the function that emits it."
  }

  assert {
    condition = alltrue([for a in aws_cloudwatch_metric_alarm.emf : (
      a.alarm_actions == toset(["arn:aws:sns:eu-west-1:123456789012:lake-alerts"])
      && a.ok_actions == toset(["arn:aws:sns:eu-west-1:123456789012:lake-alerts"])
      && a.threshold == 1 && a.treat_missing_data == "notBreaching"
    )])
    error_message = "The alarms notify the data source's alarm_actions on the first error."
  }
}

run "emf_alarms_without_state_machines" {
  command = plan

  variables {
    data_source = run.data_source_without_state_machines
  }

  assert {
    condition     = sort([for a in aws_cloudwatch_metric_alarm.emf : a.alarm_name]) == tolist(["bronze-db-core-banking-transactions-backendchanged", "bronze-db-core-banking-transactions-connectorxfailed", "bronze-db-core-banking-transactions-preflightfailed"])
    error_message = "Without the state machines the table runs only under its own dlt pipeline name."
  }
}

# --- The DAG file tests/orchestration/test_airflow.py loads into a DagBag -----------------------

run "dag_file_with_state_machines" {
  command = plan

  variables {
    data_source = run.data_source
    schedule    = { cron = "*/15 * * * *", mode = "incremental", loop = true }
    extra_schedules = {
      weekly_full = { cron = "0 4 * * 0", mode = "full", page_size = 500000 }
    }
  }

  assert {
    condition     = yamldecode(output.dag_yaml) == yamldecode(file("../../../tests/fixtures/dags/core_banking__transactions.yaml"))
    error_message = "transactions, incremental through the drain loop plus a weekly paged snapshot, renders the DAG file the DagBag tests load."
  }

  assert {
    condition     = jsondecode(output.dag_spec) == jsondecode(file("../../../tests/fixtures/dags/core_banking__transactions.json"))
    error_message = "Its spec is the one the DagBag test rebuilds the standard tasks from (lake_airflow.pipeline_tasks) and compares with the YAML's main DAG."
  }

  assert {
    condition     = yamldecode(output.dag_yaml).core_banking__transactions__weekly_full.tasks[0].conf == { mode = "full", loop = false, page_size = 500000 }
    error_message = "The weekly trigger starts the main DAG with a full run and page_size: a paged snapshot."
  }
}

# --- Custom ingestion on a db data source with both state machines ------------------------------

run "custom_ingestion_gets_no_state_machines" {
  command = plan

  variables {
    data_source = run.data_source
    bronze      = { custom = { function_arn = "arn:aws:lambda:eu-west-1:123456789012:function:core-banking-transactions", timeout_s = 900 } }
    schedule    = { cron = "@hourly", mode = "incremental" }
  }

  assert {
    condition     = [for t in yamldecode(output.dag_yaml).core_banking__transactions.tasks : t.task_id] == ["ingest_needed", "ingest", "silver__transactions"]
    error_message = "The paged-snapshot and windowed-backfill state machines run the standard function's plan and finalize modes: a custom pipeline gets no ingest_snapshot or ingest_windows."
  }

  assert {
    condition     = !contains(keys(yamldecode(output.dag_yaml).core_banking__transactions.params), "page_size") && !contains(keys(yamldecode(output.dag_yaml).core_banking__transactions.params), "windows")
    error_message = "Nor the page_size and windows params."
  }

  assert {
    condition     = yamldecode(output.dag_yaml).core_banking__transactions.tasks[1].function_name == "arn:aws:lambda:eu-west-1:123456789012:function:core-banking-transactions"
    error_message = "ingest invokes the custom function."
  }

  assert {
    condition     = length(aws_cloudwatch_metric_alarm.emf) == 0
    error_message = "A custom function emits no bronze_db metrics: no alarms on them."
  }
}

run "custom_ingestion_rejects_page_size_beside_the_snapshot_state_machine" {
  command = plan

  variables {
    data_source = run.data_source
    bronze      = { custom = { function_arn = "arn:aws:lambda:eu-west-1:123456789012:function:core-banking-transactions", timeout_s = 900 } }
    schedule    = { cron = "@weekly", mode = "full", page_size = 100000 }
  }

  expect_failures = [var.schedule]
}

# --- A keys pipeline (keys_of, docs/silver/design.md S13) ----------------------------------------

# The target: the transactions pipeline above, its outputs are what keys_of takes.
run "keys_target" {
  command = plan

  variables {
    data_source = run.data_source
  }

  assert {
    condition     = output.keys_target.silver_pool == "silver__core_banking__transactions" && output.keys_target.silver_table == "silver.core_banking__transactions" && output.keys_target.custom_silver == false
    error_message = "A pipeline hands its keys pipeline its silver table and the one-slot pool of its silver writer."
  }
}

run "a_keys_pipeline_derives_its_bronze_and_silver" {
  command = plan

  variables {
    keys_of     = run.keys_target
    data_source = null
    bronze      = null
    silver      = null
    name        = "transactions_keys"
    schedule    = { cron = "0 4 * * 0", mode = "full" }
  }

  assert {
    condition = jsondecode(output.bronze_config).tables == [{
      name        = "transactions_keys"
      schema      = "dbo"
      table       = "Transactions"
      primary_key = ["TransactionId"]
      where       = "BranchCode <> 'TEST'"
      columns     = ["TransactionId"]
    }]
    error_message = "The keys pipeline's bronze is the target's table, schema, where and primary_key, restricted to the source columns behind the silver key, with no cursor and no chunking."
  }

  assert {
    condition     = jsondecode(output.bronze_config).pipeline_name == "core_banking__transactions_keys" && jsondecode(output.bronze_config).dataset_name == "core_banking" && jsondecode(output.bronze_config).connection == jsondecode(file("../../../tests/fixtures/configs/db/core_banking.json")).connection
    error_message = "It lands under its own dlt pipeline name, in the data source's bronze root, over the target's data source connection."
  }

  assert {
    condition = jsondecode(output.silver_config) == {
      source_id  = "core_banking"
      table      = "transactions_keys"
      kind       = "db"
      deletes_of = "transactions"
      columns    = [{ name = "transaction_id", source = "TransactionId" }]
      key        = ["transaction_id"]
    }
    error_message = "The keys pipeline's silver is the keys form: the target's key columns with their source, the target's table as deletes_of."
  }

  assert {
    condition     = output.silver_table == "silver.core_banking__transactions" && output.silver_pool == null
    error_message = "It writes the target's table and owns no pool."
  }

  assert {
    condition     = [for t in yamldecode(output.dag_yaml).core_banking__transactions_keys.tasks : t.pool if t.task_id == "silver__transactions_keys"] == ["silver__core_banking__transactions"]
    error_message = "The keys pipeline's silver task runs in its target's silver pool."
  }

  assert {
    condition     = jsondecode(output.dag_spec).pools.silver == "silver__core_banking__transactions" && jsondecode(output.dag_spec).asset.name == "silver.core_banking__transactions"
    error_message = "Its spec (a custom DAG's input) names the target's silver pool and Asset, as its silver task does."
  }

  assert {
    condition     = [for t in yamldecode(output.dag_yaml).core_banking__transactions_keys.tasks : t.pool if t.task_id == "ingest"] == ["ingest__core_banking"]
    error_message = "Its ingestion runs in the target's data source's ingest pool."
  }

  assert {
    condition     = output.schedule.mode == "full" && yamldecode(output.dag_yaml).core_banking__transactions_keys.params.mode.enum == ["full"]
    error_message = "A keys pipeline runs mode = full only."
  }
}

run "a_keys_pipeline_takes_the_targets_snapshot_guard_and_string_cleaning" {
  command = plan

  variables {
    keys_of = {
      keys_target = merge(run.keys_target.keys_target, {
        silver_config = merge(run.keys_target.keys_target.silver_config, {
          snapshot_guard  = 0.8
          string_cleaning = { trim = true }
        })
      })
    }
    data_source = null
    bronze      = null
    silver      = null
    name        = "transactions_keys"
  }

  assert {
    condition     = jsondecode(output.silver_config).snapshot_guard == 0.8 && jsondecode(output.silver_config).string_cleaning == { trim = true }
    error_message = "The keys form carries the target's snapshot_guard and string_cleaning, so keys compare equal."
  }
}

run "a_keys_pipeline_rejects_a_data_source" {
  command = plan

  variables {
    keys_of     = run.keys_target
    data_source = run.data_source
    bronze      = null
    silver      = null
    name        = "transactions_keys"
  }

  expect_failures = [var.data_source]
}

run "a_keys_pipeline_rejects_bronze" {
  command = plan

  variables {
    keys_of     = run.keys_target
    data_source = null
    silver      = null
    name        = "transactions_keys"
  }

  expect_failures = [var.bronze]
}

run "a_keys_pipeline_rejects_silver" {
  command = plan

  variables {
    keys_of     = run.keys_target
    data_source = null
    bronze      = null
    name        = "transactions_keys"
  }

  expect_failures = [var.silver]
}

run "a_pipeline_needs_a_data_source_or_keys_of" {
  command = plan

  variables {
    data_source = null
  }

  expect_failures = [var.data_source]
}

run "keys_of_rejects_something_that_is_not_a_pipeline" {
  command = plan

  variables {
    keys_of     = { name = "transactions" }
    data_source = null
    bronze      = null
    silver      = null
    name        = "transactions_keys"
  }

  expect_failures = [var.keys_of]
}

run "keys_of_rejects_an_api_target" {
  command = plan

  variables {
    keys_of     = { keys_target = merge(run.keys_target.keys_target, { data_source = merge(run.data_source, { kind = "api" }) }) }
    data_source = null
    bronze      = null
    silver      = null
    name        = "transactions_keys"
  }

  expect_failures = [var.keys_of]
}

run "keys_of_rejects_custom_ingestion" {
  command = plan

  variables {
    keys_of     = { keys_target = merge(run.keys_target.keys_target, { bronze = null }) }
    data_source = null
    bronze      = null
    silver      = null
    name        = "transactions_keys"
  }

  expect_failures = [var.keys_of]
}

run "keys_of_rejects_a_query_target" {
  command = plan

  variables {
    keys_of     = { keys_target = merge(run.keys_target.keys_target, { bronze = { query = "SELECT 1 AS id", primary_key = ["id"] } }) }
    data_source = null
    bronze      = null
    silver      = null
    name        = "transactions_keys"
  }

  expect_failures = [var.keys_of]
}

run "keys_of_rejects_a_target_without_silver" {
  command = plan

  variables {
    keys_of     = { keys_target = merge(run.keys_target.keys_target, { silver_config = null, silver_table = null, silver_pool = null }) }
    data_source = null
    bronze      = null
    silver      = null
    name        = "transactions_keys"
  }

  expect_failures = [var.keys_of]
}

run "keys_of_rejects_a_target_with_custom_silver" {
  command = plan

  variables {
    keys_of     = { keys_target = merge(run.keys_target.keys_target, { silver_config = null, custom_silver = true }) }
    data_source = null
    bronze      = null
    silver      = null
    name        = "transactions_keys"
  }

  expect_failures = [var.keys_of]
}

run "keys_of_rejects_a_target_that_is_not_scd2" {
  command = plan

  variables {
    keys_of = {
      keys_target = merge(run.keys_target.keys_target, {
        silver_config = merge(run.keys_target.keys_target.silver_config, { write_mode = "append" })
      })
    }
    data_source = null
    bronze      = null
    silver      = null
    name        = "transactions_keys"
  }

  expect_failures = [var.keys_of]
}

run "keys_of_rejects_an_integer_cursor" {
  command = plan

  variables {
    keys_of = {
      keys_target = merge(run.keys_target.keys_target, {
        bronze = merge(run.keys_target.keys_target.bronze, {
          cursor = { column = "Id", type = "integer", initial_value = 0 }
        })
      })
    }
    data_source = null
    bronze      = null
    silver      = null
    name        = "transactions_keys"
  }

  expect_failures = [var.keys_of]
}

run "keys_of_rejects_a_keys_pipeline_as_the_target" {
  command = plan

  variables {
    keys_of = {
      keys_target = merge(run.keys_target.keys_target, {
        silver_config = merge(run.keys_target.keys_target.silver_config, { deletes_of = "transactions" })
      })
    }
    data_source = null
    bronze      = null
    silver      = null
    name        = "transactions_keys"
  }

  expect_failures = [var.keys_of]
}

run "a_keys_pipeline_rejects_an_incremental_schedule" {
  command = plan

  variables {
    keys_of     = run.keys_target
    data_source = null
    bronze      = null
    silver      = null
    name        = "transactions_keys"
    schedule    = { cron = "@hourly", mode = "incremental" }
  }

  expect_failures = [var.schedule]
}

run "a_keys_pipeline_rejects_page_size" {
  command = plan

  variables {
    keys_of     = run.keys_target
    data_source = null
    bronze      = null
    silver      = null
    name        = "transactions_keys"
    schedule    = { cron = "@weekly", mode = "full", page_size = 1000 }
  }

  expect_failures = [var.schedule]
}

run "a_keys_pipeline_rejects_a_looping_schedule" {
  command = plan

  variables {
    keys_of     = run.keys_target
    data_source = null
    bronze      = null
    silver      = null
    name        = "transactions_keys"
    schedule    = { cron = "@weekly", mode = "full", loop = true }
  }

  expect_failures = [var.schedule]
}

run "a_keys_pipeline_rejects_an_extra_schedule_that_is_not_full" {
  command = plan

  variables {
    keys_of         = run.keys_target
    data_source     = null
    bronze          = null
    silver          = null
    name            = "transactions_keys"
    extra_schedules = { hourly = { cron = "@hourly", mode = "incremental" } }
  }

  expect_failures = [var.extra_schedules]
}

run "a_keys_pipeline_accepts_a_full_extra_schedule" {
  command = plan

  variables {
    keys_of         = run.keys_target
    data_source     = null
    bronze          = null
    silver          = null
    name            = "transactions_keys"
    extra_schedules = { monthly = { cron = "@monthly", mode = "full" } }
  }

  assert {
    condition     = output.extra_schedules.monthly.mode == "full"
    error_message = "A full extra schedule is accepted."
  }
}
