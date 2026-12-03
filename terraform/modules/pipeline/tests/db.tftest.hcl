# Offline: mocked AWS provider, plan only. kind = "db", the sample source: transactions
# incremental (drain loop), branches (a snapshot table) daily full, and transactions as a
# weekly paged snapshot.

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
  mock_resource "aws_sfn_state_machine" {
    defaults = { arn = "arn:aws:states:eu-west-1:123456789012:stateMachine:sm" }
  }
}

override_resource {
  target          = module.bronze_db[0].module.function.aws_lambda_function.this
  override_during = plan
  values          = { arn = "arn:aws:lambda:eu-west-1:123456789012:function:bronze-db-core-banking" }
}

override_resource {
  target          = module.bronze_db[0].module.drain_loop[0].aws_sfn_state_machine.this
  override_during = plan
  values          = { arn = "arn:aws:states:eu-west-1:123456789012:stateMachine:bronze-db-core-banking-loop" }
}

override_resource {
  target          = module.bronze_db[0].module.parallel[0].aws_lambda_function.this
  override_during = plan
  values          = { arn = "arn:aws:lambda:eu-west-1:123456789012:function:bronze-db-core-banking-parallel" }
}

override_resource {
  target          = module.bronze_db[0].aws_sfn_state_machine.snapshot[0]
  override_during = plan
  values          = { arn = "arn:aws:states:eu-west-1:123456789012:stateMachine:bronze-db-core-banking-parallel-snapshot" }
}

variables {
  # Roles are off by default; these tests exercise the created-role path.
  create_function_role      = true
  create_state_machine_role = true

  source_id = "core_banking"
  kind      = "db"
  config    = jsondecode(file("../../../tests/fixtures/configs/db/core_banking.json"))
  function  = { image_uri = "123456789012.dkr.ecr.eu-west-1.amazonaws.com/db:v1" }
  db        = { vpc_id = "vpc-1", subnet_ids = ["subnet-1"], cidr_blocks = ["10.0.0.10/32"] }

  lake = {
    bucket                      = "lake"
    bronze_root                 = "s3://lake/bronze"
    warehouse                   = "s3://lake/silver"
    artifacts_root              = "s3://lake/artifacts"
    silver_job_name             = "acme-silver"
    glue_role_arn               = "arn:aws:iam::123456789012:role/acme-silver-glue"
    silver_glue_zip             = "s3://lake/artifacts/glue/silver_glue.zip"
    glue_security_configuration = null
    common_arguments = {
      "--extra-py-files"                   = "s3://lake/artifacts/glue/silver_glue.zip"
      "--datalake-formats"                 = "iceberg"
      "--conf"                             = "spark.sql.extensions=x"
      "--warehouse"                        = "s3://lake/silver"
      "--enable-continuous-cloudwatch-log" = "true"
      "--job-language"                     = "python"
    }
    glue_job_defaults = {
      glue_version      = "6.0"
      worker_type       = "G.1X"
      number_of_workers = 2
      command           = "glueetl"
      python_version    = "3"
    }
  }

  silver = {
    transactions = { config = jsondecode(file("../../../tests/fixtures/configs/silver/silver_core_banking_transactions.json")) }
    branches     = { config = jsondecode(file("../../../tests/fixtures/configs/silver/silver_core_banking_branches.json")) }
  }

  schedules = {
    incremental   = { mode = "incremental", tables = ["transactions"], schedule = "*/30 * * * *", loop = true }
    branches_full = { mode = "full", tables = ["branches"], schedule = "0 3 * * *", timezone = "Africa/Johannesburg" }
    weekly_full   = { mode = "full", tables = ["transactions"], schedule = "0 4 * * 0", page_size = 500000 }
  }
}

run "dags" {
  command = plan

  assert {
    condition     = jsonencode(output.dag_ids) == jsonencode(["core_banking__branches_full", "core_banking__incremental", "core_banking__manual", "core_banking__weekly_full"])
    error_message = "One DAG per group plus the manual DAG."
  }

  assert {
    condition     = jsondecode(yamldecode(output.dag_yaml).core_banking__incremental.tasks[1].state_machine_input).event.tables == ["transactions"]
    error_message = "The incremental group drains the loop with its own tables."
  }

  assert {
    condition = (
      yamldecode(output.dag_yaml).core_banking__branches_full.timezone == "Africa/Johannesburg"
      && jsondecode(yamldecode(output.dag_yaml).core_banking__branches_full.tasks[1].payload).tables == ["branches"]
      && yamldecode(output.dag_yaml).core_banking__branches_full.tasks[1].function_name == output.function_arn
    )
    error_message = "The snapshot table's daily full invokes the function with tables = [branches], in its timezone."
  }

  assert {
    condition = (
      yamldecode(output.dag_yaml).core_banking__weekly_full.tasks[1].state_machine_arn == output.snapshot_state_machine_arn
      && jsondecode(yamldecode(output.dag_yaml).core_banking__weekly_full.tasks[1].state_machine_input) == {
        source_id      = "core_banking"
        table          = "transactions"
        page_size      = 500000
        partition_date = "{{ (params.run_date or dag_run.run_after.strftime('%Y-%m-%d')) }}"
      }
    )
    error_message = "A group with page_size runs the paged-snapshot state machine with the run date."
  }

  assert {
    condition     = yamldecode(output.dag_yaml).core_banking__weekly_full.tasks[2].script_args["--mode"] == "full"
    error_message = "Silver reads the full folder after a paged snapshot."
  }

  assert {
    condition     = jsondecode(output.silver_configs.transactions).kind == "db"
    error_message = "db pipelines render kind = db."
  }

  assert {
    condition     = yamldecode(output.dag_yaml).core_banking__weekly_full.tasks[2].run_job_kwargs == { WorkerType = "G.2X", NumberOfWorkers = 4, Timeout = 120 }
    error_message = "The config's glue sizing goes into run_job_kwargs."
  }
}

run "parallel_function" {
  command = plan

  assert {
    condition     = jsondecode(output.parallel_config_json).pipeline_name == "core_banking_parallel" && jsondecode(output.parallel_config_json).dataset_name == "core_banking"
    error_message = "Paged snapshots run on their own function with their own pipeline_name, same dataset."
  }

  assert {
    condition     = jsondecode(output.config_json).bucket_url == "s3://lake/bronze" && jsondecode(output.config_json).pipeline_name == "core_banking"
    error_message = "The main function lands under the lake's bronze root."
  }

  assert {
    condition = toset(flatten([for s in jsondecode(output.airflow_policy_json).Statement : s.Resource])) == toset([
      output.function_arn,
      output.loop_state_machine_arn,
      output.snapshot_state_machine_arn,
      "arn:aws:states:eu-west-1:123456789012:execution:bronze-db-core-banking-loop:*",
      "arn:aws:states:eu-west-1:123456789012:execution:bronze-db-core-banking-parallel-snapshot:*",
      "arn:aws:glue:eu-west-1:123456789012:job/acme-silver",
    ])
    error_message = "The Airflow policy covers exactly the function, both state machines and the silver job; never the parallel function (only its state machine invokes it)."
  }
}

run "manual_defaults_to_cursor_tables" {
  command = plan

  assert {
    condition     = strcontains(yamldecode(output.dag_yaml).core_banking__manual.tasks[1].payload, "params.tables or ([\"transactions\"] if params.mode != \"full\" else none)")
    error_message = "Manual incremental and backfill runs default to the cursor tables: a snapshot table cannot run them."
  }
}

run "no_parallel_function_unless_needed" {
  command = plan

  variables {
    schedules = {
      incremental = { mode = "incremental", tables = ["transactions"], schedule = "*/30 * * * *", loop = true }
    }
  }

  assert {
    condition     = output.parallel_config_json == null && output.snapshot_state_machine_arn == null
    error_message = "No paged snapshot, no windowed backfill: no second function."
  }
}

run "windowed_backfill" {
  command = plan

  variables {
    db        = merge(var.db, { backfill_state_machine = true })
    schedules = {}
  }

  assert {
    condition     = output.backfill_state_machine_arn != null && output.parallel_config_json != null
    error_message = "The windowed backfill runs on the parallel function."
  }
}

run "manual_dag_starts_the_windowed_backfill" {
  command = plan

  variables {
    db = merge(var.db, { backfill_state_machine = true })
  }

  override_resource {
    target          = module.bronze_db[0].aws_sfn_state_machine.backfill[0]
    override_during = plan
    values          = { arn = "arn:aws:states:eu-west-1:123456789012:stateMachine:bronze-db-core-banking-parallel-backfill" }
  }

  assert {
    condition     = yamldecode(output.dag_yaml).core_banking__manual.params.windows.type == ["null", "integer"]
    error_message = "The manual DAG takes a window count for the state machine."
  }

  assert {
    condition = [for t in yamldecode(output.dag_yaml).core_banking__manual.tasks : [t.task_id, try(t.dependencies, [])]] == [
      ["ingest_needed", []],
      ["ingest_route", ["ingest_needed"]],
      ["ingest", ["ingest_route"]],
      ["ingest_windows", ["ingest_route"]],
      ["silver__branches", ["ingest", "ingest_windows"]],
      ["silver__transactions", ["ingest", "ingest_windows"]],
    ]
    error_message = "ingest_needed -> ingest_route branches to the function or the state machine; silver waits for whichever ran."
  }

  assert {
    condition = [for t in yamldecode(output.dag_yaml).core_banking__manual.tasks : [t.operator, t.python_callable] if t.task_id == "ingest_route"] == [
      ["airflow.providers.standard.operators.python.BranchPythonOperator", "lake_airflow.ingest_route"],
    ]
    error_message = "The branch is the shipped ingest_route callable."
  }

  assert {
    condition = [for t in yamldecode(output.dag_yaml).core_banking__manual.tasks : [t.operator, t.state_machine_arn, t.deferrable] if t.task_id == "ingest_windows"] == [
      ["airflow.providers.amazon.aws.operators.step_function.StepFunctionStartExecutionOperator", "arn:aws:states:eu-west-1:123456789012:stateMachine:bronze-db-core-banking-parallel-backfill", true],
    ]
    error_message = "mode=backfill with windows starts the windowed-backfill state machine (O6) and waits for it."
  }

  assert {
    condition = alltrue([for t in yamldecode(output.dag_yaml).core_banking__manual.tasks : alltrue([
      strcontains(t.state_machine_input, "\"table\": (params.tables or [\"transactions\"])[0]"),
      strcontains(t.state_machine_input, "\"windows\": params.windows"),
      strcontains(t.state_machine_input, "\"partition_date\": (params.run_date or"),
    ]) if t.task_id == "ingest_windows"])
    error_message = "The state machine gets {source_id, table, windows, partition_date}."
  }

  assert {
    condition     = contains(flatten([for s in jsondecode(output.airflow_policy_json).Statement : s.Resource]), "arn:aws:states:eu-west-1:123456789012:stateMachine:bronze-db-core-banking-parallel-backfill") && contains(flatten([for s in jsondecode(output.airflow_policy_json).Statement : s.Resource]), "arn:aws:states:eu-west-1:123456789012:execution:bronze-db-core-banking-parallel-backfill:*")
    error_message = "The Airflow role may start and watch the backfill state machine."
  }
}

run "custom_ingest_route_callable" {
  command = plan

  variables {
    db      = merge(var.db, { backfill_state_machine = true })
    airflow = { ingest_route_callable = "my_dags.route" }
  }

  override_resource {
    target          = module.bronze_db[0].aws_sfn_state_machine.backfill[0]
    override_during = plan
    values          = { arn = "arn:aws:states:eu-west-1:123456789012:stateMachine:bronze-db-core-banking-parallel-backfill" }
  }

  assert {
    condition     = [for t in yamldecode(output.dag_yaml).core_banking__manual.tasks : t.python_callable if t.task_id == "ingest_route"] == ["my_dags.route"]
    error_message = "airflow.ingest_route_callable replaces the manual DAG's branch callable."
  }
}

run "manual_dag_without_backfill_state_machine" {
  command = plan

  assert {
    condition     = [for t in yamldecode(output.dag_yaml).core_banking__manual.tasks : t.task_id] == ["ingest_needed", "ingest", "silver__branches", "silver__transactions"] && !contains(keys(yamldecode(output.dag_yaml).core_banking__manual.params), "windows")
    error_message = "Without the state machine the manual DAG invokes the function only."
  }
}

# --- The drain loop and the ingest operator (O7) ------------------------------------------

run "drain_loop_without_a_looping_group" {
  command = plan

  variables {
    schedules = {
      incremental = { mode = "incremental", tables = ["transactions"], schedule = "@hourly" }
      weekly_full = { mode = "full", tables = ["transactions"], schedule = "0 4 * * 0", page_size = 500000 }
    }
  }

  assert {
    condition     = output.loop_state_machine_arn != null
    error_message = "A source with a cursor table gets the drain loop though no group loops."
  }

  assert {
    condition = (
      yamldecode(output.dag_yaml).core_banking__incremental.tasks[1].operator == "airflow.providers.amazon.aws.operators.lambda_function.LambdaInvokeFunctionOperator"
      && yamldecode(output.dag_yaml).core_banking__incremental.tasks[1].function_name == output.function_arn
    )
    error_message = "Without loop the incremental group invokes the Lambda once, not the drain loop."
  }
}

run "snapshot_only_source_has_no_drain_loop" {
  command = plan

  variables {
    config = merge(jsondecode(file("../../../tests/fixtures/configs/db/core_banking.json")), {
      tables = [for t in jsondecode(file("../../../tests/fixtures/configs/db/core_banking.json")).tables : t if t.name == "branches"]
    })
    silver    = {}
    schedules = { branches_full = { mode = "full", tables = ["branches"], schedule = "0 3 * * *" } }
  }

  assert {
    condition     = output.loop_state_machine_arn == null && output.state_machine_role_arn == null
    error_message = "A source with only snapshot tables gets neither the drain loop nor its role."
  }
}

run "expression_is_rejected" {
  command = plan

  variables {
    schedules = { branches_full = { mode = "full", tables = ["branches"], schedule = "0 3 * * *", expression = "rate(1 day)" } }
  }

  expect_failures = [terraform_data.inputs]
}

# --- Validation ------------------------------------------------------------------------

run "incremental_group_with_snapshot_table" {
  command = plan
  variables {
    schedules = { incremental = { mode = "incremental", tables = ["branches"], schedule = "@hourly" } }
  }
  expect_failures = [terraform_data.inputs]
}

run "page_size_needs_one_full_table" {
  command = plan
  variables {
    schedules = { weekly_full = { mode = "full", tables = ["transactions", "branches"], schedule = "@weekly", page_size = 1000 } }
  }
  expect_failures = [terraform_data.inputs]
}

run "table_name_with_double_underscore" {
  command = plan
  variables {
    config = merge(jsondecode(file("../../../tests/fixtures/configs/db/core_banking.json")), {
      tables = [merge(jsondecode(file("../../../tests/fixtures/configs/db/core_banking.json")).tables[1], { name = "bran__ches" })]
    })
    silver    = {}
    schedules = {}
  }
  expect_failures = [terraform_data.inputs]
}

run "silver_kind_must_be_db" {
  command = plan
  variables {
    silver = { branches = { config = merge(jsondecode(file("../../../tests/fixtures/configs/silver/silver_core_banking_branches.json")), { kind = "api" }) } }
  }
  expect_failures = [terraform_data.inputs]
}

run "source_id_with_double_underscore" {
  command = plan
  variables {
    source_id = "core__banking"
  }
  expect_failures = [var.source_id]
}

# --- config_dir: the same pipeline from one folder per table ------------------------------
# tests/fixtures/core_banking is tests/fixtures/configs/db/core_banking.json, the two silver configs and
# the schedules above, split by table. It must render what the variables render.

run "config_dir" {
  command = plan

  variables {
    config     = null
    silver     = {}
    schedules  = {}
    config_dir = "tests/fixtures/core_banking"
  }

  assert {
    condition = (
      { for t in jsondecode(output.config_json).tables : t.name => t } == { for t in jsondecode(run.dags.config_json).tables : t.name => t }
      && { for k, v in jsondecode(output.config_json) : k => v if k != "tables" } == { for k, v in jsondecode(run.dags.config_json) : k => v if k != "tables" }
      && jsondecode(output.parallel_config_json).pipeline_name == "core_banking_parallel"
    )
    error_message = "bronze.yaml plus tables/<name>/bronze.yaml render the same bronze config (tables sorted by name)."
  }

  assert {
    condition     = output.silver_configs == run.dags.silver_configs
    error_message = "tables/<name>/silver.yaml is the table's silver config."
  }

  assert {
    condition     = yamldecode(output.dag_yaml) == yamldecode(run.dags.dag_yaml)
    error_message = "schedules.yaml renders the same DAGs as the schedules variable (page_size included)."
  }
}

run "config_dir_with_tables_in_config" {
  command = plan
  variables {
    config_dir = "tests/fixtures/core_banking"
  }
  expect_failures = [terraform_data.inputs]
}

# --- kind and the per-kind objects ------------------------------------------------------

run "db_defaults" {
  command = plan

  assert {
    condition     = module.bronze_db[0].memory_mb == 1024
    error_message = "A db function gets 1024 MB unless function.memory_mb says otherwise."
  }
}

run "db_settings" {
  command = plan

  variables {
    function = { image_uri = "123456789012.dkr.ecr.eu-west-1.amazonaws.com/db:v1", memory_mb = 2048, function_name = "core-banking-ingest" }
  }

  assert {
    condition     = module.bronze_db[0].memory_mb == 2048 && output.function_name == "core-banking-ingest" && output.parallel_function_name == "core-banking-ingest-parallel"
    error_message = "function.memory_mb and function.function_name reach both functions."
  }
}

run "db_object_is_required_for_db" {
  command = plan
  variables {
    db = null
  }
  expect_failures = [var.db]
}

run "api_object_is_rejected_for_db" {
  command = plan
  variables {
    api = { architecture = "x86_64" }
  }
  expect_failures = [var.api]
}

run "existing_roles" {
  command = plan

  variables {
    create_function_role            = false
    create_state_machine_role       = false
    existing_function_role_arn      = "arn:aws:iam::123456789012:role/iam-repo-core-banking-function"
    existing_state_machine_role_arn = "arn:aws:iam::123456789012:role/iam-repo-core-banking-states"
  }

  assert {
    condition     = output.role_arn == var.existing_function_role_arn && output.state_machine_role_arn == var.existing_state_machine_role_arn
    error_message = "The pipeline runs on the roles it is given."
  }
}
