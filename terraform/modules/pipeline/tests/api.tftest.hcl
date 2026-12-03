# Offline: mocked AWS provider, plan only. kind = "api", a mixed source: incremental orders
# (drain loop) and daily-full countries, with the repo's sample configs.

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
  config    = jsondecode(file("../../../tests/fixtures/configs/api/vendor.json"))
  function  = { image_uri = "123456789012.dkr.ecr.eu-west-1.amazonaws.com/api:v1" }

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
    orders_raw    = { config = jsondecode(file("../../../tests/fixtures/configs/silver/silver_vendor_orders.json")) }
    countries_raw = { config = jsondecode(file("../../../tests/fixtures/configs/silver/silver_vendor_countries.json")) }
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

run "silver_tasks" {
  command = plan

  assert {
    condition     = jsondecode(output.silver_configs.orders_raw) == jsondecode(file("../../../tests/fixtures/configs/silver/silver_vendor_orders.json"))
    error_message = "The rendered silver config is the table's config with source_id, table and kind (here already given)."
  }

  assert {
    condition = jsondecode(base64decode(yamldecode(output.dag_yaml).vendor__snapshot.tasks[2].script_args["--pipeline_config"])) == merge(
      jsondecode(file("../../../tests/fixtures/configs/silver/silver_vendor_countries.json")), { source_id = "vendor", table = "countries_raw", kind = "api" }
    )
    error_message = "The Glue task carries the rendered config base64 in --pipeline_config."
  }

  assert {
    condition = yamldecode(output.dag_yaml).vendor__snapshot.tasks[2].script_args == {
      "--pipeline_config" = base64encode(output.silver_configs.countries_raw)
      "--mode"            = "full"
      "--partition_date"  = "{{ (params.run_date or dag_run.run_after.strftime('%Y-%m-%d')) }}"
      "--bronze_root"     = "s3://lake/bronze"
      "--warehouse"       = "s3://lake/silver"
    }
    error_message = "Silver reads the group's mode folder for the run date (docs/silver/design.md S9)."
  }

  assert {
    condition = (
      yamldecode(output.dag_yaml).vendor__snapshot.tasks[2].operator == "airflow.providers.amazon.aws.operators.glue.GlueJobOperator"
      && yamldecode(output.dag_yaml).vendor__snapshot.tasks[2].job_name == "acme-silver"
      && yamldecode(output.dag_yaml).vendor__snapshot.tasks[2].trigger_rule == "none_failed"
      && yamldecode(output.dag_yaml).vendor__snapshot.tasks[2].pool == "silver__vendor"
      && yamldecode(output.dag_yaml).vendor__snapshot.tasks[2].dependencies == ["ingest"]
    )
    error_message = "One shared-job Glue task per table, none_failed behind ingest, in the source's pool."
  }

  assert {
    condition     = yamldecode(output.dag_yaml).vendor__snapshot.tasks[2].run_job_kwargs == { WorkerType = "G.1X", NumberOfWorkers = 2, Timeout = 60 }
    error_message = "Sizing goes into run_job_kwargs (defaults when the config has no glue)."
  }

  assert {
    condition = yamldecode(output.dag_yaml).vendor__snapshot.tasks[2].outlets == [{
      __type__ = "airflow.sdk.Asset"
      name     = "silver.vendor__countries_raw"
      uri      = "iceberg://glue_catalog/silver/vendor__countries_raw"
    }]
    error_message = "Each Glue task emits an Asset for its silver table."
  }

  assert {
    condition     = yamldecode(output.dag_yaml).vendor__snapshot.tasks[0].ignore_downstream_trigger_rules == false
    error_message = "ingest_needed skips ingest only; silver's none_failed decides (O5)."
  }

  assert {
    condition     = output.dag_s3_uri == "s3://airflow-dags/dags/vendor.yaml"
    error_message = "The YAML is written to <dag_bucket>/<dag_prefix>/<source_id>.yaml."
  }
}

run "manual_dag" {
  command = plan

  assert {
    condition     = yamldecode(output.dag_yaml).vendor__manual.schedule == null
    error_message = "The manual DAG is triggered by hand."
  }

  assert {
    condition     = toset(keys(yamldecode(output.dag_yaml).vendor__manual.params)) == toset(["mode", "window_start", "window_end", "tables", "run_date", "force_ingest"])
    error_message = "Manual params per O8."
  }

  assert {
    condition = yamldecode(output.dag_yaml).vendor__manual.tasks[1].payload == join("", [
      "{{ {\"source_id\": \"vendor\", \"mode\": params.mode, ",
      "\"tables\": params.tables or ([\"orders_raw\"] if params.mode != \"full\" else none), ",
      "\"window_start\": params.window_start or none, \"window_end\": params.window_end or none, ",
      "\"partition_date\": (params.run_date or dag_run.run_after.strftime('%Y-%m-%d'))} | tojson }}",
    ])
    error_message = "The manual ingest builds the Lambda event from the params."
  }

  assert {
    condition     = [for t in yamldecode(output.dag_yaml).vendor__manual.tasks : t.task_id] == ["ingest_needed", "ingest", "silver__countries_raw", "silver__orders_raw"]
    error_message = "The manual DAG runs silver for every table."
  }

  assert {
    condition     = yamldecode(output.dag_yaml).vendor__manual.tasks[2].script_args["--mode"] == "{{ params.mode }}"
    error_message = "Manual silver reads the mode that was ingested."
  }

  assert {
    condition     = yamldecode(output.dag_yaml).vendor__manual.tasks[0].op_kwargs.force_ingest == "{{ params.force_ingest }}"
    error_message = "force_ingest reaches ingest_needed."
  }
}

# --- Names (O2) and light validation --------------------------------------------------

run "source_id_with_double_underscore" {
  command = plan
  variables {
    source_id = "ven__dor"
  }
  expect_failures = [var.source_id]
}

run "source_id_upper_case" {
  command = plan
  variables {
    source_id = "Vendor"
  }
  expect_failures = [var.source_id]
}

run "resource_name_with_double_underscore" {
  command = plan
  variables {
    config = merge(jsondecode(file("../../../tests/fixtures/configs/api/vendor.json")), {
      resources = [merge(jsondecode(file("../../../tests/fixtures/configs/api/vendor.json")).resources[1], { name = "countries__raw" })]
    })
    silver    = {}
    schedules = {}
  }
  expect_failures = [terraform_data.inputs]
}

run "dataset_name_is_the_source_id" {
  command = plan
  variables {
    config = merge(jsondecode(file("../../../tests/fixtures/configs/api/vendor.json")), { dataset_name = "other" })
  }
  expect_failures = [terraform_data.inputs]
}

run "group_name_with_double_underscore" {
  command = plan
  variables {
    schedules = { "daily__full" = { mode = "full", tables = ["countries_raw"], schedule = "@daily" } }
  }
  expect_failures = [terraform_data.inputs]
}

run "group_named_manual" {
  command = plan
  variables {
    schedules = { manual = { mode = "full", tables = ["countries_raw"], schedule = "@daily" } }
  }
  expect_failures = [terraform_data.inputs]
}

run "group_with_unknown_table" {
  command = plan
  variables {
    schedules = { snapshot = { mode = "full", tables = ["nope"], schedule = "@daily" } }
  }
  expect_failures = [terraform_data.inputs]
}

run "incremental_group_with_snapshot_table" {
  command = plan
  variables {
    schedules = { incremental = { mode = "incremental", tables = ["countries_raw"], schedule = "@hourly" } }
  }
  expect_failures = [terraform_data.inputs]
}

run "silver_for_unknown_table" {
  command = plan
  variables {
    silver = { nope = { config = jsondecode(file("../../../tests/fixtures/configs/silver/silver_vendor_countries.json")) } }
  }
  expect_failures = [terraform_data.inputs]
}

run "silver_config_names_another_table" {
  command = plan
  variables {
    silver = { orders_raw = { config = jsondecode(file("../../../tests/fixtures/configs/silver/silver_vendor_countries.json")) } }
  }
  expect_failures = [terraform_data.inputs]
}

run "silver_config_too_large" {
  command = plan
  variables {
    silver = {
      countries_raw = { config = merge(jsondecode(file("../../../tests/fixtures/configs/silver/silver_vendor_countries.json")), { filter = join("", [for i in range(1000) : "true AND true AND true AND true AND true AND true AND true AND true AND true AND true AND true AND true AND "]) }) }
    }
  }
  expect_failures = [terraform_data.inputs]
}

run "shared_job_needed" {
  command = plan
  variables {
    lake = merge(var.lake, { silver_job_name = null })
  }
  expect_failures = [terraform_data.inputs]
}

run "custom_table_needs_custom_job" {
  command = plan
  variables {
    silver = { countries_raw = { config = jsondecode(file("../../../tests/fixtures/configs/silver/silver_vendor_countries.json")), custom = true } }
  }
  expect_failures = [terraform_data.inputs]
}

# --- The Airflow role's policy (O10) ----------------------------------------------------

run "airflow_policy" {
  command = plan

  assert {
    condition = toset(flatten([for s in jsondecode(output.airflow_policy_json).Statement : s.Resource])) == toset([
      output.function_arn,
      output.loop_state_machine_arn,
      replace("${output.loop_state_machine_arn}:*", ":stateMachine:", ":execution:"),
      "arn:aws:glue:eu-west-1:123456789012:job/acme-silver",
    ])
    error_message = "The Airflow policy covers exactly the pipeline's Lambda, state machine (and its executions) and Glue jobs."
  }

  assert {
    condition = jsonencode({
      for s in jsondecode(output.airflow_policy_json).Statement : s.Sid => sort(s.Action)
      }) == jsonencode({
      InvokeIngestion = ["lambda:InvokeFunction"]
      RunSilver       = ["glue:BatchStopJobRun", "glue:GetJob", "glue:GetJobRun", "glue:GetJobRuns", "glue:StartJobRun"]
      StartIngestion  = ["states:StartExecution"]
      WatchIngestion  = ["states:DescribeExecution"]
    })
    error_message = "Only what the DAGs' operators call."
  }
}

run "airflow_policy_without_state_machines" {
  command = plan

  variables {
    schedules = { snapshot = { mode = "full", tables = ["countries_raw"], schedule = "0 2 * * *" } }
  }

  assert {
    condition     = [for s in jsondecode(output.airflow_policy_json).Statement : s.Sid] == ["InvokeIngestion", "RunSilver"]
    error_message = "No Step Functions grant when no DAG starts a state machine."
  }
}

# --- A custom silver job (silver S1) ---------------------------------------------------

run "custom_job" {
  command = plan

  variables {
    silver = {
      orders_raw    = { config = jsondecode(file("../../../tests/fixtures/configs/silver/silver_vendor_orders.json")) }
      countries_raw = { config = jsondecode(file("../../../tests/fixtures/configs/silver/silver_vendor_countries.json")), custom = true }
    }
    custom_job = { script = "tests/fixtures/custom_silver.py", arguments = { "--extra" = "1" } }
  }

  assert {
    condition     = output.silver_jobs == { orders_raw = "acme-silver", countries_raw = "silver-vendor" }
    error_message = "A custom table runs the pipeline's own job, the rest the shared one."
  }

  assert {
    condition     = yamldecode(output.dag_yaml).vendor__snapshot.tasks[2].job_name == "silver-vendor"
    error_message = "The custom table's Glue task names the custom job."
  }

  assert {
    condition = (
      output.custom_job.name == "silver-vendor"
      && output.custom_job.role_arn == var.lake.glue_role_arn
      && output.custom_job.glue_version == "6.0"
      && output.custom_job.worker_type == "G.1X"
      && output.custom_job.number_of_workers == 2
      && output.custom_job.timeout == 60
      && output.custom_job.max_retries == 0
      && output.custom_job.max_concurrent_runs == 2
      && output.custom_job.security_configuration == null
      && output.custom_job.command_name == "glueetl"
      && output.custom_job.python_version == "3"
      && output.custom_job.script_location == "s3://lake/artifacts/glue/pipelines/vendor/custom_silver.py"
    )
    error_message = "The custom job is a Glue 6.0 G.1X x 2 job under the lake's Glue role, two runs per custom table, its script uploaded under the lake's artifacts/."
  }

  assert {
    condition = output.custom_job.default_arguments == tomap({
      "--extra-py-files"                   = "s3://lake/artifacts/glue/silver_glue.zip"
      "--datalake-formats"                 = "iceberg"
      "--conf"                             = "spark.sql.extensions=x"
      "--warehouse"                        = "s3://lake/silver"
      "--enable-continuous-cloudwatch-log" = "true"
      "--job-language"                     = "python"
      "--bronze_root"                      = "s3://lake/bronze"
      "--extra"                            = "1"
    })
    error_message = "The custom job gets the shared job's arguments and silver_glue.zip, --bronze_root, plus its own."
  }

  assert {
    condition     = contains(flatten([for s in jsondecode(output.airflow_policy_json).Statement : s.Resource]), "arn:aws:glue:eu-west-1:123456789012:job/silver-vendor")
    error_message = "The Airflow policy covers the custom job."
  }
}

run "custom_job_takes_lake_arguments" {
  command = plan

  variables {
    silver = {
      countries_raw = { config = jsondecode(file("../../../tests/fixtures/configs/silver/silver_vendor_countries.json")), custom = true }
    }
    custom_job = { script = "tests/fixtures/custom_silver.py", arguments = { "--job-language" = "scala-not-really" } }
    lake = merge(var.lake, {
      common_arguments            = merge(var.lake.common_arguments, { "--new-shared" = "on" })
      glue_job_defaults           = merge(var.lake.glue_job_defaults, { glue_version = "7.0" })
      glue_security_configuration = "acme-lake"
    })
  }

  assert {
    condition = (
      output.custom_job.default_arguments["--new-shared"] == "on"
      && output.custom_job.default_arguments["--job-language"] == "scala-not-really"
      && output.custom_job.glue_version == "7.0"
      && output.custom_job.security_configuration == "acme-lake"
    )
    error_message = "A new shared argument, a Glue version bump or a security configuration in the lake reaches the custom job; custom_job.arguments override shared ones."
  }
}

# --- The drain loop and the ingest operator (O7) ------------------------------------------

run "drain_loop_without_a_looping_group" {
  command = plan

  variables {
    schedules = {
      incremental = { mode = "incremental", tables = ["orders_raw"], schedule = "@hourly" }
      snapshot    = { mode = "full", tables = ["countries_raw"], schedule = "0 2 * * *" }
    }
  }

  assert {
    condition     = output.loop_state_machine_arn != null
    error_message = "A source with an incremental resource gets the drain loop though no group loops."
  }

  assert {
    condition = (
      yamldecode(output.dag_yaml).vendor__incremental.tasks[1].operator == "airflow.providers.amazon.aws.operators.lambda_function.LambdaInvokeFunctionOperator"
      && yamldecode(output.dag_yaml).vendor__incremental.tasks[1].function_name == output.function_arn
    )
    error_message = "Without loop the incremental group invokes the Lambda once, not the drain loop."
  }

  assert {
    condition     = [for s in jsondecode(output.airflow_policy_json).Statement : s.Sid] == ["InvokeIngestion", "RunSilver"]
    error_message = "Airflow is allowed only what its DAGs start: no Step Functions grant when no group loops."
  }
}

run "snapshot_only_source_has_no_drain_loop" {
  command = plan

  variables {
    config    = jsondecode(file("../../../tests/fixtures/configs/api/vendor_countries.json"))
    silver    = {}
    schedules = { snapshot = { mode = "full", tables = ["countries_raw"], schedule = "0 2 * * *" } }
  }

  assert {
    condition     = output.loop_state_machine_arn == null && output.state_machine_role_arn == null
    error_message = "A source with only snapshot resources gets neither the drain loop nor its role."
  }
}

run "loop_needs_sorted_resources" {
  command = plan

  variables {
    config = merge(jsondecode(file("../../../tests/fixtures/configs/api/vendor.json")), {
      resources = [
        for r in jsondecode(file("../../../tests/fixtures/configs/api/vendor.json")).resources : merge(r, {
          for k in ["incremental"] : k => merge(r.incremental, { sorted_ascending = false }) if r.name == "orders_raw"
        })
      ]
    })
  }

  expect_failures = [terraform_data.inputs]
}

run "expression_is_rejected" {
  command = plan

  variables {
    schedules = { snapshot = { mode = "full", tables = ["countries_raw"], schedule = "0 2 * * *", expression = "rate(1 day)" } }
  }

  expect_failures = [terraform_data.inputs]
}

# --- config_dir: the same pipeline from one folder per table ------------------------------
# tests/fixtures/vendor is tests/fixtures/configs/api/vendor.json, the two silver configs and the
# schedules above, split by table. It must render what the variables render.

run "config_dir" {
  command = plan

  variables {
    config     = null
    silver     = {}
    schedules  = {}
    config_dir = "tests/fixtures/vendor"
  }

  assert {
    condition = (
      { for r in jsondecode(output.config_json).resources : r.name => r } == { for r in jsondecode(run.scheduled_dags.config_json).resources : r.name => r }
      && { for k, v in jsondecode(output.config_json) : k => v if k != "resources" } == { for k, v in jsondecode(run.scheduled_dags.config_json) : k => v if k != "resources" }
    )
    error_message = "bronze.yaml plus tables/<name>/bronze.yaml render the same bronze config (resources sorted by name)."
  }

  assert {
    condition     = [for r in jsondecode(output.config_json).resources : r.name] == ["countries_raw", "orders_raw"]
    error_message = "Each table folder is one resource, named after the folder."
  }

  assert {
    condition     = output.silver_configs == run.scheduled_dags.silver_configs
    error_message = "tables/<name>/silver.yaml is the table's silver config."
  }

  assert {
    condition     = yamldecode(output.dag_yaml) == yamldecode(run.scheduled_dags.dag_yaml)
    error_message = "schedules.yaml renders the same DAGs as the schedules variable."
  }
}

run "config_dir_with_overrides" {
  command = plan

  variables {
    config_dir = "tests/fixtures/vendor"
    config     = { client = { base_url = "https://dev.vendor.example/v2/" } }
    silver     = { countries_raw = { custom = true } }
    schedules  = { incremental = { schedule = "@hourly" } }
    custom_job = { script = "tests/fixtures/custom_silver.py" }
  }

  assert {
    condition     = jsondecode(output.config_json).client == { base_url = "https://dev.vendor.example/v2/" }
    error_message = "A top-level key of config replaces bronze.yaml's whole (a shallow merge)."
  }

  assert {
    condition     = output.silver_jobs == { orders_raw = "acme-silver", countries_raw = "silver-vendor" }
    error_message = "A silver entry merges over silver.yaml by attribute: custom without repeating config."
  }

  assert {
    condition = (
      yamldecode(output.dag_yaml).vendor__incremental.schedule == "@hourly"
      && yamldecode(output.dag_yaml).vendor__incremental.tasks[1].operator == "airflow.providers.amazon.aws.operators.step_function.StepFunctionStartExecutionOperator"
      && yamldecode(output.dag_yaml).vendor__snapshot.schedule == "0 2 * * *"
    )
    error_message = "A schedules entry merges over schedules.yaml's group by attribute (loop stays true)."
  }
}

run "config_or_config_dir" {
  command = plan
  variables {
    config = null
  }
  expect_failures = [terraform_data.inputs]
}

run "config_dir_with_resources_in_config" {
  command = plan
  variables {
    config_dir = "tests/fixtures/vendor"
  }
  expect_failures = [terraform_data.inputs]
}

# --- kind and the per-kind objects ------------------------------------------------------

run "api_defaults" {
  command = plan

  assert {
    condition     = module.bronze_api[0].memory_mb == 1536 && module.bronze_api[0].architecture == "arm64"
    error_message = "An api function gets 1536 MB and arm64 unless function.memory_mb and api.architecture say otherwise."
  }

  assert {
    condition = (
      output.security_group_id == null
      && output.parallel_function_name == null
      && output.parallel_security_group_id == null
      && output.parallel_config_json == null
      && output.snapshot_state_machine_arn == null
      && output.backfill_state_machine_arn == null
    )
    error_message = "The db-only outputs are null for kind api."
  }
}

run "api_settings" {
  command = plan

  variables {
    function = { image_uri = "123456789012.dkr.ecr.eu-west-1.amazonaws.com/api:v1", memory_mb = 3008 }
    api      = { architecture = "x86_64" }
  }

  assert {
    condition     = module.bronze_api[0].memory_mb == 3008 && module.bronze_api[0].architecture == "x86_64"
    error_message = "function.memory_mb and api.architecture reach the function."
  }
}

run "kind_must_be_api_or_db" {
  command = plan
  variables {
    kind = "rest"
  }
  expect_failures = [var.kind]
}

run "db_object_is_rejected_for_api" {
  command = plan
  variables {
    db = { vpc_id = "vpc-1", subnet_ids = ["subnet-1"], cidr_blocks = ["10.0.0.10/32"] }
  }
  expect_failures = [var.db]
}

run "page_size_is_rejected_for_api" {
  command = plan
  variables {
    schedules = { snapshot = { mode = "full", tables = ["countries_raw"], schedule = "0 2 * * *", page_size = 1000 } }
  }
  expect_failures = [terraform_data.inputs]
}

# --- Roles: created (above) or brought in -----------------------------------------------

run "existing_roles" {
  command = plan

  variables {
    create_function_role            = false
    create_state_machine_role       = false
    existing_function_role_arn      = "arn:aws:iam::123456789012:role/iam-repo-vendor-function"
    existing_state_machine_role_arn = "arn:aws:iam::123456789012:role/iam-repo-vendor-states"
  }

  assert {
    condition     = output.role_arn == var.existing_function_role_arn && output.state_machine_role_arn == var.existing_state_machine_role_arn
    error_message = "The pipeline runs on the roles it is given."
  }
}

run "function_role_create_xor_existing" {
  command = plan
  variables {
    existing_function_role_arn = "arn:aws:iam::123456789012:role/iam-repo-vendor-function"
  }
  expect_failures = [var.create_function_role]
}

run "state_machine_role_create_xor_existing" {
  command = plan
  variables {
    create_state_machine_role = false
  }
  expect_failures = [var.create_state_machine_role]
}
