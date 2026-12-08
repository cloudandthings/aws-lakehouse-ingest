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
  name = "orders_raw"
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

# --- loop = true: the data source's shared drain loop, draining the custom function ------------

run "loop_drains_the_custom_function" {
  command = plan

  variables {
    data_source = run.data_source
    schedule    = { cron = "*/15 * * * *", mode = "incremental", loop = true }
  }

  assert {
    condition     = [for t in yamldecode(output.dag_yaml).vendor__orders_raw.tasks : t.task_id] == ["ingest_needed", "ingest_route", "ingest", "ingest_loop", "silver__orders_raw"]
    error_message = "loop = true: ingest_route picks ingest_loop (the drain loop) or ingest (one invocation), as for a standard pipeline."
  }

  assert {
    condition = (
      yamldecode(output.dag_yaml).vendor__orders_raw.tasks[3].state_machine_arn == "arn:aws:states:eu-west-1:123456789012:stateMachine:bronze-api-vendor-loop"
      && yamldecode(output.dag_yaml).vendor__orders_raw.tasks[3].pool == "ingest__vendor"
    )
    error_message = "ingest_loop starts the data source's shared drain loop, in the ingest pool."
  }

  assert {
    condition = jsondecode(replace(replace(replace(replace(
      yamldecode(output.dag_yaml).vendor__orders_raw.tasks[3].state_machine_input,
      "{{ params.window_start | tojson }}", "null"), "{{ params.window_end | tojson }}", "null"),
      "{% raw %}", ""), "{% endraw %}", "")) == {
      function = "arn:aws:lambda:eu-west-1:123456789012:function:vendor-orders-ingest"
      event = {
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
    }
    error_message = "The drain loop gets the custom function to drain and the event ingest sends."
  }

  assert {
    condition = (
      aws_iam_role_policy.custom_ingest_drain_loop[0].role == "bronze-api-vendor-states"
      && jsondecode(aws_iam_role_policy.custom_ingest_drain_loop[0].policy).Statement == [{
        Sid      = "InvokeCustomIngestion"
        Effect   = "Allow"
        Action   = ["lambda:InvokeFunction"]
        Resource = ["arn:aws:lambda:eu-west-1:123456789012:function:vendor-orders-ingest"]
      }]
    )
    error_message = "The drain loop's role (created by the data source) may invoke the custom function."
  }

  assert {
    condition     = output.custom_ingest_drain_loop_policy_json == aws_iam_role_policy.custom_ingest_drain_loop[0].policy
    error_message = "The output is the document attached to the created role."
  }

  assert {
    condition = jsondecode(output.airflow_policy_json).Statement == [
      {
        Sid      = "InvokeIngestion"
        Effect   = "Allow"
        Action   = ["lambda:InvokeFunction"]
        Resource = ["arn:aws:lambda:eu-west-1:123456789012:function:vendor-orders-ingest"]
      },
      {
        Sid      = "StartIngestion"
        Effect   = "Allow"
        Action   = ["states:StartExecution"]
        Resource = ["arn:aws:states:eu-west-1:123456789012:stateMachine:bronze-api-vendor-loop"]
      },
      {
        Sid      = "WatchIngestion"
        Effect   = "Allow"
        Action   = ["states:DescribeExecution"]
        Resource = ["arn:aws:states:eu-west-1:123456789012:execution:bronze-api-vendor-loop:*"]
      },
    ]
    error_message = "The pipeline's Airflow policy grants invoking the custom function and starting (and watching) the drain loop."
  }
}

run "no_loop_no_drain_loop_grants" {
  command = plan

  variables {
    data_source = run.data_source
    schedule    = { cron = "@daily", mode = "full" }
  }

  assert {
    condition     = length(aws_iam_role_policy.custom_ingest_drain_loop) == 0
    error_message = "Without loop = true the drain loop never runs the custom function: no grant."
  }

  assert {
    condition     = output.custom_ingest_drain_loop_policy_json == null
    error_message = "Nothing loops: no drain-loop grant to output."
  }

  assert {
    condition = jsondecode(output.airflow_policy_json).Statement == [{
      Sid      = "InvokeIngestion"
      Effect   = "Allow"
      Action   = ["lambda:InvokeFunction"]
      Resource = ["arn:aws:lambda:eu-west-1:123456789012:function:vendor-orders-ingest"]
    }]
    error_message = "The pipeline's Airflow policy grants invoking exactly the custom function (the shared silver job is the data source's to grant)."
  }
}

run "data_source_with_its_own_states_role" {
  command = plan

  module {
    source = "../data_source"
  }

  variables {
    create_state_machine_role       = false
    existing_state_machine_role_arn = "arn:aws:iam::123456789012:role/platform-states"
  }
}

run "a_brought_in_drain_loop_role_gets_nothing_attached" {
  command = plan

  variables {
    data_source = run.data_source_with_its_own_states_role
    schedule    = { cron = "*/15 * * * *", mode = "incremental", loop = true }
  }

  assert {
    condition     = length(aws_iam_role_policy.custom_ingest_drain_loop) == 0
    error_message = "A role brought in (existing_state_machine_role_arn) is the operator's to grant: nothing is attached to it."
  }

  assert {
    condition = jsondecode(output.custom_ingest_drain_loop_policy_json) == {
      Version = "2012-10-17"
      Statement = [{
        Sid      = "InvokeCustomIngestion"
        Effect   = "Allow"
        Action   = ["lambda:InvokeFunction"]
        Resource = ["arn:aws:lambda:eu-west-1:123456789012:function:vendor-orders-ingest"]
      }]
    }
    error_message = "A looping custom pipeline on a brought-in state machine role outputs the invoke grant as policy JSON, for the IAM repo to add to that role."
  }
}

run "an_extra_looping_schedule_grants_the_drain_loop" {
  command = plan

  variables {
    data_source     = run.data_source
    schedule        = { cron = "@daily", mode = "full" }
    extra_schedules = { often = { cron = "*/15 * * * *", mode = "incremental", loop = true } }
  }

  assert {
    condition     = length(aws_iam_role_policy.custom_ingest_drain_loop) == 1
    error_message = "An extra schedule that loops runs the drain loop too."
  }
}

# --- A data source without a connection: only custom ingestion may use it ---------------------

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

run "custom_on_a_data_source_without_a_connection" {
  command = plan

  variables {
    data_source = run.data_source_without_client
    schedule    = { cron = "@daily", mode = "full" }
  }

  assert {
    condition = (
      yamldecode(output.dag_yaml).vendor__orders_raw.tasks[1].function_name == "arn:aws:lambda:eu-west-1:123456789012:function:vendor-orders-ingest"
      && yamldecode(output.dag_yaml).vendor__orders_raw.tasks[1].pool == "ingest__vendor"
    )
    error_message = "A data source with no connection (no shared function) runs custom pipelines, in its ingest pool."
  }

  assert {
    condition     = sort(keys(yamldecode(output.dag_yaml).vendor__orders_raw.params)) == tolist(["force_ingest", "mode", "run_date", "window_end", "window_start"])
    error_message = "No page_size or windows param: the paged-snapshot and windowed-backfill state machines need the standard function."
  }

  assert {
    condition     = yamldecode(output.dag_yaml).vendor__orders_raw.params.mode.enum == ["incremental", "full", "backfill"]
    error_message = "The custom function decides what each mode means: every mode is offered."
  }
}

run "db_data_source_without_connection" {
  command = plan

  module {
    source = "../data_source"
  }

  variables {
    kind                      = "db"
    client                    = null
    function                  = null
    create_function_role      = false
    create_state_machine_role = false
  }
}

run "custom_on_a_db_data_source" {
  command = plan

  variables {
    data_source = run.db_data_source_without_connection
    silver      = null
    schedule    = { cron = "@daily", mode = "full" }
  }

  assert {
    condition     = yamldecode(output.dag_yaml).vendor__orders_raw.tags == ["source:vendor", "source_system:vendor", "kind:db", "bronze:custom"]
    error_message = "A custom pipeline keeps its data source's kind (silver reads it with that kind's reader)."
  }
}

# --- Validation failures ----------------------------------------------------------------------

run "custom_rejects_unknown_attributes" {
  command = plan

  variables {
    data_source = run.data_source
    bronze      = { custom = { function_arn = "arn:aws:lambda:eu-west-1:123456789012:function:mine", timeout_s = 600, memory_mb = 512 } }
  }

  expect_failures = [var.bronze]
}

run "custom_needs_a_function_arn" {
  command = plan

  variables {
    data_source = run.data_source
    bronze      = { custom = { timeout_s = 600 } }
  }

  expect_failures = [var.bronze]
}

run "custom_function_arn_is_a_lambda_arn" {
  command = plan

  variables {
    data_source = run.data_source
    bronze      = { custom = { function_arn = "vendor-orders-ingest", timeout_s = 600 } }
  }

  expect_failures = [var.bronze]
}

run "custom_needs_a_timeout" {
  command = plan

  variables {
    data_source = run.data_source
    bronze      = { custom = { function_arn = "arn:aws:lambda:eu-west-1:123456789012:function:mine" } }
  }

  expect_failures = [var.bronze]
}

run "custom_timeout_is_a_lambda_timeout" {
  command = plan

  variables {
    data_source = run.data_source
    bronze      = { custom = { function_arn = "arn:aws:lambda:eu-west-1:123456789012:function:mine", timeout_s = 901 } }
  }

  expect_failures = [var.bronze]
}

run "custom_rejects_page_size" {
  command = plan

  variables {
    data_source = run.db_data_source_without_connection
    silver      = null
    schedule    = { cron = "@weekly", mode = "full", page_size = 100000 }
  }

  expect_failures = [var.schedule]
}

run "custom_rejects_an_extra_schedules_page_size" {
  command = plan

  variables {
    data_source     = run.db_data_source_without_connection
    silver          = null
    extra_schedules = { weekly = { cron = "@weekly", mode = "full", page_size = 100000 } }
  }

  expect_failures = [var.extra_schedules]
}

run "custom_loop_needs_the_data_sources_drain_loop" {
  command = plan

  variables {
    data_source = run.data_source_without_client
    schedule    = { cron = "*/15 * * * *", mode = "incremental", loop = true }
  }

  expect_failures = [var.schedule]
}

run "custom_extra_loop_needs_the_data_sources_drain_loop" {
  command = plan

  variables {
    data_source     = run.data_source_without_client
    extra_schedules = { often = { cron = "*/15 * * * *", mode = "incremental", loop = true } }
  }

  expect_failures = [var.extra_schedules]
}

# --- bronze.custom.state_machine_arn: the operator's own state machine -----------------------

run "custom_state_machine_ingest" {
  command = plan

  variables {
    data_source = run.data_source
    bronze = { custom = {
      state_machine_arn = "arn:aws:states:eu-west-1:123456789012:stateMachine:orders-ingest"
      timeout_min       = 120
      config            = { tenant = "acme" }
    } }
    schedule = { cron = "0 * * * *", mode = "incremental" }
  }

  assert {
    condition     = [for t in yamldecode(output.dag_yaml).vendor__orders_raw.tasks : t.task_id] == ["ingest_needed", "ingest", "silver__orders_raw"]
    error_message = "A state-machine pipeline's DAG is shaped like any other: ingest_needed -> ingest -> silver."
  }

  assert {
    condition = (
      yamldecode(output.dag_yaml).vendor__orders_raw.tasks[1].operator == "airflow.providers.amazon.aws.operators.step_function.StepFunctionStartExecutionOperator"
      && yamldecode(output.dag_yaml).vendor__orders_raw.tasks[1].state_machine_arn == "arn:aws:states:eu-west-1:123456789012:stateMachine:orders-ingest"
      && yamldecode(output.dag_yaml).vendor__orders_raw.tasks[1].pool == "ingest__vendor"
      && yamldecode(output.dag_yaml).vendor__orders_raw.tasks[1].deferrable == true
    )
    error_message = "ingest starts the operator's state machine, deferred, in the data source's ingest pool."
  }

  assert {
    condition = (
      yamldecode(output.dag_yaml).vendor__orders_raw.tasks[1].waiter_delay == 60
      && yamldecode(output.dag_yaml).vendor__orders_raw.tasks[1].waiter_max_attempts == 120
    )
    error_message = "The wait is timeout_min = 120 minutes of one-minute polls."
  }

  assert {
    condition = jsondecode(replace(replace(replace(replace(
      yamldecode(output.dag_yaml).vendor__orders_raw.tasks[1].state_machine_input,
      "{{ params.window_start | tojson }}", "null"), "{{ params.window_end | tojson }}", "null"),
      "{% raw %}", ""), "{% endraw %}", "")) == {
      source_id      = "vendor"
      table          = "orders_raw"
      bronze_root    = "s3://example-bronze-bucket/bronze"
      mode           = "{{ params.mode }}"
      window_start   = null
      window_end     = null
      partition_date = "{{ (params.run_date or dag_run.run_after.strftime('%Y-%m-%d')) }}"
      config         = { tenant = "acme" }
    }
    error_message = "The execution input is the standard custom event."
  }

  assert {
    condition = jsondecode(output.airflow_policy_json).Statement == [
      {
        Sid      = "StartIngestion"
        Effect   = "Allow"
        Action   = ["states:StartExecution"]
        Resource = ["arn:aws:states:eu-west-1:123456789012:stateMachine:orders-ingest"]
      },
      {
        Sid      = "WatchIngestion"
        Effect   = "Allow"
        Action   = ["states:DescribeExecution"]
        Resource = ["arn:aws:states:eu-west-1:123456789012:execution:orders-ingest:*"]
      },
    ]
    error_message = "The Airflow policy gets StartExecution on the ARN and DescribeExecution on its executions, and no lambda:InvokeFunction."
  }
}

run "custom_state_machine_rejects_loop" {
  command = plan

  variables {
    data_source = run.data_source
    bronze = { custom = {
      state_machine_arn = "arn:aws:states:eu-west-1:123456789012:stateMachine:orders-ingest"
      timeout_min       = 120
    } }
    schedule = { cron = "*/15 * * * *", mode = "incremental", loop = true }
  }

  expect_failures = [var.schedule]
}

run "custom_state_machine_rejects_an_extra_schedules_loop" {
  command = plan

  variables {
    data_source = run.data_source
    bronze = { custom = {
      state_machine_arn = "arn:aws:states:eu-west-1:123456789012:stateMachine:orders-ingest"
      timeout_min       = 120
    } }
    extra_schedules = { often = { cron = "*/15 * * * *", mode = "incremental", loop = true } }
  }

  expect_failures = [var.extra_schedules]
}

run "custom_state_machine_rejects_timeout_s" {
  command = plan

  variables {
    data_source = run.data_source
    bronze = { custom = {
      state_machine_arn = "arn:aws:states:eu-west-1:123456789012:stateMachine:orders-ingest"
      timeout_min       = 120
      timeout_s         = 600
    } }
  }

  expect_failures = [var.bronze]
}

run "custom_state_machine_needs_timeout_min" {
  command = plan

  variables {
    data_source = run.data_source
    bronze      = { custom = { state_machine_arn = "arn:aws:states:eu-west-1:123456789012:stateMachine:orders-ingest" } }
  }

  expect_failures = [var.bronze]
}

run "custom_state_machine_is_a_state_machine_arn" {
  command = plan

  variables {
    data_source = run.data_source
    bronze      = { custom = { state_machine_arn = "orders-ingest", timeout_min = 120 } }
  }

  expect_failures = [var.bronze]
}

run "custom_function_arn_and_state_machine_arn_are_exclusive" {
  command = plan

  variables {
    data_source = run.data_source
    bronze = { custom = {
      function_arn      = "arn:aws:lambda:eu-west-1:123456789012:function:mine"
      timeout_s         = 600
      state_machine_arn = "arn:aws:states:eu-west-1:123456789012:stateMachine:orders-ingest"
      timeout_min       = 120
    } }
  }

  expect_failures = [var.bronze]
}

# --- package: the pipeline deploys the function from a zip ----------------------------------------

run "package_deploys_ingest_function" {
  command = plan

  variables {
    data_source = run.data_source
    bronze = {
      custom = {
        timeout_s = 120
        package = {
          zip_path   = "build/ingest.zip"
          zip_sha256 = "abc123base64sha="
          handler    = "app.handler"
          runtime    = "python3.13"
          role_arn   = "arn:aws:iam::123456789012:role/vendor-orders-ingest"
        }
        config = { tenant = "acme" }
      }
    }
    schedule = { cron = "0 * * * *", mode = "incremental" }
  }

  assert {
    condition = (
      module.custom_function[0].function_name == "ingest-vendor-orders_raw"
      && module.custom_function[0].role_arn == "arn:aws:iam::123456789012:role/vendor-orders-ingest"
    )
    error_message = "A package plans one function ingest-<source_id>-<name> on the given role."
  }

  assert {
    condition     = length(module.custom_function) == 1 && length(module.custom_function[0].function_arn) > 0
    error_message = "One function."
  }

  assert {
    condition     = yamldecode(output.dag_yaml).vendor__orders_raw.tasks[1].function_name == module.custom_function[0].function_arn
    error_message = "The DAG invokes the deployed function exactly as it invokes a function_arn."
  }

  assert {
    condition     = yamldecode(output.dag_yaml).vendor__orders_raw.tasks[1].botocore_config.read_timeout == 180
    error_message = "The DAG waits timeout_s plus a minute."
  }

  # The policy the IAM repo grants the role: bronze write on the table prefix, the completeness
  # markers' folders.
  assert {
    condition = (
      contains(flatten([for s in jsondecode(output.custom_ingest_role_policy_json).Statement : s.Resource]), "arn:aws:s3:::example-bronze-bucket/bronze/vendor/orders_raw/*")
      && contains(flatten([for s in jsondecode(output.custom_ingest_role_policy_json).Statement : s.Resource]), "arn:aws:s3:::example-bronze-bucket/bronze/vendor/_dlt_loads/*")
      && contains(flatten([for s in jsondecode(output.custom_ingest_role_policy_json).Statement : s.Resource]), "arn:aws:s3:::example-bronze-bucket/bronze/vendor/_manifests/orders_raw/*")
    )
    error_message = "The role's policy covers the table prefix, _dlt_loads and _manifests."
  }
}

run "package_with_optional_settings" {
  command = plan

  variables {
    data_source = run.data_source
    bronze = {
      custom = {
        timeout_s = 900
        package = {
          zip_path     = "build/ingest.zip"
          zip_sha256   = "abc123base64sha="
          handler      = "app.handler"
          runtime      = "python3.13"
          role_arn     = "arn:aws:iam::123456789012:role/vendor-orders-ingest"
          memory_mb    = 2048
          architecture = "x86_64"
          environment  = { REGION = "eu" }
          vpc          = { subnet_ids = ["subnet-1"], security_group_ids = ["sg-1"] }
        }
      }
    }
  }

  assert {
    condition = (
      module.custom_function[0].architecture == "x86_64"
      && module.custom_function[0].vpc_config.subnet_ids[0] == "subnet-1"
    )
    error_message = "architecture and vpc reach (memory_mb is a computed attribute under the mock) the function."
  }
}

run "function_arn_deploys_nothing" {
  command = plan

  variables {
    data_source = run.data_source
  }

  assert {
    condition     = length(module.custom_function) == 0 && output.custom_ingest_role_policy_json == null
    error_message = "A function_arn pipeline deploys no function and outputs no role policy."
  }
}

run "package_rejects_unknown_attributes" {
  command = plan

  variables {
    data_source = run.data_source
    bronze = {
      custom = {
        timeout_s = 120
        package   = { zip_path = "a.zip", zip_sha256 = "x", handler = "a.h", runtime = "python3.13", role_arn = "arn:aws:iam::123456789012:role/r", layers = [] }
      }
    }
  }

  expect_failures = [var.bronze]
}

run "package_and_function_arn_together_rejected" {
  command = plan

  variables {
    data_source = run.data_source
    bronze = {
      custom = {
        timeout_s    = 120
        function_arn = "arn:aws:lambda:eu-west-1:123456789012:function:mine"
        package      = { zip_path = "a.zip", zip_sha256 = "x", handler = "a.h", runtime = "python3.13", role_arn = "arn:aws:iam::123456789012:role/r" }
      }
    }
  }

  expect_failures = [var.bronze]
}

run "package_timeout_above_900_rejected" {
  command = plan

  variables {
    data_source = run.data_source
    bronze = {
      custom = {
        timeout_s = 901
        package   = { zip_path = "a.zip", zip_sha256 = "x", handler = "a.h", runtime = "python3.13", role_arn = "arn:aws:iam::123456789012:role/r" }
      }
    }
  }

  expect_failures = [var.bronze]
}

run "package_needs_its_required_attributes" {
  command = plan

  variables {
    data_source = run.data_source
    bronze = {
      custom = {
        timeout_s = 120
        package   = { zip_path = "a.zip", handler = "a.h", runtime = "python3.13", role_arn = "arn:aws:iam::123456789012:role/r" }
      }
    }
  }

  expect_failures = [var.bronze]
}

# --- The DAG file tests/orchestration/test_airflow.py loads into a DagBag ----------------------

run "dag_file_custom" {
  command = plan

  variables {
    data_source = run.data_source
    name        = "orders_custom"
    silver = {
      config = {
        for k, v in jsondecode(file("../../../tests/fixtures/configs/silver/silver_vendor_orders.json")) : k => v if !contains(["source_id", "table", "kind"], k)
      }
    }
    schedule = { cron = "*/15 * * * *", mode = "incremental", loop = true }
  }

  assert {
    condition     = yamldecode(output.dag_yaml) == yamldecode(file("../../../tests/fixtures/dags/vendor__orders_custom.yaml"))
    error_message = "The looping custom-ingestion orders_custom pipeline renders the DAG file the DagBag test loads."
  }

  assert {
    condition     = jsondecode(output.dag_spec) == jsondecode(file("../../../tests/fixtures/dags/vendor__orders_custom.json"))
    error_message = "Its spec is the one the DagBag test rebuilds the standard tasks from (lake_airflow.pipeline_tasks) and compares with the YAML's main DAG."
  }
}

# --- A custom DAG (docs/orchestration/design.md O19): the operator's Python file in place of the YAML --

run "custom_dag_replaces_the_generated_yaml" {
  command = plan

  variables {
    data_source = run.data_source
    dag_bucket  = "airflow-dags"
    schedule    = { cron = "0 * * * *", mode = "incremental" }
    dag         = { custom = "../../../tests/fixtures/dags/custom_dag.py" }
  }

  assert {
    condition     = output.dag_yaml == null
    error_message = "A custom DAG replaces the generated YAML: none is rendered or written."
  }

  assert {
    condition = (
      output.dag_key == "dags/vendor__orders_raw.py"
      && output.dag_s3_uri == "s3://airflow-dags/dags/vendor__orders_raw.py"
      && output.dag_custom == file("../../../tests/fixtures/dags/custom_dag.py")
    )
    error_message = "The custom file is uploaded as <dag_prefix>/<source_id>__<name>.py, whatever its local name."
  }

  assert {
    condition     = output.dag_spec_key == "dags/vendor__orders_raw.json" && output.dag_spec_s3_uri == "s3://airflow-dags/dags/vendor__orders_raw.json"
    error_message = "The spec is written beside it as <source_id>__<name>.json."
  }

  assert {
    condition = (
      jsondecode(output.dag_spec).dag_id == "vendor__orders_raw"
      && [for t in jsondecode(output.dag_spec).tasks : t.task_id] == ["ingest_needed", "ingest", "silver__orders_raw"]
      && jsondecode(output.dag_spec).tasks[1].function_name == "arn:aws:lambda:eu-west-1:123456789012:function:vendor-orders-ingest"
      && jsondecode(output.dag_spec).pools == { ingest = "ingest__vendor", silver = "silver__vendor__orders_raw" }
      && jsondecode(output.dag_spec).asset == { name = "silver.vendor__orders_raw", uri = "iceberg://glue_catalog/silver/vendor__orders_raw" }
      && jsondecode(output.dag_spec).dag.schedule == "0 * * * *"
    )
    error_message = "The spec holds the standard DAG's settings, tasks, pools and asset."
  }

  assert {
    condition     = output.dag_ids == tolist(["vendor__orders_raw"]) && output.silver_pool.name == "silver__vendor__orders_raw" && output.airflow_policy_json != null
    error_message = "Everything else stays standard: the DAG id, the silver pool and the Airflow policy."
  }
}

run "without_a_custom_dag_no_spec_is_written" {
  command = plan

  variables {
    data_source = run.data_source
    dag_bucket  = "airflow-dags"
  }

  assert {
    condition = (
      output.dag_key == "dags/vendor__orders_raw.yaml" && output.dag_s3_uri == "s3://airflow-dags/dags/vendor__orders_raw.yaml"
      && output.dag_spec_key == null && output.dag_spec_s3_uri == null && output.dag_custom == null
      && jsondecode(output.dag_spec).dag_id == "vendor__orders_raw"
    )
    error_message = "The generated YAML is written alone; the spec is only an output."
  }
}

run "custom_dag_rejects_unknown_attributes" {
  command = plan

  variables {
    data_source = run.data_source
    dag         = { custom = "../../../tests/fixtures/dags/custom_dag.py", yaml = true }
  }

  expect_failures = [var.dag]
}

run "custom_dag_is_a_python_file" {
  command = plan

  variables {
    data_source = run.data_source
    dag         = { custom = "../../../tests/fixtures/dags/vendor__orders_raw.yaml" }
  }

  expect_failures = [var.dag]
}

run "custom_dag_file_exists" {
  command = plan

  variables {
    data_source = run.data_source
    dag         = { custom = "no_such_dag.py" }
  }

  expect_failures = [var.dag]
}

run "custom_dag_has_no_extra_schedules" {
  command = plan

  variables {
    data_source     = run.data_source
    dag             = { custom = "../../../tests/fixtures/dags/custom_dag.py" }
    extra_schedules = { weekly_full = { cron = "0 3 * * 0", mode = "full" } }
  }

  expect_failures = [var.dag]
}

run "custom_dag_spec_carries_a_custom_state_machine_and_silver_wait" {
  command = plan

  variables {
    data_source = run.data_source
    bronze = {
      custom = {
        state_machine_arn = "arn:aws:states:eu-west-1:123456789012:stateMachine:orders-ingest"
        timeout_min       = 120
      }
    }
    silver = { custom = { script = "tests/fixtures/custom_silver.py", timeout_min = 180 } }
    dag    = { custom = "../../../tests/fixtures/dags/custom_dag.py" }
  }

  assert {
    condition = (
      jsondecode(output.dag_spec).tasks[1].operator == "airflow.providers.amazon.aws.operators.step_function.StepFunctionStartExecutionOperator"
      && jsondecode(output.dag_spec).tasks[1].state_machine_arn == "arn:aws:states:eu-west-1:123456789012:stateMachine:orders-ingest"
      && jsondecode(output.dag_spec).tasks[1].waiter_max_attempts == 120
    )
    error_message = "The spec's ingest starts the custom state machine and waits its timeout_min, as the generated DAG would."
  }

  assert {
    condition     = jsondecode(output.dag_spec).tasks[2].job_name == "silver-vendor-orders-raw" && jsondecode(output.dag_spec).tasks[2].waiter_max_attempts == 195
    error_message = "The spec's silver task runs the custom job and waits its timeout_min plus the margin (O17)."
  }
}
