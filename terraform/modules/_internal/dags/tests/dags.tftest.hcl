# Offline: mocked AWS provider, plan only. A source's DAG YAML (dag-factory 1.1.0) and the
# Airflow role's policy from ARNs and Glue job names given as inputs (O4, O5, O8, O10).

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
}

variables {
  source_id = "vendor"
  kind      = "api"
  lake      = { bronze_root = "s3://lake/bronze", warehouse = "s3://lake/silver" }

  silver_configs = {
    orders_raw    = "{\"key\":[\"id\"],\"source_id\":\"vendor\",\"table\":\"orders_raw\",\"kind\":\"api\"}"
    countries_raw = "{\"key\":[\"code\"],\"glue\":{\"workers\":4,\"worker_type\":\"G.2X\",\"timeout_min\":30},\"source_id\":\"vendor\",\"table\":\"countries_raw\",\"kind\":\"api\"}"
  }
  silver_jobs = { orders_raw = "acme-silver", countries_raw = "silver-vendor" }

  groups = {
    incremental = {
      mode     = "incremental"
      schedule = "*/15 * * * *"
      timezone = "UTC"
      tables   = ["orders_raw"]
      ingest = {
        target = "state_machine"
        arn    = "arn:aws:states:eu-west-1:123456789012:stateMachine:vendor-loop"
        event  = "{\"source_id\":\"vendor\",\"mode\":\"incremental\",\"tables\":[\"orders_raw\"]}"
        wrap   = true
      }
    }
    snapshot = {
      mode     = "full"
      schedule = "0 2 * * *"
      timezone = "Europe/London"
      tables   = ["countries_raw"]
      ingest = {
        target = "lambda"
        arn    = "arn:aws:lambda:eu-west-1:123456789012:function:vendor"
        event  = "{\"source_id\":\"vendor\",\"mode\":\"full\",\"tables\":[\"countries_raw\"]}"
      }
    }
  }

  manual = {
    function_arn       = "arn:aws:lambda:eu-west-1:123456789012:function:vendor"
    incremental_tables = ["orders_raw"]
  }

  lambda_timeout_s = 900
  dag_bucket       = "airflow-dags"
}

run "scheduled_dags" {
  command = plan

  assert {
    condition     = output.dag_ids == tolist(["vendor__incremental", "vendor__manual", "vendor__snapshot"])
    error_message = "One DAG per group, <source_id>__<group>, plus <source_id>__manual."
  }

  assert {
    condition = (
      yamldecode(output.dag_yaml).vendor__snapshot.schedule == "0 2 * * *"
      && yamldecode(output.dag_yaml).vendor__snapshot.timezone == "Europe/London"
      && yamldecode(output.dag_yaml).vendor__snapshot.tags == ["vendor", "api_bronze"]
    )
    error_message = "A group's DAG takes its schedule and timezone, tagged with the source and kind."
  }

  assert {
    condition     = [for t in yamldecode(output.dag_yaml).vendor__incremental.tasks : t.task_id] == ["ingest_needed", "ingest", "silver__orders_raw"]
    error_message = "ingest_needed -> ingest -> one silver task per table of the group."
  }

  assert {
    condition = (
      yamldecode(output.dag_yaml).vendor__incremental.tasks[1].operator == "airflow.providers.amazon.aws.operators.step_function.StepFunctionStartExecutionOperator"
      && yamldecode(output.dag_yaml).vendor__incremental.tasks[1].state_machine_arn == "arn:aws:states:eu-west-1:123456789012:stateMachine:vendor-loop"
      && jsondecode(yamldecode(output.dag_yaml).vendor__incremental.tasks[1].state_machine_input) == {
        event = {
          source_id      = "vendor"
          mode           = "incremental"
          tables         = ["orders_raw"]
          partition_date = "{{ (params.run_date or dag_run.run_after.strftime('%Y-%m-%d')) }}"
        }
      }
    )
    error_message = "A state_machine target with wrap starts it with {\"event\": <event + run date>}."
  }

  assert {
    condition = (
      yamldecode(output.dag_yaml).vendor__snapshot.tasks[1].operator == "airflow.providers.amazon.aws.operators.lambda_function.LambdaInvokeFunctionOperator"
      && yamldecode(output.dag_yaml).vendor__snapshot.tasks[1].function_name == "arn:aws:lambda:eu-west-1:123456789012:function:vendor"
      && yamldecode(output.dag_yaml).vendor__snapshot.tasks[1].botocore_config == { read_timeout = 960, connect_timeout = 30, tcp_keepalive = true, retries = { total_max_attempts = 1 } }
    )
    error_message = "A lambda target is invoked once; botocore waits a minute past the function timeout and never retries."
  }
}

run "silver_tasks" {
  command = plan

  assert {
    condition = yamldecode(output.dag_yaml).vendor__snapshot.tasks[2].script_args == {
      "--pipeline_config" = base64encode(var.silver_configs.countries_raw)
      "--mode"            = "full"
      "--partition_date"  = "{{ (params.run_date or dag_run.run_after.strftime('%Y-%m-%d')) }}"
      "--bronze_root"     = "s3://lake/bronze"
      "--warehouse"       = "s3://lake/silver"
    }
    error_message = "Silver gets its config base64, the group's mode, the run date and the lake's roots."
  }

  assert {
    condition = (
      yamldecode(output.dag_yaml).vendor__snapshot.tasks[2].job_name == "silver-vendor"
      && yamldecode(output.dag_yaml).vendor__incremental.tasks[2].job_name == "acme-silver"
    )
    error_message = "Each Glue task names the job silver_jobs gives its table."
  }

  assert {
    condition = (
      yamldecode(output.dag_yaml).vendor__snapshot.tasks[2].run_job_kwargs == { WorkerType = "G.2X", NumberOfWorkers = 4, Timeout = 30 }
      && yamldecode(output.dag_yaml).vendor__incremental.tasks[2].run_job_kwargs == { WorkerType = "G.1X", NumberOfWorkers = 2, Timeout = 60 }
    )
    error_message = "Run sizing comes from the config's glue, defaulting to G.1X x 2 for 60 minutes (S9)."
  }

  assert {
    condition = (
      yamldecode(output.dag_yaml).vendor__snapshot.tasks[2].trigger_rule == "none_failed"
      && yamldecode(output.dag_yaml).vendor__snapshot.tasks[2].pool == "silver__vendor"
      && output.pool == "silver__vendor"
      && yamldecode(output.dag_yaml).vendor__snapshot.tasks[2].outlets == [{
        __type__ = "airflow.sdk.Asset"
        name     = "silver.vendor__countries_raw"
        uri      = "iceberg://glue_catalog/silver/vendor__countries_raw"
      }]
    )
    error_message = "Silver runs after a skipped ingest, in the source's pool, and emits an Asset."
  }

  assert {
    condition     = output.dag_s3_uri == "s3://airflow-dags/dags/vendor.yaml"
    error_message = "The YAML is written to <dag_bucket>/<dag_prefix>/<source_id>.yaml."
  }
}

run "manual_dag" {
  command = plan

  assert {
    condition = (
      yamldecode(output.dag_yaml).vendor__manual.schedule == null
      && toset(keys(yamldecode(output.dag_yaml).vendor__manual.params)) == toset(["mode", "window_start", "window_end", "tables", "run_date", "force_ingest"])
    )
    error_message = "The manual DAG is unscheduled; without a backfill state machine it has no windows param."
  }

  assert {
    condition     = [for t in yamldecode(output.dag_yaml).vendor__manual.tasks : t.task_id] == ["ingest_needed", "ingest", "silver__countries_raw", "silver__orders_raw"]
    error_message = "The manual DAG ingests through the function and runs silver for every table."
  }

  assert {
    condition     = yamldecode(output.dag_yaml).vendor__manual.tasks[2].script_args["--mode"] == "{{ params.mode }}"
    error_message = "Manual silver reads the mode that was ingested."
  }
}

run "manual_dag_with_windows" {
  command = plan

  variables {
    kind = "db"
    manual = {
      function_arn               = "arn:aws:lambda:eu-west-1:123456789012:function:vendor"
      incremental_tables         = ["orders_raw"]
      backfill_state_machine_arn = "arn:aws:states:eu-west-1:123456789012:stateMachine:vendor-backfill"
    }
  }

  assert {
    condition     = [for t in yamldecode(output.dag_yaml).vendor__manual.tasks : t.task_id] == ["ingest_needed", "ingest_route", "ingest", "ingest_windows", "silver__countries_raw", "silver__orders_raw"]
    error_message = "With a backfill state machine, ingest_route picks the function or the windowed backfill."
  }

  assert {
    condition = (
      contains(keys(yamldecode(output.dag_yaml).vendor__manual.params), "windows")
      && yamldecode(output.dag_yaml).vendor__manual.tasks[3].state_machine_arn == "arn:aws:states:eu-west-1:123456789012:stateMachine:vendor-backfill"
      && yamldecode(output.dag_yaml).vendor__manual.tasks[4].dependencies == ["ingest", "ingest_windows"]
      && yamldecode(output.dag_yaml).vendor__manual.tags == ["vendor", "db_bronze"]
    )
    error_message = "The windows param starts the backfill state machine; silver waits for either ingest."
  }

  assert {
    condition     = contains(flatten([for s in jsondecode(output.airflow_policy_json).Statement : s.Resource]), "arn:aws:states:eu-west-1:123456789012:stateMachine:vendor-backfill")
    error_message = "The Airflow policy covers the backfill state machine."
  }
}

run "airflow_policy" {
  command = plan

  assert {
    condition = jsondecode(output.airflow_policy_json).Statement == [
      {
        Sid      = "InvokeIngestion"
        Effect   = "Allow"
        Action   = ["lambda:InvokeFunction"]
        Resource = ["arn:aws:lambda:eu-west-1:123456789012:function:vendor"]
      },
      {
        Sid      = "StartIngestion"
        Effect   = "Allow"
        Action   = ["states:StartExecution"]
        Resource = ["arn:aws:states:eu-west-1:123456789012:stateMachine:vendor-loop"]
      },
      {
        Sid      = "WatchIngestion"
        Effect   = "Allow"
        Action   = ["states:DescribeExecution"]
        Resource = ["arn:aws:states:eu-west-1:123456789012:execution:vendor-loop:*"]
      },
      {
        Sid      = "RunSilver"
        Effect   = "Allow"
        Action   = ["glue:StartJobRun", "glue:GetJobRun", "glue:GetJobRuns", "glue:GetJob", "glue:BatchStopJobRun"]
        Resource = ["arn:aws:glue:eu-west-1:123456789012:job/acme-silver", "arn:aws:glue:eu-west-1:123456789012:job/silver-vendor"]
      },
    ]
    error_message = "Exactly what the DAGs' operators call, on exactly the given ARNs and job names."
  }
}

run "airflow_settings" {
  command = plan

  variables {
    dag_bucket = null
    airflow    = { pool = "shared", aws_conn_id = "lake_aws", tags = ["team-a"] }
  }

  assert {
    condition = (
      output.pool == "shared"
      && yamldecode(output.dag_yaml).vendor__snapshot.tasks[2].pool == "shared"
      && yamldecode(output.dag_yaml).vendor__snapshot.tasks[1].aws_conn_id == "lake_aws"
      && yamldecode(output.dag_yaml).vendor__snapshot.tasks[2].aws_conn_id == "lake_aws"
      && yamldecode(output.dag_yaml).vendor__snapshot.tags == ["vendor", "api_bronze", "team-a"]
    )
    error_message = "airflow.pool, aws_conn_id and tags reach the tasks and DAGs."
  }

  assert {
    condition     = output.dag_yaml != null && output.dag_s3_uri == null && length(aws_s3_object.dag) == 0
    error_message = "Without dag_bucket the YAML is only an output."
  }
}

run "no_dag" {
  command = plan

  variables {
    groups = {}
    manual = null
  }

  assert {
    condition = (
      output.dag_yaml == null && length(output.dag_ids) == 0 && output.dag_s3_uri == null
      && output.airflow_policy_json == null && length(aws_s3_object.dag) == 0
    )
    error_message = "No group and no manual DAG: no YAML, no object, no policy."
  }
}
