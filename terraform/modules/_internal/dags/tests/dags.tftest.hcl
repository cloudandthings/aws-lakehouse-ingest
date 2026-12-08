# Offline: mocked AWS provider, plan only. One pipeline's DAG YAML (dag-factory 1.1.0) and the
# Airflow role's policy from ARNs and a Glue job name given as inputs (O4, O5, O10, O16). The
# pipeline module's tests cover the tasks in depth.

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

  pipeline = {
    name               = "orders"
    source_system_name = "vendor"
    bronze             = "standard"
    config             = "{}"
    function_arn       = "arn:aws:lambda:eu-west-1:123456789012:function:vendor"
    pool               = "ingest__vendor"
    modes              = ["full"]
    default_mode       = "full"
    schedule           = { cron = "0 2 * * *", timezone = "UTC", mode = "full", loop = false }
    silver             = { config = "{}", job_name = "silver-vendor", timeout_min = 60 }
  }

  lambda_timeout_s = 900
  dag_bucket       = "airflow-dags"
}

run "main_dag" {
  command = plan

  assert {
    condition     = output.dag_ids == tolist(["vendor__orders"]) && output.dag_s3_uri == "s3://airflow-dags/dags/vendor__orders.yaml"
    error_message = "One DAG <source_id>__<name>, in its own file <dag_prefix>/<source_id>__<name>.yaml."
  }

  assert {
    condition     = [for t in yamldecode(output.dag_yaml).vendor__orders.tasks : t.task_id] == ["ingest_needed", "ingest", "silver__orders"]
    error_message = "ingest_needed -> ingest -> silver."
  }
}

run "airflow_policy_covers_a_custom_job_only" {
  command = plan

  variables {
    pipeline = {
      name               = "orders"
      source_system_name = "vendor"
      bronze             = "standard"
      config             = "{}"
      function_arn       = "arn:aws:lambda:eu-west-1:123456789012:function:vendor"
      pool               = "ingest__vendor"
      modes              = ["full"]
      default_mode       = "full"
      silver             = { job_name = "acme-silver", custom = true, timeout_min = 60 }
    }
  }

  assert {
    condition = jsondecode(output.airflow_policy_json).Statement == [{
      Sid      = "RunSilver"
      Effect   = "Allow"
      Action   = ["glue:StartJobRun", "glue:GetJobRun", "glue:GetJobRuns", "glue:GetJob", "glue:BatchStopJobRun"]
      Resource = ["arn:aws:glue:eu-west-1:123456789012:job/acme-silver"]
    }]
    error_message = "The shared function and job are the data source's to grant; a pipeline's custom job is its own."
  }
}

run "airflow_settings" {
  command = plan

  variables {
    dag_bucket = null
    airflow    = { aws_conn_id = "lake_aws", tags = ["team-a"] }
  }

  assert {
    condition = (
      yamldecode(output.dag_yaml).vendor__orders.tasks[1].aws_conn_id == "lake_aws"
      && yamldecode(output.dag_yaml).vendor__orders.tags == ["source:vendor", "source_system:vendor", "kind:api", "bronze:standard", "team-a"]
      && output.dag_s3_uri == null && length(aws_s3_object.dag) == 0
    )
    error_message = "aws_conn_id and tags reach the tasks and DAG; without dag_bucket the YAML is only an output."
  }
}

run "schedules_disabled_creates_dags_paused" {
  command = plan

  variables {
    lake = { bronze_root = "s3://lake/bronze", warehouse = "s3://lake/silver", schedules_enabled = false }
    pipeline = {
      name               = "orders"
      source_system_name = "vendor"
      bronze             = "standard"
      config             = "{}"
      function_arn       = "arn:aws:lambda:eu-west-1:123456789012:function:vendor"
      pool               = "ingest__vendor"
      modes              = ["full"]
      default_mode       = "full"
      schedule           = { cron = "0 2 * * *", timezone = "UTC", mode = "full", loop = false }
      extra_schedules    = { weekly = { cron = "0 3 * * 0", timezone = "UTC", mode = "full", loop = false, page_size = null } }
      silver             = { config = "{}", job_name = "silver-vendor", timeout_min = 60 }
    }
  }

  assert {
    condition     = alltrue([for id, d in yamldecode(output.dag_yaml) : d.is_paused_upon_creation == true])
    error_message = "schedules_enabled = false: the main DAG and every trigger DAG are created paused."
  }
}

run "schedules_enabled_by_default_creates_dags_unpaused" {
  command = plan

  assert {
    condition     = alltrue([for id, d in yamldecode(output.dag_yaml) : try(d.is_paused_upon_creation, false) == false])
    error_message = "By default the DAGs are created unpaused."
  }
}
