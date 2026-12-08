# Renders one pipeline's dag-factory 1.1.0 YAML (docs/orchestration/design.md O4, O5, O16):
# its DAG file (pipeline.tf) and the pieces its tasks share.

locals {
  # The run date (O4): the run_date param, else the UTC date of dag_run.run_after (always set in
  # Airflow 3, unlike logical_date on a manual run). Rendered inside every templated field.
  run_date_expr = "(params.run_date or dag_run.run_after.strftime('%Y-%m-%d'))"
  run_date      = "{{ ${local.run_date_expr} }}"
  # ingest_needed (O5) compares run_date with the date of the run's own run_after, never now: a
  # run queued or retried past midnight still ingests.
  run_after = "{{ dag_run.run_after.isoformat() }}"

  aws_conn = var.airflow.aws_conn_id == null ? {} : { aws_conn_id = var.airflow.aws_conn_id }

  # --- Tasks every DAG shares ---------------------------------------------------------

  ingest_needed = {
    task_id         = "ingest_needed"
    operator        = "airflow.providers.standard.operators.python.ShortCircuitOperator"
    python_callable = var.airflow.ingest_needed_callable
    # Skip only `ingest`: the silver tasks' none_failed then decides.
    ignore_downstream_trigger_rules = false
  }

  lambda_operator = "airflow.providers.amazon.aws.operators.lambda_function.LambdaInvokeFunctionOperator"
  sfn_operator    = "airflow.providers.amazon.aws.operators.step_function.StepFunctionStartExecutionOperator"

  # A synchronous invocation runs up to the function timeout; botocore must neither time out
  # first nor retry (a retry would run the ingestion again).
  lambda_botocore = {
    read_timeout    = var.lambda_timeout_s + 60
    connect_timeout = 30
    tcp_keepalive   = true
    retries         = { total_max_attempts = 1 }
  }

  # Every deferred wait polls once a minute. A Glue task's wait (O17) lasts its job's timeout
  # plus glue_waiter_margin polls (time before the run starts executing, and the last poll after
  # the timeout fires).
  waiter_delay_s     = 60
  glue_waiter_margin = 15

  run_date_param = {
    __type__    = "airflow.sdk.Param"
    default     = null
    type        = ["null", "string"]
    format      = "date"
    description = "Run date YYYY-MM-DD (default: the UTC date of the run). Ingestion runs only for today (UTC); a past date re-runs silver for that date's bronze."
  }

  # A custom DAG (O19) replaces the YAML: the operator's file, and the spec beside it.
  custom_dag = var.custom_dag != null
  dag_yaml   = local.custom_dag ? null : yamlencode(local.pipeline_dags)
  dag_stem   = "${trimsuffix(var.dag_prefix, "/")}/${local.pipeline_dag_id}"
  dag_key    = "${local.dag_stem}.${local.custom_dag ? "py" : "yaml"}"
  spec_json  = jsonencode(local.pipeline_spec)
  spec_key   = local.custom_dag ? "${local.dag_stem}.json" : null
}

resource "aws_s3_object" "dag" {
  count = var.dag_bucket != null && !local.custom_dag ? 1 : 0

  bucket       = var.dag_bucket
  key          = local.dag_key
  content      = local.dag_yaml
  content_type = "application/yaml"
  tags         = var.tags
}

resource "aws_s3_object" "custom_dag" {
  count = var.dag_bucket != null && local.custom_dag ? 1 : 0

  bucket       = var.dag_bucket
  key          = local.dag_key
  source       = var.custom_dag
  source_hash  = filemd5(var.custom_dag)
  content_type = "text/x-python"
  tags         = var.tags
}

# What the custom DAG reads (lake_airflow.pipeline_tasks): Path(__file__).with_suffix(".json").
resource "aws_s3_object" "spec" {
  count = var.dag_bucket != null && local.custom_dag ? 1 : 0

  bucket       = var.dag_bucket
  key          = local.spec_key
  content      = local.spec_json
  content_type = "application/json"
  tags         = var.tags
}
