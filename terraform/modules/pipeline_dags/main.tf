# Renders a pipeline's silver configs and its dag-factory 1.1.0 YAML (docs/orchestration/design.md
# O4, O5, O8): per group ingest_needed -> ingest -> one GlueJobOperator per silver table.

locals {
  # The run date (O4): the run_date param, else the UTC date of dag_run.run_after (always set in
  # Airflow 3, unlike logical_date on a manual run). Rendered inside every templated field.
  run_date_expr = "(params.run_date or dag_run.run_after.strftime('%Y-%m-%d'))"
  run_date      = "{{ ${local.run_date_expr} }}"

  pool = coalesce(var.airflow.pool, "silver__${var.source_id}")

  # --- Silver ------------------------------------------------------------------------

  silver_configs = {
    for t, s in var.silver : t => jsonencode(merge(s.config, {
      source_id = var.source_id
      table     = t
      kind      = var.kind
    }))
  }

  custom_job_name = var.custom_job == null ? null : coalesce(var.custom_job.name, "silver-${replace(var.source_id, "_", "-")}")
  silver_job      = { for t, s in var.silver : t => try(s.custom, false) ? local.custom_job_name : var.lake.silver_job_name }

  # Sizing per run (S9): run_job_kwargs, from the config's `glue` (defaults as silver_glue.config).
  run_job_kwargs = {
    for t, s in var.silver : t => {
      WorkerType      = try(s.config.glue.worker_type, "G.1X")
      NumberOfWorkers = try(s.config.glue.workers, 2)
      Timeout         = try(s.config.glue.timeout_min, 60)
    }
  }

  aws_conn = var.airflow.aws_conn_id == null ? {} : { aws_conn_id = var.airflow.aws_conn_id }

  # One Glue task per silver table; `mode` is a literal or a template.
  silver_task = {
    for t, s in var.silver : t => merge(local.aws_conn, {
      task_id  = "silver__${t}"
      operator = "airflow.providers.amazon.aws.operators.glue.GlueJobOperator"
      job_name = local.silver_job[t]
      script_args = {
        "--pipeline_config" = base64encode(local.silver_configs[t])
        "--partition_date"  = local.run_date
        "--bronze_root"     = var.lake.bronze_root
        "--warehouse"       = var.lake.warehouse
      }
      run_job_kwargs      = local.run_job_kwargs[t]
      wait_for_completion = true
      deferrable          = true
      # A skipped ingest (a past run_date, O5) still runs silver against that date's bronze.
      trigger_rule = "none_failed"
      pool         = local.pool
      # Airflow 3 Asset per silver table, for downstream (gold) DAGs.
      outlets = [{
        __type__ = "airflow.sdk.Asset"
        name     = "silver.${var.source_id}__${t}"
        uri      = "iceberg://glue_catalog/silver/${var.source_id}__${t}"
      }]
      dependencies = ["ingest"]
    })
  }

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

  ingest_task = {
    # Indexing an object picks one of two differently shaped tasks (a conditional cannot).
    for g, grp in var.groups : g => merge(local.aws_conn, {
      lambda = {
        task_id         = "ingest"
        operator        = local.lambda_operator
        function_name   = grp.ingest.arn
        payload         = jsonencode(merge(jsondecode(grp.ingest.event), { partition_date = local.run_date }))
        botocore_config = local.lambda_botocore
        dependencies    = ["ingest_needed"]
      }
      state_machine = {
        task_id           = "ingest"
        operator          = local.sfn_operator
        state_machine_arn = grp.ingest.arn
        state_machine_input = (
          grp.ingest.wrap
          ? jsonencode({ event = merge(jsondecode(grp.ingest.event), { partition_date = local.run_date }) })
          : jsonencode(merge(jsondecode(grp.ingest.event), { partition_date = local.run_date }))
        )
        deferrable          = true
        waiter_delay        = 60
        waiter_max_attempts = var.airflow.ingest_timeout_min
        dependencies        = ["ingest_needed"]
      }
    }[grp.ingest.target])
  }

  run_date_param = {
    __type__    = "airflow.sdk.Param"
    default     = null
    type        = ["null", "string"]
    format      = "date"
    description = "Run date YYYY-MM-DD (default: the UTC date of the run). Ingestion runs only for today (UTC); a past date re-runs silver for that date's bronze."
  }

  dag_common = {
    start_date      = var.airflow.start_date
    catchup         = false
    max_active_runs = 1
    tags            = distinct(concat([var.source_id, "${var.kind}_bronze"], var.airflow.tags))
  }

  # --- Scheduled DAGs: one per group --------------------------------------------------

  scheduled_dags = {
    for g, grp in var.groups : "${var.source_id}__${g}" => merge(local.dag_common, {
      description = "${var.source_id}: ${grp.mode} ingestion of ${join(", ", grp.tables)}, then silver."
      schedule    = grp.schedule
      timezone    = grp.timezone
      params      = { run_date = local.run_date_param }
      tasks = concat(
        [merge(local.ingest_needed, { op_kwargs = { run_date = local.run_date, force_ingest = false } })],
        [local.ingest_task[g]],
        [for t in grp.tables : merge(local.silver_task[t], {
          script_args = merge(local.silver_task[t].script_args, { "--mode" = grp.mode })
        }) if contains(keys(var.silver), t)],
      )
    })
  }

  # --- The manual DAG -------------------------------------------------------------------

  # Backfills and ad hoc full reloads. Without `tables`, incremental and backfill runs take the
  # source's incremental tables (snapshot tables cannot run either), full runs take every table.
  manual_payload = var.manual == null ? null : join("", [
    "{{ {",
    "\"source_id\": ${jsonencode(var.source_id)}, ",
    "\"mode\": params.mode, ",
    "\"tables\": params.tables or (${jsonencode(var.manual.incremental_tables)} if params.mode != \"full\" else none), ",
    "\"window_start\": params.window_start or none, ",
    "\"window_end\": params.window_end or none, ",
    "\"partition_date\": ${local.run_date_expr}",
    "} | tojson }}",
  ])

  # With a windowed-backfill state machine (O6: more than one invocation is a Step Function),
  # `ingest_route` sends a backfill with `windows` to it and anything else to the function.
  manual_windows = try(var.manual.backfill_state_machine_arn, null) != null
  manual_tables  = var.manual == null ? "" : "(params.tables or ${jsonencode(var.manual.incremental_tables)})"

  manual_route = {
    task_id         = "ingest_route"
    operator        = "airflow.providers.standard.operators.python.BranchPythonOperator"
    python_callable = var.airflow.ingest_route_callable
    op_kwargs = {
      mode         = "{{ params.mode }}"
      windows      = "{{ params.windows | tojson }}"
      tables       = "{{ ${local.manual_tables} | tojson }}"
      window_start = "{{ params.window_start | tojson }}"
      window_end   = "{{ params.window_end | tojson }}"
    }
    dependencies = ["ingest_needed"]
  }

  manual_windows_task = var.manual == null ? null : merge(local.aws_conn, {
    task_id           = "ingest_windows"
    operator          = local.sfn_operator
    state_machine_arn = var.manual.backfill_state_machine_arn
    # The state machine plans one table's cursor range into `windows` windows (docs/db/modes.md).
    state_machine_input = join("", [
      "{{ {",
      "\"source_id\": ${jsonencode(var.source_id)}, ",
      "\"table\": ${local.manual_tables}[0], ",
      "\"windows\": params.windows, ",
      "\"partition_date\": ${local.run_date_expr}",
      "} | tojson }}",
    ])
    deferrable          = true
    waiter_delay        = 60
    waiter_max_attempts = var.airflow.ingest_timeout_min
    dependencies        = ["ingest_route"]
  })

  windows_param = {
    __type__    = "airflow.sdk.Param"
    default     = null
    type        = ["null", "integer"]
    minimum     = 1
    description = "mode=backfill: split one table's whole cursor range into this many windows and run them in parallel through the windowed-backfill state machine. Needs exactly one table; leave window_start/window_end empty."
  }

  manual_dag = {
    for m in var.manual == null ? [] : [var.manual] : "${var.source_id}__manual" => merge(local.dag_common, {
      description = "${var.source_id}: manual run (backfill, ad hoc full reload, silver re-run for a past run_date)."
      schedule    = null
      timezone    = "UTC"
      params = merge(local.manual_windows ? { windows = local.windows_param } : {}, {
        mode = {
          __type__    = "airflow.sdk.Param"
          default     = "backfill"
          enum        = ["incremental", "full", "backfill"]
          description = "Bronze mode to ingest, and the bronze mode folder silver reads."
        }
        window_start = {
          __type__    = "airflow.sdk.Param"
          default     = null
          type        = ["null", "string", "integer"]
          description = "mode=backfill: window start (inclusive), ISO-8601 or an integer cursor."
        }
        window_end = {
          __type__    = "airflow.sdk.Param"
          default     = null
          type        = ["null", "string", "integer"]
          description = "mode=backfill: window end (exclusive)."
        }
        tables = {
          __type__    = "airflow.sdk.Param"
          default     = null
          type        = ["null", "array"]
          items       = { type = "string" }
          description = "Bronze tables to ingest (default: the incremental tables, or every table for mode=full)."
        }
        run_date = local.run_date_param
        force_ingest = {
          __type__    = "airflow.sdk.Param"
          default     = false
          type        = "boolean"
          description = "Ingest even though run_date is not today (re-landing a past date's full snapshot)."
        }
      })
      tasks = concat(
        [merge(local.ingest_needed, { op_kwargs = { run_date = local.run_date, force_ingest = "{{ params.force_ingest }}" } })],
        local.manual_windows ? [local.manual_route] : [],
        [merge(local.aws_conn, {
          task_id         = "ingest"
          operator        = local.lambda_operator
          function_name   = m.function_arn
          payload         = local.manual_payload
          botocore_config = local.lambda_botocore
          dependencies    = [local.manual_windows ? "ingest_route" : "ingest_needed"]
        })],
        local.manual_windows ? [local.manual_windows_task] : [],
        [for t in sort(keys(var.silver)) : merge(local.silver_task[t], {
          script_args  = merge(local.silver_task[t].script_args, { "--mode" = "{{ params.mode }}" })
          dependencies = local.manual_windows ? ["ingest", "ingest_windows"] : ["ingest"]
        })],
      )
    })
  }

  dags = merge(local.scheduled_dags, local.manual_dag)
  # Known at plan (the YAML itself holds ARNs that may not be).
  render   = var.orchestrator == "airflow" && (length(var.groups) > 0 || var.manual != null)
  dag_yaml = local.render ? yamlencode(local.dags) : null
  dag_key  = "${trimsuffix(var.dag_prefix, "/")}/${var.source_id}.yaml"
}

resource "aws_s3_object" "dag" {
  count = local.render && var.dag_bucket != null ? 1 : 0

  bucket       = var.dag_bucket
  key          = local.dag_key
  content      = local.dag_yaml
  content_type = "application/yaml"
  tags         = var.tags
}
