# One pipeline's DAG file (docs/orchestration/design.md O16): its main DAG <source_id>__<name>,
# ingest_needed -> [ingest_route ->] ingest | ingest_loop | ingest_snapshot | ingest_windows -> silver__<name>. Rendered instead of a
# source's group and manual DAGs (main.tf) when var.pipeline is set.

locals {
  p = var.pipeline

  # The event both targets get: the mode and window params, the run date and the pipeline's whole
  # bronze config inline (O16), so the shared function needs no CONFIG_JSON. A Jinja template; the
  # config sits in a raw block, so nothing in it is read as Jinja.
  pipeline_event = local.p == null ? null : join("", [
    "{",
    "\"source_id\": ${jsonencode(var.source_id)}, ",
    # A custom function (spec 8.2) also gets its table and where bronze lands: it has no
    # standard config to read them from.
    try(local.p.bronze, null) == "custom" ? "\"table\": ${jsonencode(local.p.name)}, \"bronze_root\": ${jsonencode(var.lake.bronze_root)}, " : "",
    "\"mode\": \"{{ params.mode }}\", ",
    "\"window_start\": {{ params.window_start | tojson }}, ",
    "\"window_end\": {{ params.window_end | tojson }}, ",
    "\"partition_date\": \"${local.run_date}\", ",
    "\"config\": {% raw %}${try(local.p.config, "")}{% endraw %}",
    "}",
  ])

  # A looping schedule, the main one or an extra one, drains incremental runs through the data
  # source's drain loop (O6); any other mode, which a manual run may pick, invokes the function once
  # (ingest_route decides, from the run's mode and loop params).
  pipeline_loop = try(local.p.schedule.loop, false) || anytrue([for k, e in try(local.p.extra_schedules, {}) : e.loop])

  # db, with the data source's state machines (O6: more than one invocation is a Step Function):
  # a full run with page_size is a paged snapshot, a backfill with windows a windowed backfill.
  # Any run may ask (a schedule, a trigger's conf, a manual run), so ingest_route decides.
  pipeline_snapshot = try(local.p.snapshot_arn, null) != null
  pipeline_windows  = try(local.p.backfill_arn, null) != null

  pipeline_routed = local.pipeline_loop || local.pipeline_snapshot || local.pipeline_windows
  pipeline_after  = local.pipeline_routed ? "ingest_route" : "ingest_needed"

  pipeline_route = {
    task_id         = "ingest_route"
    operator        = "airflow.providers.standard.operators.python.BranchPythonOperator"
    python_callable = var.airflow.ingest_route_callable
    op_kwargs = merge(
      { mode = "{{ params.mode }}" },
      local.pipeline_loop ? { loop = "{{ params.loop }}" } : {},
      local.pipeline_snapshot ? { page_size = "{{ params.page_size | tojson }}" } : {},
      local.pipeline_windows ? { windows = "{{ params.windows | tojson }}" } : {},
    )
    dependencies = ["ingest_needed"]
  }

  # The state machines' execution input (the bronze_db templates): one table, the run date and
  # the pipeline's _parallel config inline (a raw block, as in the event).
  pipeline_parallel_input = {
    for k, v in { page_size = "params.page_size", windows = "params.windows" } : k => !(local.pipeline_snapshot || local.pipeline_windows) ? null : join("", [
      "{",
      "\"source_id\": ${jsonencode(var.source_id)}, ",
      "\"table\": ${jsonencode(local.p.name)}, ",
      "\"${k}\": {{ ${v} | tojson }}, ",
      "\"partition_date\": \"${local.run_date}\", ",
      "\"config\": {% raw %}${local.p.parallel_config}{% endraw %}",
      "}",
    ])
  }

  pipeline_ingest_snapshot = !local.pipeline_snapshot ? null : merge(local.aws_conn, {
    task_id             = "ingest_snapshot"
    operator            = local.sfn_operator
    state_machine_arn   = local.p.snapshot_arn
    state_machine_input = local.pipeline_parallel_input.page_size
    deferrable          = true
    waiter_delay        = 60
    waiter_max_attempts = var.airflow.ingest_timeout_min
    pool                = local.p.pool
    dependencies        = ["ingest_route"]
  })

  pipeline_ingest_windows = !local.pipeline_windows ? null : merge(local.aws_conn, {
    task_id             = "ingest_windows"
    operator            = local.sfn_operator
    state_machine_arn   = local.p.backfill_arn
    state_machine_input = local.pipeline_parallel_input.windows
    deferrable          = true
    waiter_delay        = 60
    waiter_max_attempts = var.airflow.ingest_timeout_min
    pool                = local.p.pool
    dependencies        = ["ingest_route"]
  })

  pipeline_ingest = local.p == null ? null : merge(local.aws_conn, {
    task_id         = "ingest"
    operator        = local.lambda_operator
    function_name   = local.p.function_arn
    payload         = local.pipeline_event
    botocore_config = local.lambda_botocore
    # The data source's budget (O16): every ingestion against it takes a slot, the drain loop's
    # for its whole run (the pool counts deferred tasks).
    pool         = local.p.pool
    dependencies = [local.pipeline_after]
  })

  pipeline_ingest_loop = local.p == null ? null : merge(local.aws_conn, {
    task_id           = "ingest_loop"
    operator          = local.sfn_operator
    state_machine_arn = local.p.drain_loop_arn
    # A custom pipeline names its own function: the drain loop is the data source's, shared.
    state_machine_input = (
      local.p.bronze == "custom"
      ? "{\"function\": ${jsonencode(local.p.function_arn)}, \"event\": ${local.pipeline_event}}"
      : "{\"event\": ${local.pipeline_event}}"
    )
    deferrable          = true
    waiter_delay        = 60
    waiter_max_attempts = var.airflow.ingest_timeout_min
    pool                = local.p.pool
    dependencies        = [local.pipeline_after]
  })

  pipeline_ingest_tasks = local.p == null ? [] : concat(
    ["ingest"],
    local.pipeline_loop ? ["ingest_loop"] : [],
    local.pipeline_snapshot ? ["ingest_snapshot"] : [],
    local.pipeline_windows ? ["ingest_windows"] : [],
  )

  pipeline_silver = try(local.p.silver, null) == null ? null : merge(local.aws_conn, {
    task_id  = "silver__${local.p.name}"
    operator = "airflow.providers.amazon.aws.operators.glue.GlueJobOperator"
    job_name = local.p.silver.job_name
    script_args = merge(
      local.p.silver.config == null ? {} : { "--pipeline_config" = base64encode(local.p.silver.config) },
      {
        "--mode"           = "{{ params.mode }}"
        "--partition_date" = local.run_date
        "--bronze_root"    = var.lake.bronze_root
        "--warehouse"      = var.lake.warehouse
      },
    )
    wait_for_completion = true
    deferrable          = true
    # A skipped ingest (a past run_date, O5) still runs silver against that date's bronze.
    trigger_rule = "none_failed"
    # Airflow 3 Asset, for downstream (gold) DAGs.
    outlets = [{
      __type__ = "airflow.sdk.Asset"
      name     = "silver.${var.source_id}__${local.p.name}"
      uri      = "iceberg://glue_catalog/silver/${var.source_id}__${local.p.name}"
    }]
    dependencies = local.pipeline_ingest_tasks
    },
    # Sizing per run (S9), from the config's `glue` (defaults as silver.config). A custom job
    # keeps its own sizing: its config is the script's, not a silver config.
    local.p.silver.custom ? {} : {
      run_job_kwargs = {
        WorkerType      = try(jsondecode(local.p.silver.config).glue.worker_type, "G.1X")
        NumberOfWorkers = try(jsondecode(local.p.silver.config).glue.workers, 2)
        Timeout         = try(jsondecode(local.p.silver.config).glue.timeout_min, 60)
      }
    },
    var.airflow.silver_pool == null ? {} : {
      # No pool by default (O16): max_active_runs = 1 already serialises one pipeline's silver.
      pool = var.airflow.silver_pool
  })

  # Manual runs fold into the main DAG (O16): a scheduled run takes the defaults.
  pipeline_params = local.p == null ? null : merge({
    run_date = local.run_date_param
    mode = {
      __type__    = "airflow.sdk.Param"
      default     = try(local.p.schedule.mode, local.p.default_mode)
      enum        = local.p.modes
      description = "Bronze mode to ingest, and the bronze mode folder silver reads. mode=backfill needs window_start and window_end."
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
    force_ingest = {
      __type__    = "airflow.sdk.Param"
      default     = false
      type        = "boolean"
      description = "Ingest even though run_date is not today (re-landing a past date's full snapshot)."
    }
    },
    # Only a pipeline with a drain loop to choose: an extra schedule's conf sets it per run.
    local.pipeline_loop ? {
      loop = {
        __type__    = "airflow.sdk.Param"
        default     = try(local.p.schedule.loop, false)
        type        = "boolean"
        description = "Drain an incremental run through the drain loop (ignored for any other mode)."
      }
    } : {},
    local.pipeline_snapshot ? {
      page_size = {
        __type__    = "airflow.sdk.Param"
        default     = try(local.p.schedule.page_size, null)
        type        = ["null", "integer"]
        minimum     = 1
        description = "mode=full: rows per page of a paged snapshot, many pages in parallel on the paged-snapshot state machine (ignored for any other mode)."
      }
    } : {},
    local.pipeline_windows ? {
      windows = {
        __type__    = "airflow.sdk.Param"
        default     = null
        type        = ["null", "integer"]
        minimum     = 1
        description = "mode=backfill: split the table's whole cursor range into this many windows and run them in parallel on the windowed-backfill state machine. Leave window_start and window_end empty."
      }
    } : {},
  )

  # One trigger DAG per extra schedule (spec 6.4): it only starts the main DAG with the entry's mode
  # as conf. max_active_runs = 1 on the main DAG queues the triggered run behind an active one.
  pipeline_extra_dags = local.p == null ? {} : {
    for k, e in try(local.p.extra_schedules, {}) : "${var.source_id}__${local.p.name}__${k}" => {
      start_date      = var.airflow.start_date
      catchup         = false
      max_active_runs = 1
      schedule        = e.cron
      timezone        = e.timezone
      description     = "${var.source_id}.${local.p.name}: starts ${var.source_id}__${local.p.name} (${e.mode}) on ${e.cron}; the main DAG queues it behind an active run."
      tags            = local.pipeline_tags
      tasks = [merge(local.pipeline_trigger_base, {
        task_id        = "trigger"
        trigger_dag_id = "${var.source_id}__${local.p.name}"
        conf = merge(
          { mode = e.mode, loop = e.loop },
          e.page_size == null ? {} : { page_size = e.page_size },
        )
      })]
    }
  }

  pipeline_trigger_base = {
    operator = "airflow.providers.standard.operators.trigger_dagrun.TriggerDagRunOperator"
  }

  pipeline_tags = local.p == null ? [] : distinct(concat(
    ["source:${var.source_id}", "source_system:${local.p.source_system_name}", "kind:${var.kind}", "bronze:${local.p.bronze}"],
    var.airflow.tags,
  ))

  pipeline_dags = merge(local.pipeline_extra_dags, local.p == null ? {} : {
    "${var.source_id}__${local.p.name}" = {
      start_date      = var.airflow.start_date
      catchup         = false
      max_active_runs = 1
      schedule        = try(local.p.schedule.cron, null)
      timezone        = try(local.p.schedule.timezone, "UTC")
      description     = "${var.source_id}.${local.p.name}: ${try("${local.p.schedule.mode} on ${local.p.schedule.cron}", "manual runs only")}; manual runs (backfill, ad hoc full reload, silver for a past run_date) through the params."
      tags            = local.pipeline_tags
      params          = local.pipeline_params
      tasks = concat(
        [merge(local.ingest_needed, { op_kwargs = { run_date = local.run_date, force_ingest = "{{ params.force_ingest }}" } })],
        local.pipeline_routed ? [local.pipeline_route] : [],
        [local.pipeline_ingest],
        local.pipeline_loop ? [local.pipeline_ingest_loop] : [],
        local.pipeline_snapshot ? [local.pipeline_ingest_snapshot] : [],
        local.pipeline_windows ? [local.pipeline_ingest_windows] : [],
        local.pipeline_silver == null ? [] : [local.pipeline_silver],
      )
    }
  })

  pipeline_dag_key = local.p == null ? null : "${trimsuffix(var.dag_prefix, "/")}/${var.source_id}__${local.p.name}.yaml"
}
