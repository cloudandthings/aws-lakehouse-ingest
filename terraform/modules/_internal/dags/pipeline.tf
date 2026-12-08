# One pipeline's DAG file (docs/orchestration/design.md O16): its main DAG <source_id>__<name>,
# ingest_needed -> [ingest_route ->] ingest | ingest_loop | ingest_snapshot | ingest_windows -> silver__<name>.

locals {
  p = var.pipeline

  # The event both targets get: the mode and window params, the run date and the pipeline's whole
  # bronze config inline (O16), so the shared function needs no CONFIG_JSON. A Jinja template; the
  # config sits in a raw block, so nothing in it is read as Jinja.
  pipeline_event = join("", [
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

  # Every state machine ingest: deferred while it runs, holding its ingest pool slot (the pool
  # counts deferred tasks), waited for up to ingest_timeout_min.
  pipeline_sfn_base = merge(local.aws_conn, {
    operator            = local.sfn_operator
    deferrable          = true
    waiter_delay        = local.waiter_delay_s
    waiter_max_attempts = ceil(var.airflow.ingest_timeout_min * 60 / local.waiter_delay_s)
    pool                = local.p.pool
  })

  pipeline_ingest_snapshot = !local.pipeline_snapshot ? null : merge(local.pipeline_sfn_base, {
    task_id             = "ingest_snapshot"
    state_machine_arn   = local.p.snapshot_arn
    state_machine_input = local.pipeline_parallel_input.page_size
    dependencies        = ["ingest_route"]
  })

  pipeline_ingest_windows = !local.pipeline_windows ? null : merge(local.pipeline_sfn_base, {
    task_id             = "ingest_windows"
    state_machine_arn   = local.p.backfill_arn
    state_machine_input = local.pipeline_parallel_input.windows
    dependencies        = ["ingest_route"]
  })

  # Custom ingestion on the operator's own state machine: started with the event as its input,
  # deferred in the ingest pool and waited for up to its timeout_min. A succeeded execution is a
  # finished ingestion; draining and retries are the state machine's (no loop beside it).
  pipeline_custom_sfn = try(local.p.state_machine_arn, null) != null

  pipeline_ingest_custom_sfn = !local.pipeline_custom_sfn ? null : merge(local.aws_conn, {
    task_id             = "ingest"
    operator            = local.sfn_operator
    state_machine_arn   = local.p.state_machine_arn
    state_machine_input = local.pipeline_event
    deferrable          = true
    waiter_delay        = local.waiter_delay_s
    waiter_max_attempts = ceil(local.p.timeout_min * 60 / local.waiter_delay_s)
    pool                = local.p.pool
    dependencies        = [local.pipeline_after]
  })

  pipeline_ingest_lambda = merge(local.aws_conn, {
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

  # One of the two (different attribute sets, so picked from a list).
  pipeline_ingest = concat(
    local.pipeline_custom_sfn ? [local.pipeline_ingest_custom_sfn] : [],
    local.pipeline_custom_sfn ? [] : [local.pipeline_ingest_lambda],
  )[0]

  pipeline_ingest_loop = merge(local.pipeline_sfn_base, {
    task_id           = "ingest_loop"
    state_machine_arn = local.p.drain_loop_arn
    # A custom pipeline names its own function: the drain loop is the data source's, shared.
    state_machine_input = (
      local.p.bronze == "custom"
      ? "{\"function\": ${jsonencode(local.p.function_arn)}, \"event\": ${local.pipeline_event}}"
      : "{\"event\": ${local.pipeline_event}}"
    )
    dependencies = [local.pipeline_after]
  })

  pipeline_ingest_tasks = concat(
    ["ingest"],
    local.pipeline_loop ? ["ingest_loop"] : [],
    local.pipeline_snapshot ? ["ingest_snapshot"] : [],
    local.pipeline_windows ? ["ingest_windows"] : [],
  )

  # The shared job's sizing: the silver config's `glue` (decoded once; a custom job's config is its script's).
  # The silver table the run writes: the pipeline's own, or its keys pipeline's target's.
  pipeline_silver_table = coalesce(try(local.p.silver.table, null), local.p.name)

  pipeline_silver_glue = try(jsondecode(local.p.silver.config).glue, {})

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
    # No duplicate runs (O17): the task waits the run's whole Glue timeout plus a margin, and a
    # retry reattaches to the run its first try started (durable) instead of starting another.
    # durable takes effect from Airflow 3.3; below it only the deprecated resume_glue_job_on_retry
    # does (drop it on 3.3). No stop_job_run_on_kill: with durable it would stop that run and
    # start a new one.
    durable                  = true
    resume_glue_job_on_retry = true
    waiter_delay             = local.waiter_delay_s
    waiter_max_attempts      = ceil(local.p.silver.timeout_min * 60 / local.waiter_delay_s) + local.glue_waiter_margin
    # A skipped ingest (a past run_date, O5) still runs silver against that date's bronze.
    trigger_rule = "none_failed"
    # Airflow 3 Asset, for downstream (gold) DAGs.
    outlets      = [merge({ __type__ = "airflow.sdk.Asset" }, local.pipeline_asset)]
    dependencies = local.pipeline_ingest_tasks
    },
    # Sizing per run (S9), from the config's `glue` (defaults as silver.config). A custom job
    # keeps its own sizing: its config is the script's, not a silver config.
    local.p.silver.custom ? {} : {
      run_job_kwargs = {
        WorkerType      = try(local.pipeline_silver_glue.worker_type, "G.1X")
        NumberOfWorkers = try(local.pipeline_silver_glue.workers, 2)
        Timeout         = local.p.silver.timeout_min
      }
    },
    {
      # One writer per silver table (S13, O8): the pipeline's own one-slot pool.
      pool = local.pipeline_silver_pool
  })

  # Manual runs fold into the main DAG (O16): a scheduled run takes the defaults.
  pipeline_params = merge({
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
      description = "Ingest even though run_date is earlier than the run's own date (re-landing a past date's full snapshot)."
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

  # schedules_enabled = false: every DAG is created paused (is_paused_upon_creation), O20; manual runs
  # work either way. Absent otherwise, so the YAML of an environment with schedules on is unchanged.
  pipeline_paused = var.lake.schedules_enabled ? {} : { is_paused_upon_creation = true }

  # One trigger DAG per extra schedule (spec 6.4): it only starts the main DAG with the entry's mode
  # as conf. max_active_runs = 1 on the main DAG queues the triggered run behind an active one.
  pipeline_extra_dags = {
    for k, e in try(local.p.extra_schedules, {}) : "${var.source_id}__${local.p.name}__${k}" => merge(local.pipeline_paused, {
      start_date      = var.airflow.start_date
      catchup         = false
      max_active_runs = 1
      schedule        = e.cron
      timezone        = e.timezone
      description     = "${var.source_id}.${local.p.name}: starts ${var.source_id}__${local.p.name} (${e.mode}) on ${e.cron}; the main DAG queues it behind an active run."
      tags            = local.pipeline_tags
      tasks = [merge(local.pipeline_trigger_base, {
        task_id        = "trigger"
        trigger_dag_id = local.pipeline_dag_id
        # Only keys the main DAG has params for: Airflow adds any other conf key as a new param,
        # silently. loop exists when something loops; page_size (validated) with the snapshot.
        conf = merge(
          { mode = e.mode },
          local.pipeline_loop ? { loop = e.loop } : {},
          e.page_size == null ? {} : { page_size = e.page_size },
        )
      })]
    })
  }

  pipeline_trigger_base = {
    operator = "airflow.providers.standard.operators.trigger_dagrun.TriggerDagRunOperator"
  }

  pipeline_tags = distinct(concat(
    ["source:${var.source_id}", "source_system:${local.p.source_system_name}", "kind:${var.kind}", "bronze:${local.p.bronze}"],
    var.airflow.tags,
  ))

  pipeline_dag_id = "${var.source_id}__${local.p.name}"
  # The silver table the run writes, and its pool: a keys pipeline's are its target's (S13).
  pipeline_silver_pool = coalesce(try(local.p.silver.pool, null), "silver__${var.source_id}__${local.pipeline_silver_table}")
  pipeline_asset = {
    name = "silver.${var.source_id}__${local.pipeline_silver_table}"
    uri  = "iceberg://glue_catalog/silver/${var.source_id}__${local.pipeline_silver_table}"
  }

  # The pipeline's spec (O19): everything its main DAG is built from. The generated YAML's main
  # DAG is its dag settings plus its tasks, and a custom DAG rebuilds the same tasks from it
  # (lake_airflow.pipeline_tasks), so the two cannot disagree. Tasks are dag-factory's task
  # entries (operator, dependencies, __type__ objects), which pipeline_tasks reads the same way.
  pipeline_spec = {
    dag_id    = local.pipeline_dag_id
    source_id = var.source_id
    name      = local.p.name
    dag = merge(local.pipeline_paused, {
      start_date      = var.airflow.start_date
      catchup         = false
      max_active_runs = 1
      schedule        = try(local.p.schedule.cron, null)
      timezone        = try(local.p.schedule.timezone, "UTC")
      description     = "${var.source_id}.${local.p.name}: ${try("${local.p.schedule.mode} on ${local.p.schedule.cron}", "manual runs only")}; manual runs (backfill, ad hoc full reload, silver for a past run_date) through the params."
      tags            = local.pipeline_tags
      params          = local.pipeline_params
    })
    pools = {
      ingest = local.p.pool
      silver = local.pipeline_silver == null ? null : local.pipeline_silver_pool
    }
    asset = local.pipeline_silver == null ? null : local.pipeline_asset
    tasks = concat(
      [merge(local.ingest_needed, { op_kwargs = { run_date = local.run_date, run_after = local.run_after, force_ingest = "{{ params.force_ingest }}" } })],
      local.pipeline_routed ? [local.pipeline_route] : [],
      [local.pipeline_ingest],
      local.pipeline_loop ? [local.pipeline_ingest_loop] : [],
      local.pipeline_snapshot ? [local.pipeline_ingest_snapshot] : [],
      local.pipeline_windows ? [local.pipeline_ingest_windows] : [],
      local.pipeline_silver == null ? [] : [local.pipeline_silver],
    )
  }

  pipeline_dags = merge(local.pipeline_extra_dags, {
    (local.pipeline_dag_id) = merge(local.pipeline_spec.dag, { tasks = local.pipeline_spec.tasks })
  })
}
