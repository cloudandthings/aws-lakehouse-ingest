# One pipeline (docs/orchestration/design.md O16): one table of a data source, its bronze
# ingestion and its optional silver. Every rule on the inputs is a variable validation
# (variables.tf), so a wrong input fails there alone: nothing that reads it is evaluated.

locals {
  source_id = var.data_source.source_id

  # The dlt pipeline name: always derived, never configurable (an override would let two
  # pipelines share state by mistake). Part of the state identity, with dataset_name and bucket_url.
  dlt_pipeline_name = "${local.source_id}__${var.name}"

  # The bronze config differs by kind in its connection key and its table list; ask the entry.
  kinds = {
    api = { connection_key = "client", tables_key = "resources" }
    db  = { connection_key = "connection", tables_key = "tables" }
  }
  kind = local.kinds[var.data_source.kind]

  # The full bronze config of a standard pipeline: the data source's connection (secret
  # references unresolved) and the pipeline's one table. Its DAG sends it inline in the event.
  bronze_config = try(var.bronze.standard, null) == null ? null : {
    pipeline_name               = local.dlt_pipeline_name
    dataset_name                = local.source_id
    bucket_url                  = var.data_source.lake.bronze_root
    (local.kind.connection_key) = var.data_source[local.kind.connection_key]
    (local.kind.tables_key)     = [merge(var.bronze.standard, { name = var.name })]
  }

  # db: the same config under <source_id>__<name>_parallel, for the data source's paged-snapshot
  # and windowed-backfill state machines (their executions run many invocations at once and write
  # dlt state rows: never under the incremental's name). Its DAG sends it in the execution input.
  parallel_bronze_config = var.data_source.kind == "db" && local.bronze_config != null ? merge(local.bronze_config, { pipeline_name = "${local.dlt_pipeline_name}_parallel" }) : null
}

locals {
  # Silver reads <bronze_root>/<source_id>/<name> with the data source's reader (kind).
  silver_config = try(var.silver.config, null) == null ? null : merge(var.silver.config, {
    source_id = local.source_id
    table     = var.name
    kind      = var.data_source.kind
  })
  # A silver Glue run's timeout when its config sets none (silver.config's glue.timeout_min
  # default, src/silver/config.py); its DAG task waits that long plus a margin (O17).
  silver_default_timeout_min = 60
}

locals {
  # The data source's delivery and Airflow defaults, overridden per pipeline; tags merge.
  dag_bucket = var.dag_bucket != null ? var.dag_bucket : var.data_source.dag_bucket
  dag_prefix = var.dag_prefix != null ? var.dag_prefix : var.data_source.dag_prefix
  airflow = merge(
    var.data_source.airflow,
    { for k, v in var.airflow : k => v if v != null && k != "tags" },
    { tags = distinct(concat(try(var.data_source.airflow.tags, []), var.airflow.tags)) },
  )
  tags = merge(var.data_source.tags, var.tags)

  # A custom DAG (O19): the operator's file in place of the generated YAML.
  custom_dag = try(var.dag.custom, null)
}

locals {
  schedule = var.schedule == null ? null : {
    cron      = tostring(var.schedule.cron)
    timezone  = try(coalesce(var.schedule.timezone, "UTC"), "UTC")
    mode      = tostring(var.schedule.mode)
    loop      = try(coalesce(tobool(var.schedule.loop), false), false)
    page_size = try(tonumber(var.schedule.page_size), null)
  }

  extra_schedules = {
    for k, v in var.extra_schedules : k => {
      cron      = tostring(v.cron)
      timezone  = try(coalesce(v.timezone, "UTC"), "UTC")
      mode      = tostring(v.mode)
      loop      = try(coalesce(tobool(v.loop), false), false)
      page_size = try(tonumber(v.page_size), null)
    }
  }
}

locals {
  # Custom ingestion (spec 8): the operator's own function, its config passed through verbatim.
  custom_ingest = try(var.bronze.custom, null)

  # api: a resource with `incremental`; db: a table with a `cursor`. Anything else is a snapshot,
  # which runs mode = full only. A custom function decides for itself: every mode is offered.
  incremental = local.custom_ingest != null || try(var.bronze.standard[var.data_source.kind == "db" ? "cursor" : "incremental"], null) != null

  # db: the data source's state machines, on the _parallel config. Only a table with a cursor
  # backfills, so only it gets the windowed backfill. Both run the standard function's plan and
  # finalize modes, so a custom pipeline gets neither.
  snapshot_arn = var.data_source.kind == "db" && local.custom_ingest == null ? try(var.data_source.snapshot_state_machine.arn, null) : null
  backfill_arn = var.data_source.kind == "db" && local.custom_ingest == null && local.incremental ? try(var.data_source.backfill_state_machine.arn, null) : null
}

# The main DAG <source_id>__<name>, in the pipeline's own DAG file <dag_prefix>/<source_id>__<name>.yaml.
module "dags" {
  source = "../_internal/dags"

  source_id = local.source_id
  kind      = var.data_source.kind
  lake      = var.data_source.lake

  pipeline = {
    name               = var.name
    source_system_name = var.data_source.source_system_name
    bronze             = local.custom_ingest == null ? "standard" : "custom"
    config             = local.custom_ingest == null ? jsonencode(local.bronze_config) : jsonencode(try(local.custom_ingest.config, {}))
    # Without a function, bronze.standard's validation fails the plan: these are never used null.
    function_arn = local.custom_ingest == null ? try(var.data_source.function.arn, null) : local.custom_function_arn
    # A custom state machine replaces the function as the ingest target (O16).
    state_machine_arn = try(local.custom_ingest.state_machine_arn, null)
    timeout_min       = try(local.custom_ingest.timeout_min, null)
    drain_loop_arn    = try(var.data_source.drain_loop.arn, null)
    parallel_config   = local.parallel_bronze_config == null ? null : jsonencode(local.parallel_bronze_config)
    snapshot_arn      = local.snapshot_arn
    backfill_arn      = local.backfill_arn
    pool              = var.data_source.pool.name
    modes             = local.incremental ? ["incremental", "full", "backfill"] : ["full"]
    default_mode      = local.incremental ? "incremental" : "full"
    schedule          = local.schedule
    extra_schedules   = local.extra_schedules
    silver = local.silver_config != null ? {
      config      = jsonencode(local.silver_config)
      job_name    = var.data_source.lake.silver_job_name
      custom      = false
      timeout_min = try(local.silver_config.glue.timeout_min, local.silver_default_timeout_min)
      } : local.custom_silver != null ? {
      config      = local.custom_silver_config
      job_name    = local.custom_silver_job_name
      custom      = true
      timeout_min = local.custom_silver_timeout_min
    } : null
  }

  custom_dag       = local.custom_dag
  lambda_timeout_s = local.custom_ingest == null ? try(var.data_source.function.timeout_s, 900) : try(local.custom_ingest.timeout_s, 900)
  dag_bucket       = local.dag_bucket
  dag_prefix       = local.dag_prefix
  airflow          = local.airflow
  tags             = local.tags
}
