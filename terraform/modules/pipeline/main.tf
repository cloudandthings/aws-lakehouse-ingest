# One pipeline (docs/orchestration/design.md O16): one table of a data source, its bronze
# ingestion and its optional silver. Every rule on the inputs is a variable validation
# (variables.tf), so a wrong input fails there alone: nothing that reads it is evaluated.

locals {
  # A keys pipeline (keys_of, docs/silver/design.md S13) takes the data source of its target and
  # derives its bronze and silver from the target's; var.data_source is null then.
  keys_target = var.keys_of == null ? null : var.keys_of.keys_target
  # (Not try(): it turns a value with an unknown part, as a data source's function ARN is before apply, wholly unknown.)
  # The last entry is a placeholder that is never used: with neither a data_source nor a keys_of
  # the variable validation fails the plan, but tools that evaluate the module's defaults (tflint)
  # still need a data source to read.
  ds = concat(
    local.keys_target == null ? [] : [local.keys_target.data_source],
    var.data_source == null ? [] : [var.data_source],
    [{
      source_id          = "placeholder"
      kind               = "api"
      source_system_name = "placeholder"
      lake               = { artifacts_root = "", bucket = "", bronze_root = "", silver_job_name = null, glue_role_arn = null }
      client             = {}
      pool               = { name = "placeholder" }
      dag_bucket         = null
      dag_prefix         = "dags"
      airflow            = {}
      alarm_actions      = []
      tags               = {}
    }],
  )[0]

  source_id = local.ds.source_id

  # The keys pipeline's bronze: the target's standard table entry restricted to the source columns
  # behind its silver key, with no cursor (a full landing), on the target's data source. Only what
  # the target sets is copied (an unset attribute stays unset), never chunking or batch_size.
  keys_silver_columns = local.keys_target == null ? [] : [
    for k in local.keys_target.silver_config.key : one([for c in local.keys_target.silver_config.columns : c if c.name == k])
  ]
  keys_bronze = local.keys_target == null ? null : {
    for k, v in {
      table       = try(local.keys_target.bronze.table, null)
      schema      = try(local.keys_target.bronze.schema, null)
      where       = try(local.keys_target.bronze.where, null)
      backend     = try(local.keys_target.bronze.backend, null)
      primary_key = try(local.keys_target.bronze.primary_key, null)
      columns     = [for c in local.keys_silver_columns : c.source]
    } : k => v if v != null
  }

  # The keys pipeline's silver (the keys form, silver/configuration.md): the target's key columns
  # with their source and cleaning, its snapshot_guard and string_cleaning, written to the target's table.
  keys_silver = local.keys_target == null ? null : {
    for k, v in {
      deletes_of      = local.keys_target.name
      columns         = local.keys_silver_columns
      key             = local.keys_target.silver_config.key
      snapshot_guard  = try(local.keys_target.silver_config.snapshot_guard, null)
      string_cleaning = try(local.keys_target.silver_config.string_cleaning, null)
    } : k => v if v != null
  }

  # What the pipeline ingests as a standard db or api entry, whichever way it came.
  # The derived entry goes through JSON: a conditional cannot join two object types, even when one
  # is null, but a decoded null has no type. A given entry keeps its unknown values.
  bronze_standard = local.keys_bronze != null ? jsondecode(jsonencode(local.keys_bronze)) : try(var.bronze.standard, null)

  # The dlt pipeline name: always derived, never configurable (an override would let two
  # pipelines share state by mistake). Part of the state identity, with dataset_name and bucket_url.
  dlt_pipeline_name = "${local.source_id}__${var.name}"

  # The bronze config differs by kind in its connection key and its table list; ask the entry.
  kinds = {
    api = { connection_key = "client", tables_key = "resources" }
    db  = { connection_key = "connection", tables_key = "tables" }
  }
  kind = local.kinds[local.ds.kind]

  # The full bronze config of a standard pipeline: the data source's connection (secret
  # references unresolved) and the pipeline's one table. Its DAG sends it inline in the event.
  bronze_config = try(local.bronze_standard, null) == null ? null : {
    pipeline_name               = local.dlt_pipeline_name
    dataset_name                = local.source_id
    bucket_url                  = local.ds.lake.bronze_root
    (local.kind.connection_key) = local.ds[local.kind.connection_key]
    (local.kind.tables_key)     = [merge(local.bronze_standard, { name = var.name })]
  }

  # db: the same config under <source_id>__<name>_parallel, for the data source's paged-snapshot
  # and windowed-backfill state machines (their executions run many invocations at once and write
  # dlt state rows: never under the incremental's name). Its DAG sends it in the execution input.
  parallel_bronze_config = local.ds.kind == "db" && local.bronze_config != null ? merge(local.bronze_config, { pipeline_name = "${local.dlt_pipeline_name}_parallel" }) : null
}

locals {
  # Silver reads <bronze_root>/<source_id>/<name> with the data source's reader (kind).
  # The keys form goes through JSON, as bronze_standard's derived entry does.
  silver_config = (
    local.keys_silver != null
    ? jsondecode(jsonencode(local.keys_silver == null ? null : merge(local.keys_silver, { source_id = local.source_id, table = var.name, kind = local.ds.kind })))
    : try(var.silver.config, null) == null ? null : merge(var.silver.config, { source_id = local.source_id, table = var.name, kind = local.ds.kind })
  )
  # The silver table the pipeline's silver run writes: its own, or its target's (a keys pipeline).
  silver_table_name = local.keys_target == null ? var.name : local.keys_target.name
  # The one-slot pool of the silver writer of that table (S13): a keys pipeline's task takes its target's.
  silver_pool_name = "silver__${local.source_id}__${local.silver_table_name}"
  # A silver Glue run's timeout when its config sets none (silver.config's glue.timeout_min
  # default, src/silver/config.py); its DAG task waits that long plus a margin (O17).
  silver_default_timeout_min = 60
}

locals {
  # The data source's delivery and Airflow defaults, overridden per pipeline; tags merge.
  dag_bucket = var.dag_bucket != null ? var.dag_bucket : local.ds.dag_bucket
  dag_prefix = var.dag_prefix != null ? var.dag_prefix : local.ds.dag_prefix
  airflow = merge(
    local.ds.airflow,
    { for k, v in var.airflow : k => v if v != null && k != "tags" },
    { tags = distinct(concat(try(local.ds.airflow.tags, []), var.airflow.tags)) },
  )
  tags = merge(local.ds.tags, var.tags)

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
  incremental = local.custom_ingest != null || try(local.bronze_standard[local.ds.kind == "db" ? "cursor" : "incremental"], null) != null

  # db: the data source's state machines, on the _parallel config. Only a table with a cursor
  # backfills, so only it gets the windowed backfill. Both run the standard function's plan and
  # finalize modes, so a custom pipeline gets neither.
  snapshot_arn = local.ds.kind == "db" && local.custom_ingest == null ? try(local.ds.snapshot_state_machine.arn, null) : null
  backfill_arn = local.ds.kind == "db" && local.custom_ingest == null && local.incremental ? try(local.ds.backfill_state_machine.arn, null) : null
}

# The main DAG <source_id>__<name>, in the pipeline's own DAG file <dag_prefix>/<source_id>__<name>.yaml.
module "dags" {
  source = "../_internal/dags"

  source_id = local.source_id
  kind      = local.ds.kind
  lake      = local.ds.lake

  pipeline = {
    name               = var.name
    source_system_name = local.ds.source_system_name
    bronze             = local.custom_ingest == null ? "standard" : "custom"
    config             = local.custom_ingest == null ? jsonencode(local.bronze_config) : jsonencode(try(local.custom_ingest.config, {}))
    # Without a function, bronze.standard's validation fails the plan: these are never used null.
    function_arn = local.custom_ingest == null ? try(local.ds.function.arn, null) : local.custom_function_arn
    # A custom state machine replaces the function as the ingest target (O16).
    state_machine_arn = try(local.custom_ingest.state_machine_arn, null)
    timeout_min       = try(local.custom_ingest.timeout_min, null)
    drain_loop_arn    = try(local.ds.drain_loop.arn, null)
    parallel_config   = local.parallel_bronze_config == null ? null : jsonencode(local.parallel_bronze_config)
    snapshot_arn      = local.snapshot_arn
    backfill_arn      = local.backfill_arn
    pool              = local.ds.pool.name
    modes             = local.incremental ? ["incremental", "full", "backfill"] : ["full"]
    default_mode      = local.incremental ? "incremental" : "full"
    schedule          = local.schedule
    extra_schedules   = local.extra_schedules
    silver = local.silver_config != null ? {
      config      = jsonencode(local.silver_config)
      job_name    = local.ds.lake.silver_job_name
      custom      = false
      timeout_min = try(local.silver_config.glue.timeout_min, local.silver_default_timeout_min)
      table       = local.silver_table_name
      pool        = local.silver_pool_name
      } : local.custom_silver != null ? {
      config      = local.custom_silver_config
      job_name    = local.custom_silver_job_name
      custom      = true
      timeout_min = local.custom_silver_timeout_min
    } : null
  }

  custom_dag       = local.custom_dag
  lambda_timeout_s = local.custom_ingest == null ? try(local.ds.function.timeout_s, 900) : try(local.custom_ingest.timeout_s, 900)
  dag_bucket       = local.dag_bucket
  dag_prefix       = local.dag_prefix
  airflow          = local.airflow
  tags             = local.tags
}

# The silver pool in the `airflow pools import` format (docs/orchestration/airflow.md), beside
# the pipeline's DAG. A keys pipeline has none: its task runs in its target's pool.
resource "aws_s3_object" "silver_pools" {
  count = local.dag_bucket != null && local.keys_target == null && (local.silver_config != null || local.custom_silver != null) ? 1 : 0

  bucket = local.dag_bucket
  key    = "${trimsuffix(local.dag_prefix, "/")}/${local.silver_pool_name}.pools.json"
  content = jsonencode({
    (local.silver_pool_name) = {
      description      = "Silver writes of ${local.source_id}__${var.name}: one at a time."
      slots            = 1
      include_deferred = true # the silver task defers its Glue wait: a deferred task keeps its slot
    }
  })
  content_type = "application/json"
  tags         = local.tags
}
