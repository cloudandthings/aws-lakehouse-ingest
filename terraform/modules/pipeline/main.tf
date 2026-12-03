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
  bronze_config = {
    pipeline_name               = local.dlt_pipeline_name
    dataset_name                = local.source_id
    bucket_url                  = var.data_source.lake.bronze_root
    (local.kind.connection_key) = var.data_source[local.kind.connection_key]
    (local.kind.tables_key)     = [merge(var.bronze.standard, { name = var.name })]
  }
}

locals {
  # Silver reads <bronze_root>/<source_id>/<name> with the data source's reader (kind).
  silver_config = var.silver == null ? null : merge(var.silver.config, {
    source_id = local.source_id
    table     = var.name
    kind      = var.data_source.kind
  })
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
}

locals {
  schedule = var.schedule == null ? null : {
    cron      = tostring(var.schedule.cron)
    timezone  = try(coalesce(var.schedule.timezone, "UTC"), "UTC")
    mode      = tostring(var.schedule.mode)
    loop      = try(coalesce(tobool(var.schedule.loop), false), false)
    page_size = try(tonumber(var.schedule.page_size), null)
  }
}
