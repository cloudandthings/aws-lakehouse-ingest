# db, standard ingestion: the EMF metrics the handler emits (namespace bronze_db, dimensions
# pipeline and table) when one of these errors ends a run (docs/db/errors.md). The data source
# does not know its tables, so each pipeline alarms on its own: one alarm per metric and per dlt
# pipeline name the table runs under (the parallel function's <source_id>__<name>_parallel too,
# when one of the data source's state machines runs it). A custom function emits none of them.

locals {
  emf_alarms = {
    PreflightFailed  = "Reflection checks failed before extraction. Fix: \"backend\": \"pyarrow\", exclude or cast the column, or upgrade the server."
    ConnectorXFailed = "ConnectorX raised. Fix: \"backend\": \"pyarrow\" on the table, under a new name (bronze types change)."
    BackendChanged   = "The resolved backend differs from the last successful run. Fix: land under a new name, or set backend back."
  }

  # dlt pipeline name => the function that emits under it.
  emf_functions = var.data_source.kind != "db" || local.custom_ingest != null ? {} : merge(
    { (local.dlt_pipeline_name) = var.data_source.function.name },
    local.snapshot_arn == null && local.backfill_arn == null ? {} : { "${local.dlt_pipeline_name}_parallel" = var.data_source.parallel_function.name },
  )

  emf_table_alarms = {
    for t in setproduct(keys(local.emf_functions), keys(local.emf_alarms)) : "${t[0]}.${t[1]}" => {
      pipeline = t[0]
      function = local.emf_functions[t[0]]
      metric   = t[1]
    }
  }
}

resource "aws_cloudwatch_metric_alarm" "emf" {
  for_each = local.emf_table_alarms

  alarm_name          = "${each.value.function}-${replace(var.name, "_", "-")}-${lower(each.value.metric)}"
  alarm_description   = "${each.value.pipeline}.${var.name}: ${local.emf_alarms[each.value.metric]}"
  namespace           = "bronze_db"
  metric_name         = each.value.metric
  dimensions          = { pipeline = each.value.pipeline, table = var.name }
  statistic           = "Sum"
  period              = 300
  evaluation_periods  = 1
  threshold           = 1
  comparison_operator = "GreaterThanOrEqualToThreshold"
  treat_missing_data  = "notBreaching"
  alarm_actions       = var.data_source.alarm_actions
  ok_actions          = var.data_source.alarm_actions
  tags                = local.tags
}
