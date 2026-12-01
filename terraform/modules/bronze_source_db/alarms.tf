# EMF metrics the handler emits (namespace bronze_db, dimensions pipeline and table) when
# one of these errors ends a run (docs/db/errors.md). One alarm per table and metric.

locals {
  emf_alarms = {
    PreflightFailed  = "Reflection checks failed before extraction. Fix: \"backend\": \"pyarrow\", exclude or cast the column, or upgrade the server."
    ConnectorXFailed = "ConnectorX raised. Fix: \"backend\": \"pyarrow\" on the table, under a new name (bronze types change)."
    BackendChanged   = "The resolved backend differs from the last successful run. Fix: land under a new name, or set backend back."
  }

  # Per function: the parallel function emits under its own pipeline_name.
  table_alarms = {
    for t in setproduct(keys(local.functions), local.tables, keys(local.emf_alarms)) :
    "${t[0]}.${t[1]}.${t[2]}" => { function = local.functions[t[0]], table = t[1], metric = t[2] }
  }
}

resource "aws_cloudwatch_metric_alarm" "emf" {
  for_each = local.table_alarms

  alarm_name          = "${each.value.function.name}-${replace(each.value.table, "_", "-")}-${lower(each.value.metric)}"
  alarm_description   = "${each.value.function.pipeline_name}.${each.value.table}: ${local.emf_alarms[each.value.metric]}"
  namespace           = "bronze_db"
  metric_name         = each.value.metric
  dimensions          = { pipeline = each.value.function.pipeline_name, table = each.value.table }
  statistic           = "Sum"
  period              = 300
  evaluation_periods  = 1
  threshold           = 1
  comparison_operator = "GreaterThanOrEqualToThreshold"
  treat_missing_data  = "notBreaching"
  alarm_actions       = var.alarm_actions
  ok_actions          = var.alarm_actions
  tags                = var.tags
}
