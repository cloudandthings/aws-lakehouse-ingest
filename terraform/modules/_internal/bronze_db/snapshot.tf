# Paged snapshot: plan -> Map over pages -> finalize (docs/db/design.md D8). The template is
# templates/db_snapshot.asl.json.tftpl, with the function ARN and MaxConcurrency as variables;
# tests/db/test_db_asl.py renders the same template and runs it against the handler.
#
# Start an execution with {"source_id": "<source_id>", "table": "<table>", "page_size": N} and
# optionally "partition_date": "YYYY-MM-DD" (the run date; default: the UTC date the execution started).
# It runs on the parallel function, under the source's states role (created, or brought in).

resource "aws_sfn_state_machine" "snapshot" {
  count = var.snapshot_state_machine ? 1 : 0

  name     = "${local.functions.parallel.name}-snapshot"
  role_arn = local.state_machine_role_arn
  definition = templatefile("${path.module}/templates/db_snapshot.asl.json.tftpl", {
    function_arn    = module.parallel[0].function_arn
    forward_config  = var.forward_config
    max_concurrency = var.snapshot_max_concurrency
  })
  tags = var.tags
}

resource "aws_cloudwatch_metric_alarm" "snapshot_failed" {
  count = var.snapshot_state_machine ? 1 : 0

  alarm_name          = "${local.functions.parallel.name}-snapshot-failed"
  alarm_description   = "A paged snapshot of ${local.functions.parallel.pipeline_name} failed. Without finalize no manifest is written, so silver ignores its pages: re-run the snapshot."
  namespace           = "AWS/States"
  metric_name         = "ExecutionsFailed"
  dimensions          = { StateMachineArn = aws_sfn_state_machine.snapshot[0].arn }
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
