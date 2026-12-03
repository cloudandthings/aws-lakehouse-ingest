# Windowed backfill: plan -> Map over windows (docs/db/modes.md). The template is
# templates/db_backfill.asl.json.tftpl, with the function ARN and MaxConcurrency as variables;
# tests/db/test_db_asl.py renders the same template and runs it against the handler.
#
# Start an execution with {"source_id": "<source_id>", "table": "<table>", "windows": N} and
# optionally "partition_date": "YYYY-MM-DD" (the run date; default: the UTC date the execution started).
# It runs on the parallel function, under the source's states role (created, or brought in).

resource "aws_sfn_state_machine" "backfill" {
  count = var.backfill_state_machine ? 1 : 0

  name     = "${local.functions.parallel.name}-backfill"
  role_arn = local.state_machine_role_arn
  definition = templatefile("${path.module}/templates/db_backfill.asl.json.tftpl", {
    function_arn    = module.parallel[0].function_arn
    forward_config  = var.forward_config
    max_concurrency = var.backfill_max_concurrency
  })
  tags = var.tags
}

resource "aws_cloudwatch_metric_alarm" "backfill_failed" {
  count = var.backfill_state_machine ? 1 : 0

  alarm_name          = "${local.functions.parallel.name}-backfill-failed"
  alarm_description   = "A windowed backfill of ${local.functions.parallel.pipeline_name} failed. Backfill is stateless and appends: clear the run date's mode=backfill partition before re-running."
  namespace           = "AWS/States"
  metric_name         = "ExecutionsFailed"
  dimensions          = { StateMachineArn = aws_sfn_state_machine.backfill[0].arn }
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
