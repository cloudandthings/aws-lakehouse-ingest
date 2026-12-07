data "aws_partition" "current" {}

# The split-loading loop (drain loop). An incremental run that stops at its time budget
# returns cut_short=true; the state machine re-invokes until a run is drained (not cut
# short, whatever rows it landed) (docs/api/runs.md, docs/db/modes.md "Time budget and re-invocation"). The loop fixes the
# run date once, so a drain that crosses midnight lands in one year/month/day folder.

locals {
  partition = data.aws_partition.current.partition
}

resource "aws_sfn_state_machine" "this" {
  name     = "${var.function_name}-loop"
  role_arn = var.role_arn
  # templates/loop.asl.json.tftpl: tests/orchestration/test_drain_loop.py runs the same template.
  # Its Run state retries transient Lambda service errors and throttling only: a handler error
  # (BrokenPageError, ConfigError, PreflightError...) fails the execution, and the next scheduled
  # run retries anyway because a failed run holds the cursor. A custom-ingestion pipeline's input
  # names its own function (docs/orchestration/design.md O16): the loop is shared by the data
  # source's pipelines, standard and custom.
  definition = templatefile("${path.module}/templates/loop.asl.json.tftpl", {
    function_name       = var.function_name
    function_arn        = var.function_arn
    max_loop_iterations = var.max_loop_iterations
    partition           = local.partition
  })
  tags = var.tags
}

resource "aws_cloudwatch_metric_alarm" "failed" {
  for_each = toset(["ExecutionsFailed", "ExecutionsTimedOut"])

  alarm_name          = "${var.function_name}-loop-${lower(each.key)}"
  alarm_description   = "The split-loading loop of ${var.function_name}: ${each.key}."
  namespace           = "AWS/States"
  metric_name         = each.key
  dimensions          = { StateMachineArn = aws_sfn_state_machine.this.arn }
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
