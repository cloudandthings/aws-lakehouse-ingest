data "aws_partition" "current" {}

# The split-loading loop (drain loop). An incremental run that stops at its time budget
# returns is_empty=false; the state machine re-invokes until a run lands nothing
# (docs/api/runs.md, docs/db/modes.md "Time budget and re-invocation"). The loop fixes the
# run date once, so a drain that crosses midnight lands in one year/month/day folder.

locals {
  partition = data.aws_partition.current.partition

  # Transient Lambda service errors only. A handler error (BrokenPageError, ConfigError,
  # PreflightError...) fails the execution: retrying it would not change the outcome, and the
  # next scheduled run retries anyway because a failed run holds the cursor.
  transient_retry = [
    {
      ErrorEquals     = ["Lambda.ServiceException", "Lambda.AWSLambdaException", "Lambda.SdkClientException"]
      IntervalSeconds = 2
      MaxAttempts     = 3
      BackoffRate     = 2
    },
    {
      # Reserved concurrency 1: an overlapping run (another DAG, a manual backfill on the
      # same function) is throttled. Wait for it rather than fail.
      ErrorEquals     = ["Lambda.TooManyRequestsException"]
      IntervalSeconds = 30
      MaxAttempts     = 10
      BackoffRate     = 1.5
    },
  ]

  loop_definition = {
    Comment = "Split loading for ${var.function_name}: invoke while is_empty is false. Input: {\"event\": <incremental Lambda event>}, and {\"function\": <arn>} to drain another function (custom ingestion; the role must allow invoking it), else ${var.function_name}. Every invocation gets the same partition_date: the event's own, else the UTC date the execution started."
    StartAt = "RunDate"
    States = {
      RunDate = {
        Type       = "Pass"
        Parameters = { "partition_date.$" = "States.ArrayGetItem(States.StringSplit($$.Execution.StartTime, 'T'), 0)" }
        ResultPath = "$.default"
        Next       = "Target"
      }
      Target = {
        # A custom-ingestion pipeline names its own function (spec 8): the loop is shared by the
        # data source's pipelines, standard and custom.
        Type    = "Choice"
        Choices = [{ Variable = "$.function", IsPresent = true, Next = "Init" }]
        Default = "SharedFunction"
      }
      SharedFunction = {
        Type       = "Pass"
        Result     = var.function_arn
        ResultPath = "$.function"
        Next       = "Init"
      }
      Init = {
        # The event's own partition_date wins (the second object of JsonMerge overrides the first).
        Type       = "Pass"
        Parameters = { "event.$" = "States.JsonMerge($.default, $.event, false)", "function.$" = "$.function", iteration = 1 }
        Next       = "Run"
      }
      Run = {
        Type     = "Task"
        Resource = "arn:${local.partition}:states:::lambda:invoke"
        Parameters = {
          "FunctionName.$" = "$.function"
          "Payload.$"      = "$.event"
        }
        ResultSelector = {
          "is_empty.$"     = "$.Payload.is_empty"
          "time_limited.$" = "$.Payload.time_limited"
          "load_ids.$"     = "$.Payload.load_ids"
        }
        ResultPath = "$.result"
        Retry      = local.transient_retry
        Next       = "Drained"
      }
      Drained = {
        Type = "Choice"
        Choices = [
          { Variable = "$.result.is_empty", BooleanEquals = true, Next = "Done" },
          { Variable = "$.iteration", NumericGreaterThanEquals = var.max_loop_iterations, Next = "MaxIterationsReached" },
        ]
        Default = "Again"
      }
      Again = {
        Type       = "Pass"
        Parameters = { "event.$" = "$.event", "function.$" = "$.function", "iteration.$" = "States.MathAdd($.iteration, 1)" }
        Next       = "Run"
      }
      Done = { Type = "Succeed" }
      MaxIterationsReached = {
        Type  = "Fail"
        Error = "MaxIterationsReached"
        Cause = "Still landing rows after ${var.max_loop_iterations} runs: raise max_loop_iterations, schedule the group more often, or check for an API that never drains."
      }
    }
  }
}

resource "aws_sfn_state_machine" "this" {
  name       = "${var.function_name}-loop"
  role_arn   = var.role_arn
  definition = jsonencode(local.loop_definition)
  tags       = var.tags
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
