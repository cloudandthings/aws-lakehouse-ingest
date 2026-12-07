# Offline: mocked AWS provider, plan only. The drain loop of one function, under a role the
# caller passes in.

mock_provider "aws" {
  override_during = plan

  mock_data "aws_partition" {
    defaults = { partition = "aws" }
  }
  mock_resource "aws_sfn_state_machine" {
    defaults = { arn = "arn:aws:states:eu-west-1:123456789012:stateMachine:fn-loop" }
  }
}

variables {
  function_name       = "fn"
  function_arn        = "arn:aws:lambda:eu-west-1:123456789012:function:fn"
  role_arn            = "arn:aws:iam::123456789012:role/fn-states"
  max_loop_iterations = 10
  alarm_actions       = []
  tags                = {}
}

run "loop" {
  command = plan

  assert {
    condition     = aws_sfn_state_machine.this.name == "fn-loop" && aws_sfn_state_machine.this.role_arn == var.role_arn
    error_message = "The loop is named after the function and runs under the role passed in."
  }

  assert {
    condition     = output.state_machine_arn == "arn:aws:states:eu-west-1:123456789012:stateMachine:fn-loop"
    error_message = "The state machine ARN is an output."
  }

  assert {
    condition = (
      jsondecode(aws_sfn_state_machine.this.definition).States.Run.Parameters["FunctionName.$"] == "$.function"
      && jsondecode(aws_sfn_state_machine.this.definition).States.Target == {
        Type    = "Choice"
        Choices = [{ Variable = "$.function", IsPresent = true, Next = "Init" }]
        Default = "SharedFunction"
      }
      && jsondecode(aws_sfn_state_machine.this.definition).States.SharedFunction == {
        Type       = "Pass"
        Result     = var.function_arn
        ResultPath = "$.function"
        Next       = "Init"
      }
    )
    error_message = "The loop invokes the function passed in, unless the input names another (custom ingestion: {\"function\": <arn>, \"event\": ...})."
  }

  assert {
    condition = (
      jsondecode(aws_sfn_state_machine.this.definition).States.Init.Parameters["function.$"] == "$.function"
      && jsondecode(aws_sfn_state_machine.this.definition).States.Again.Parameters["function.$"] == "$.function"
    )
    error_message = "Every iteration invokes the same function."
  }

  assert {
    condition     = jsondecode(aws_sfn_state_machine.this.definition).States.Run.Resource == "arn:aws:states:::lambda:invoke"
    error_message = "The loop invokes through the Step Functions Lambda integration."
  }

  assert {
    condition     = toset([for a in aws_cloudwatch_metric_alarm.failed : a.metric_name]) == toset(["ExecutionsFailed", "ExecutionsTimedOut"])
    error_message = "The drain loop alarms on failure."
  }

  assert {
    condition     = toset([for a in aws_cloudwatch_metric_alarm.failed : a.alarm_name]) == toset(["fn-loop-executionsfailed", "fn-loop-executionstimedout"])
    error_message = "Loop alarms keep their names."
  }

  assert {
    condition     = jsondecode(aws_sfn_state_machine.this.definition).States.Drained.Choices[0] == { Variable = "$.result.cut_short", BooleanEquals = false, Next = "Done" }
    error_message = "The loop stops when a run was not cut short (drained), whatever it landed."
  }

  assert {
    condition     = jsondecode(aws_sfn_state_machine.this.definition).States.Drained.Choices[1] == { Variable = "$.iteration", NumericGreaterThanEquals = 10, Next = "MaxIterationsReached" }
    error_message = "The loop gives up after max_loop_iterations runs."
  }

  assert {
    condition = jsondecode(aws_sfn_state_machine.this.definition).States.RunDate == {
      Type       = "Pass"
      Parameters = { "partition_date.$" = "States.ArrayGetItem(States.StringSplit($$.Execution.StartTime, 'T'), 0)" }
      ResultPath = "$.default"
      Next       = "Target"
    }
    error_message = "The loop's run date defaults to the UTC date the execution started."
  }

  assert {
    condition = (
      jsondecode(aws_sfn_state_machine.this.definition).StartAt == "RunDate"
      && jsondecode(aws_sfn_state_machine.this.definition).States.Init.Parameters["event.$"] == "States.JsonMerge($.default, $.event, false)"
      && jsondecode(aws_sfn_state_machine.this.definition).States.Again.Parameters["event.$"] == "$.event"
      && jsondecode(aws_sfn_state_machine.this.definition).States.Run.Parameters["Payload.$"] == "$.event"
    )
    error_message = "Every invocation gets the same partition_date: the event's own, else the default merged in once at the start."
  }
}

run "loop_passes_the_whole_event_through" {
  command = plan

  assert {
    condition     = jsondecode(aws_sfn_state_machine.this.definition).States.Run.Parameters["Payload.$"] == "$.event" && jsondecode(aws_sfn_state_machine.this.definition).States.Again.Parameters["event.$"] == "$.event"
    error_message = "The loop sends the whole event (including an inline config) on every iteration and keeps it between them."
  }
}

run "needs_a_role" {
  command = plan

  variables {
    role_arn = null
  }

  expect_failures = [var.role_arn]
}
