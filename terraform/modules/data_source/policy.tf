# The Airflow role lives outside this repo (O10): output the policy it needs for the data
# source's shared resources (its pipelines' standard ingest tasks call them), exactly the
# actions their operators call.

locals {
  lambda_arns        = local.bronze == null ? [] : [local.bronze.function_arn]
  # db: the paged-snapshot and windowed-backfill state machines too. Not the parallel function:
  # only its state machines invoke it.
  state_machine_arns = local.bronze == null ? [] : compact([
    local.bronze.loop_state_machine_arn,
    try(local.bronze.snapshot_state_machine_arn, null),
    try(local.bronze.backfill_state_machine_arn, null),
  ])
  execution_arns     = [for a in local.state_machine_arns : "${replace(a, ":stateMachine:", ":execution:")}:*"]

  airflow_statements = concat(
    length(local.lambda_arns) == 0 ? [] : [{
      Sid      = "InvokeIngestion"
      Effect   = "Allow"
      Action   = ["lambda:InvokeFunction"]
      Resource = local.lambda_arns
    }],
    length(local.state_machine_arns) == 0 ? [] : [
      {
        Sid      = "StartIngestion"
        Effect   = "Allow"
        Action   = ["states:StartExecution"]
        Resource = local.state_machine_arns
      },
      {
        # The deferrable operator's trigger polls the execution.
        Sid      = "WatchIngestion"
        Effect   = "Allow"
        Action   = ["states:DescribeExecution"]
        Resource = local.execution_arns
      },
    ],
  )

  airflow_policy_json = length(local.airflow_statements) == 0 ? null : jsonencode({ Version = "2012-10-17", Statement = local.airflow_statements })
}
