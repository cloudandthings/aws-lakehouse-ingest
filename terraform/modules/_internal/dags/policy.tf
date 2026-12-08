# The Airflow role lives outside this repo (O10): output the policy it needs for this pipeline's
# DAGs, exactly the actions their operators call, on exactly this pipeline's resources.

data "aws_partition" "current" {}
data "aws_region" "current" {}
data "aws_caller_identity" "current" {}

locals {
  # A pipeline's custom function is its own (and so is starting the drain loop on it); the data
  # source's shared function and drain loop are the data source's to grant.
  pipeline_custom_ingest = try(var.pipeline.bronze, null) == "custom"

  custom_state_machine = try(var.pipeline.state_machine_arn, null)

  lambda_arns = distinct(concat(
    local.pipeline_custom_ingest && local.custom_state_machine == null ? [var.pipeline.function_arn] : [],
  ))
  state_machine_arns = distinct(concat(
    local.pipeline_custom_ingest && local.pipeline_loop ? [var.pipeline.drain_loop_arn] : [],
    local.custom_state_machine == null ? [] : [local.custom_state_machine],
  ))
  execution_arns = [for a in local.state_machine_arns : "${replace(a, ":stateMachine:", ":execution:")}:*"]

  # A pipeline's custom job is its own; the lake's shared job is the data source's to grant.
  pipeline_custom_job = try(var.pipeline.silver.custom, false) ? [var.pipeline.silver.job_name] : []

  glue_job_arns = [
    for j in sort(distinct(local.pipeline_custom_job)) :
    "arn:${data.aws_partition.current.partition}:glue:${data.aws_region.current.region}:${data.aws_caller_identity.current.account_id}:job/${j}"
  ]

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
    length(local.glue_job_arns) == 0 ? [] : [{
      # GlueJobOperator: GetJob (the job exists), StartJobRun, GetJobRun (wait), GetJobRuns
      # (re-attach on retry), BatchStopJobRun (on kill).
      Sid      = "RunSilver"
      Effect   = "Allow"
      Action   = ["glue:StartJobRun", "glue:GetJobRun", "glue:GetJobRuns", "glue:GetJob", "glue:BatchStopJobRun"]
      Resource = local.glue_job_arns
    }],
  )

  airflow_policy_json = jsonencode({ Version = "2012-10-17", Statement = local.airflow_statements })
}
