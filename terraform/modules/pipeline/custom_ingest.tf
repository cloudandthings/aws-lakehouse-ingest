# Custom ingestion (spec 8): the operator's own Lambda function. Nothing is built for it; the
# modules grant only what calls it: the Airflow role (the airflow_policy_json output) and, when
# a schedule loops, the data source's shared drain loop, whose role gets invoke on the function.

locals {
  custom_ingest_loops = local.custom_ingest != null && (
    try(local.schedule.loop, false) || anytrue([for e in values(local.extra_schedules) : e.loop])
  )
}

# Only on a role the data source created: one brought in (existing_state_machine_role_arn) is
# the operator's to grant, as for every role brought in.
resource "aws_iam_role_policy" "custom_ingest_drain_loop" {
  count = local.custom_ingest_loops && try(local.custom_ingest.function_arn, null) != null && try(var.data_source.drain_loop.role_name, null) != null ? 1 : 0

  name = "invoke-${local.source_id}__${var.name}"
  role = var.data_source.drain_loop.role_name
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Sid      = "InvokeCustomIngestion"
      Effect   = "Allow"
      Action   = ["lambda:InvokeFunction"]
      Resource = [local.custom_ingest.function_arn]
    }]
  })
}
