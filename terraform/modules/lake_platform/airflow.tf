# The weekly maintenance DAG (docs/orchestration/design.md O8, O11; docs/silver/maintenance.md):
# dag-factory 1.1.0 YAML with one GlueJobOperator running iceberg_maintenance on the silver
# database. Create only, rendered while the maintenance job and create_maintenance_dag are on.
# Written next to the pipelines' DAGs (dag_bucket / dag_prefix) and output either way.

locals {
  maintenance_dag = var.create_maintenance_job && var.create_maintenance_dag
  # No "__": a pipeline DAG id is always <source_id>__<group>, so this one never collides.
  maintenance_dag_id = "iceberg_maintenance"
  maintenance_job_arn = (
    "arn:${local.partition}:glue:${local.region}:${local.account_id}:job/${var.name_prefix}-iceberg-maintenance"
  )

  maintenance_dags = {
    (local.maintenance_dag_id) = {
      description     = "Weekly Iceberg maintenance of the ${local.database_name} database (compaction, snapshot expiry, orphan files, quarantine retention)."
      schedule        = var.maintenance_schedule
      timezone        = "UTC"
      start_date      = var.airflow.start_date
      catchup         = false
      max_active_runs = 1
      tags            = distinct(concat(["silver", "maintenance"], var.airflow.tags))
      tasks = [merge(var.airflow.aws_conn_id == null ? {} : { aws_conn_id = var.airflow.aws_conn_id }, {
        task_id             = "iceberg_maintenance"
        operator            = "airflow.providers.amazon.aws.operators.glue.GlueJobOperator"
        job_name            = "${var.name_prefix}-iceberg-maintenance"
        script_args         = merge(var.maintenance_arguments, { "--database" = local.database_name })
        wait_for_completion = true
        deferrable          = true
      })]
    }
  }
  maintenance_dag_yaml = local.maintenance_dag ? yamlencode(local.maintenance_dags) : null
  maintenance_dag_key  = "${trimsuffix(var.dag_prefix, "/")}/${local.maintenance_dag_id}.yaml"

  # For the Airflow role (outside this repo, O10): GlueJobOperator's GetJob, StartJobRun,
  # GetJobRun (wait), GetJobRuns (re-attach on retry), BatchStopJobRun (on kill).
  maintenance_airflow_policy_json = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Sid      = "RunMaintenance"
      Effect   = "Allow"
      Action   = ["glue:StartJobRun", "glue:GetJobRun", "glue:GetJobRuns", "glue:GetJob", "glue:BatchStopJobRun"]
      Resource = [local.maintenance_job_arn]
    }]
  })
}

resource "aws_s3_object" "maintenance_dag" {
  count = local.maintenance_dag && var.dag_bucket != null ? 1 : 0

  bucket       = var.dag_bucket
  key          = local.maintenance_dag_key
  content      = local.maintenance_dag_yaml
  content_type = "application/yaml"
  tags         = var.tags
}
