# The weekly maintenance DAG (docs/orchestration/design.md O8, O11; docs/silver/maintenance.md):
# dag-factory 1.1.0 YAML with one GlueJobOperator running iceberg_maintenance on the silver
# database. Create only, rendered while the maintenance job and create_maintenance_dag are on.
# Written next to the pipelines' DAGs (dag_bucket / dag_prefix) and output either way.

locals {
  maintenance_dag = var.create_maintenance_job && var.create_maintenance_dag
  # No "__": a pipeline DAG id is always <source_id>__<group>, so this one never collides.
  maintenance_dag_id = "iceberg_maintenance"
  # The maintenance job's timeout (glue.tf), which its DAG task waits for.
  maintenance_timeout_min = 240
  # Its wait (O17): polled every minute, for the timeout plus a margin of polls.
  maintenance_waiter_delay_s = 60
  maintenance_waiter_margin  = 15
  maintenance_job_arn = (
    "arn:${local.partition}:glue:${local.region}:${local.account_id}:job/${var.name_prefix}-iceberg-maintenance"
  )

  # schedules_enabled = false: created paused (is_paused_upon_creation), O20. Absent otherwise, so an
  # environment with schedules on renders the same YAML as before the switch existed.
  maintenance_paused = var.schedules_enabled ? {} : { is_paused_upon_creation = true }

  maintenance_dags = {
    (local.maintenance_dag_id) = merge(local.maintenance_paused, {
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
        # No duplicate runs (O17): wait the job's whole timeout plus a margin of one-minute polls,
        # and reattach a retry to the run its first try started (durable; below Airflow 3.3 only
        # the deprecated resume_glue_job_on_retry takes effect). No stop_job_run_on_kill: with
        # durable it would stop that run and start a new one.
        durable                  = true
        resume_glue_job_on_retry = true
        waiter_delay             = local.maintenance_waiter_delay_s
        waiter_max_attempts      = ceil(local.maintenance_timeout_min * 60 / local.maintenance_waiter_delay_s) + local.maintenance_waiter_margin
      })]
    })
  }
  maintenance_dag_yaml = local.maintenance_dag ? yamlencode(local.maintenance_dags) : null
  maintenance_dag_key  = "${trimsuffix(var.dag_prefix, "/")}/${local.maintenance_dag_id}.yaml"

  silver_job_arn = "arn:${local.partition}:glue:${local.region}:${local.account_id}:job/${var.name_prefix}-silver"

  # For the Airflow role (outside this repo, O10): GlueJobOperator's GetJob, StartJobRun,
  # GetJobRun (wait), GetJobRuns (re-attach on retry), BatchStopJobRun (on kill), on each
  # platform job that exists: the shared silver job (every pipeline's standard silver task;
  # a pipeline's own airflow_policy_json covers only its custom silver job) and the
  # maintenance job.
  platform_airflow_statements = concat(
    var.create_silver_job ? [{ Sid = "RunSilver", arn = local.silver_job_arn }] : [],
    var.create_maintenance_job ? [{ Sid = "RunMaintenance", arn = local.maintenance_job_arn }] : [],
  )
  platform_airflow_policy_json = length(local.platform_airflow_statements) == 0 ? null : jsonencode({
    Version = "2012-10-17"
    Statement = [for s in local.platform_airflow_statements : {
      Sid      = s.Sid
      Effect   = "Allow"
      Action   = ["glue:StartJobRun", "glue:GetJobRun", "glue:GetJobRuns", "glue:GetJob", "glue:BatchStopJobRun"]
      Resource = [s.arn]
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

# The Airflow scaffolding (src/orchestration/, docs/orchestration/airflow.md) ships with each release,
# next to the DAG YAML. lake_dags.py puts its own folder on sys.path, so the prefix may be a
# subfolder of a shared DAG folder.
locals {
  scaffolding_dir = coalesce(var.airflow_scaffolding_dir, "${path.module}/../../../src/orchestration")
  scaffolding_files = {
    "lake_dags.py"    = "text/x-python"
    "lake_airflow.py" = "text/x-python"
    "defaults.yml"    = "application/yaml"
  }
}

resource "aws_s3_object" "scaffolding" {
  for_each = var.dag_bucket == null ? {} : local.scaffolding_files

  bucket       = var.dag_bucket
  key          = "${trimsuffix(var.dag_prefix, "/")}/${each.key}"
  source       = "${local.scaffolding_dir}/${each.key}"
  source_hash  = filemd5("${local.scaffolding_dir}/${each.key}")
  content_type = each.value
  tags         = var.tags
}
