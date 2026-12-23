# Building block: one Glue job with this repo's defaults, taken from the lake (lakehouse_platform's
# glue_job_defaults and common_arguments), so a Glue version bump or a new shared argument
# reaches every job. Run sizing per table comes from the DAG's run_job_kwargs.

resource "aws_glue_job" "this" {
  name                   = var.name
  description            = var.description
  role_arn               = var.role_arn
  glue_version           = coalesce(var.glue_version, var.lake.glue_job_defaults.glue_version)
  worker_type            = coalesce(var.worker_type, var.lake.glue_job_defaults.worker_type)
  number_of_workers      = coalesce(var.number_of_workers, var.lake.glue_job_defaults.number_of_workers)
  timeout                = var.timeout
  max_retries            = var.max_retries
  security_configuration = var.lake.glue_security_configuration
  connections            = var.connections

  command {
    name            = var.lake.glue_job_defaults.command
    python_version  = var.lake.glue_job_defaults.python_version
    script_location = var.script_location
  }

  default_arguments = merge(var.lake.common_arguments, var.arguments)

  execution_property {
    max_concurrent_runs = var.max_concurrent_runs
  }

  tags = var.tags
}
