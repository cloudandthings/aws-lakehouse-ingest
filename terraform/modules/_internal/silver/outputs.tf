output "pipeline_configs" {
  description = "Rendered silver config per bronze table (JSON), as the Glue job gets it base64 in --pipeline_config."
  value       = local.pipeline_configs
}

output "job_names" {
  description = "Glue job per silver table: the lake's shared job, or the pipeline's custom job."
  value       = local.job_names
}

output "custom_job" {
  description = "The pipeline's custom silver Glue job (null without custom_job)."
  value = one([for j in module.custom_job : {
    name                   = j.name
    arn                    = j.arn
    role_arn               = j.role_arn
    glue_version           = j.glue_version
    worker_type            = j.worker_type
    number_of_workers      = j.number_of_workers
    timeout                = j.timeout
    max_retries            = j.max_retries
    max_concurrent_runs    = j.max_concurrent_runs
    security_configuration = j.security_configuration
    command_name           = j.command.name
    python_version         = j.command.python_version
    script_location        = j.command.script_location
    default_arguments      = j.default_arguments
  }])
}
