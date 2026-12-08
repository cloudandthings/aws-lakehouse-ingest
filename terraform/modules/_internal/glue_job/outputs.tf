output "name" {
  description = "Glue job name."
  value       = aws_glue_job.this.name
}

output "arn" {
  description = "Glue job ARN."
  value       = aws_glue_job.this.arn
}

output "role_arn" {
  description = "Role the job runs as."
  value       = aws_glue_job.this.role_arn
}

output "glue_version" {
  description = "Glue version."
  value       = aws_glue_job.this.glue_version
}

output "worker_type" {
  description = "Default worker type."
  value       = aws_glue_job.this.worker_type
}

output "number_of_workers" {
  description = "Default number of workers."
  value       = aws_glue_job.this.number_of_workers
}

output "timeout" {
  description = "Job timeout in minutes."
  value       = aws_glue_job.this.timeout
}

output "max_retries" {
  description = "Glue retries."
  value       = aws_glue_job.this.max_retries
}

output "max_concurrent_runs" {
  description = "Concurrent runs the job allows."
  value       = aws_glue_job.this.execution_property[0].max_concurrent_runs
}

output "security_configuration" {
  description = "Glue security configuration (null without one)."
  value       = aws_glue_job.this.security_configuration
}

output "command" {
  description = "{ name, python_version, script_location }."
  value = {
    name            = aws_glue_job.this.command[0].name
    python_version  = aws_glue_job.this.command[0].python_version
    script_location = aws_glue_job.this.command[0].script_location
  }
}

output "default_arguments" {
  description = "The job's default arguments: lake.common_arguments merged with the caller's."
  value       = aws_glue_job.this.default_arguments
}

output "connections" {
  description = "Glue connection names."
  value       = aws_glue_job.this.connections
}
