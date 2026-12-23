variable "lake" {
  description = "lakehouse_platform outputs used here (pass the module: lake = module.platform): the shared job arguments, the Glue job defaults and the security configuration."
  type = object({
    common_arguments = map(string)
    glue_job_defaults = object({
      glue_version      = string
      worker_type       = string
      number_of_workers = number
      command           = string
      python_version    = string
    })
    glue_security_configuration = optional(string)
  })
}

variable "name" {
  description = "Glue job name."
  type        = string
}

variable "description" {
  description = "Glue job description."
  type        = string
  default     = null
}

variable "role_arn" {
  description = "Role the job runs as."
  type        = string
}

variable "script_location" {
  description = "S3 URI of the job's entry script."
  type        = string
}

variable "arguments" {
  description = "Job arguments added to lake.common_arguments; a key in both takes this value."
  type        = map(string)
  default     = {}
}

variable "timeout" {
  description = "Job timeout in minutes."
  type        = number
}

variable "max_retries" {
  description = "Glue retries (0: Airflow retries)."
  type        = number
  default     = 0
}

variable "max_concurrent_runs" {
  description = "Concurrent runs the job allows."
  type        = number
  default     = 1
}

variable "tags" {
  description = "Tags for the job."
  type        = map(string)
  default     = {}
}

variable "glue_version" {
  description = "Glue version; null takes lake.glue_job_defaults."
  type        = string
  default     = null
}

variable "worker_type" {
  description = "Worker type; null takes lake.glue_job_defaults."
  type        = string
  default     = null
}

variable "number_of_workers" {
  description = "Number of workers; null takes lake.glue_job_defaults."
  type        = number
  default     = null
}

variable "connections" {
  description = "Glue connection names the job uses."
  type        = list(string)
  default     = []
}
