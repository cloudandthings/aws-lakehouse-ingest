# Internal component: a source's silver. The pipeline module validates every input; this module
# renders the per-table silver configs and builds the optional custom Glue job (silver S1).

variable "source_id" {
  description = "Source id (validated by the caller): silver tables silver.<source_id>__<table>, the custom job silver-<source_id>."
  type        = string
}

variable "kind" {
  description = "api or db: the silver reader (silver config `kind`)."
  type        = string
}

variable "lake" {
  description = "lake_platform outputs used here (pass the module's lake object)."
  type = object({
    bucket                      = string
    bronze_root                 = string
    artifacts_root              = string
    silver_job_name             = optional(string)
    glue_role_arn               = string
    glue_security_configuration = optional(string)
    common_arguments            = map(string)
    glue_job_defaults = object({
      glue_version      = string
      worker_type       = string
      number_of_workers = number
      command           = string
      python_version    = string
    })
  })
}

variable "tables" {
  description = "{ <bronze table> = { config = <silver config>, custom = <bool> } }: source_id, table and kind are filled in; custom = true runs the table through the custom job. `any`: configs differ in shape."
  type        = any
}

variable "custom_job" {
  description = "The pipeline's own silver Glue job, for tables with custom = true. Null: none."
  type = object({
    script      = string
    name        = optional(string)
    role_arn    = optional(string)
    arguments   = optional(map(string), {})
    max_retries = optional(number, 0)
  })
  default = null
}

variable "tags" {
  description = "Tags for every resource."
  type        = map(string)
  default     = {}
}
