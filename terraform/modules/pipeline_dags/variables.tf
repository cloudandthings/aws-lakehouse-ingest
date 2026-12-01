# Internal: what pipeline_api and pipeline_db share. The callers validate every input; this
# module only renders (silver configs, the custom silver job, DAG YAML, the Airflow policy).

variable "source_id" {
  description = "Source id (validated by the caller): DAG ids <source_id>__<group>, silver tables silver.<source_id>__<table>."
  type        = string
}

variable "kind" {
  description = "api or db: the silver reader (silver config `kind`)."
  type        = string
}

variable "lake" {
  description = "lake_platform outputs used here."
  type = object({
    bucket                      = string
    bronze_root                 = string
    warehouse                   = string
    artifacts_root              = string
    silver_job_name             = optional(string)
    glue_role_arn               = string
    silver_glue_zip             = optional(string)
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

variable "silver" {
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

variable "groups" {
  description = "One scheduled DAG per group. ingest.event is the JSON the target gets (the run date is added); wrap = true nests it as {\"event\": ...} (the drain loop)."
  type = map(object({
    mode     = string
    schedule = string
    timezone = string
    tables   = list(string)
    ingest = object({
      target = string # lambda | state_machine
      arn    = string
      event  = string
      wrap   = optional(bool, false)
    })
  }))
}

variable "manual" {
  description = "The <source_id>__manual DAG (null: none): the function it invokes, the tables an incremental or backfill run defaults to, and the windowed-backfill state machine a backfill with `windows` starts (null: none)."
  type = object({
    function_arn               = string
    incremental_tables         = list(string)
    backfill_state_machine_arn = optional(string)
  })
  default = null
}

variable "lambda_timeout_s" {
  description = "The function's timeout: the Lambda operator's read timeout waits a minute longer."
  type        = number
}

variable "orchestrator" {
  description = "airflow renders and writes the DAGs; aws renders none."
  type        = string
}

variable "dag_bucket" {
  description = "Bucket the DAG YAML is written to (null: output only)."
  type        = string
  default     = null
}

variable "dag_prefix" {
  description = "Key prefix of the DAG YAML: <dag_prefix>/<source_id>.yaml."
  type        = string
  default     = "dags"
}

variable "airflow" {
  description = "DAG settings."
  type = object({
    start_date             = optional(string, "2026-01-01")
    tags                   = optional(list(string), [])
    ingest_needed_callable = optional(string, "lake_airflow.ingest_needed")
    ingest_route_callable  = optional(string, "lake_airflow.ingest_route")
    pool                   = optional(string)
    ingest_timeout_min     = optional(number, 720)
    aws_conn_id            = optional(string)
  })
  default = {}
}

variable "tags" {
  description = "Tags for every resource."
  type        = map(string)
  default     = {}
}
