# Internal component: a source's Airflow DAGs. The pipeline module validates every input; this
# module renders the DAG YAML and the Airflow role's policy from the ARNs and Glue job names it
# is given.

variable "source_id" {
  description = "Source id (validated by the caller): DAG ids <source_id>__<group>, silver Assets silver.<source_id>__<table>, pool silver__<source_id>."
  type        = string
}

variable "kind" {
  description = "api or db: the DAGs' <kind>_bronze tag."
  type        = string
}

variable "lake" {
  description = "lake_platform outputs the silver tasks pass to the Glue job (pass the module's lake object)."
  type = object({
    bronze_root = string
    warehouse   = string
  })
}

variable "silver_configs" {
  description = "Rendered silver config (JSON) per bronze table: the silver component's pipeline_configs. One Glue task per table; its `glue` sizes the run."
  type        = map(string)
  default     = {}
}

variable "silver_jobs" {
  description = "Glue job name per silver table (same keys as silver_configs): the silver component's job_names."
  type        = map(string)
  default     = {}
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
  default = {}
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

variable "pipeline" {
  description = "One pipeline's DAG file (docs/orchestration/design.md O16) instead of a source's groups and manual DAG (leave those empty): its main DAG <source_id>__<name>. name is the table; source_system_name and bronze (standard | custom) are tags; config is the bronze config (JSON) the event carries inline; function_arn is what ingest invokes, drain_loop_arn what ingest_loop starts (schedule.loop); db: snapshot_arn the paged-snapshot state machine ingest_snapshot starts (a run with page_size), backfill_arn the windowed-backfill state machine ingest_windows starts (a backfill with windows), both with parallel_config (the bronze config under <source_id>__<name>_parallel) inline (null: no such task); pool is the ingest pool; modes are the mode param's choices and default_mode its default when there is no schedule; schedule null is manual runs only; extra_schedules each render a trigger DAG <source_id>__<name>__<key> starting the main DAG with conf { mode, loop, page_size }; silver is the silver task: config the job's --pipeline_config (a custom job's is optional), job_name the Glue job, custom a pipeline's own job (the task passes no sizing: the job's own applies); null is no silver task."
  type = object({
    name               = string
    source_system_name = string
    bronze             = string
    config             = string
    function_arn       = string
    drain_loop_arn     = optional(string)
    parallel_config    = optional(string)
    snapshot_arn       = optional(string)
    backfill_arn       = optional(string)
    pool               = string
    modes              = list(string)
    default_mode       = string
    schedule = optional(object({
      cron      = string
      timezone  = string
      mode      = string
      loop      = bool
      page_size = optional(number)
    }))
    extra_schedules = optional(map(object({
      cron      = string
      timezone  = string
      mode      = string
      loop      = bool
      page_size = optional(number)
    })), {})
    silver = optional(object({
      config   = optional(string)
      job_name = string
      custom   = optional(bool, false)
    }))
  })
  default = null
}

variable "lambda_timeout_s" {
  description = "The function's timeout: the Lambda operator's read timeout waits a minute longer."
  type        = number
}

variable "dag_bucket" {
  description = "Bucket the DAG YAML is written to (null: output only)."
  type        = string
  default     = null
}

variable "dag_prefix" {
  description = "Key prefix of the DAG YAML: <dag_prefix>/<source_id>.yaml (a pipeline's: <dag_prefix>/<source_id>__<name>.yaml)."
  type        = string
  default     = "dags"
}

variable "airflow" {
  description = "DAG settings. pool: the source DAGs' silver pool (default silver__<source_id>); silver_pool: a pipeline's silver task pool (default none)."
  type = object({
    start_date             = optional(string, "2026-01-01")
    tags                   = optional(list(string), [])
    ingest_needed_callable = optional(string, "lake_airflow.ingest_needed")
    ingest_route_callable  = optional(string, "lake_airflow.ingest_route")
    pool                   = optional(string)
    silver_pool            = optional(string)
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
