# Internal component: a pipeline's Airflow DAGs. The pipeline module validates every input; this
# module renders the DAG YAML and the Airflow role's policy from the ARNs and Glue job name it
# is given.

variable "source_id" {
  description = "Source id (validated by the caller): DAG ids <source_id>__<name>, silver Assets silver.<source_id>__<name>."
  type        = string
}

variable "kind" {
  description = "api or db: the DAGs' <kind>_bronze tag."
  type        = string
}

variable "lake" {
  description = "lakehouse_platform outputs the silver task passes to the Glue job (pass the module's lake object)."
  type = object({
    bronze_root = string
    warehouse   = string
    # false: the generated DAGs are created paused (is_paused_upon_creation), for dev (O20).
    schedules_enabled = optional(bool, true)
  })
}

variable "pipeline" {
  description = "One pipeline's DAG file (docs/orchestration/design.md O16): its main DAG <source_id>__<name>. name is the table; source_system_name and bronze (standard | custom) are tags; config is the bronze config (JSON) the event carries inline; function_arn is what ingest invokes (null with a custom state_machine_arn, which ingest starts instead, deferred, waiting timeout_min), drain_loop_arn what ingest_loop starts (schedule.loop); db: snapshot_arn the paged-snapshot state machine ingest_snapshot starts (a run with page_size), backfill_arn the windowed-backfill state machine ingest_windows starts (a backfill with windows), both with parallel_config (the bronze config under <source_id>__<name>_parallel) inline (null: no such task); pool is the ingest pool; modes are the mode param's choices and default_mode its default when there is no schedule; schedule null is manual runs only; extra_schedules each render a trigger DAG <source_id>__<name>__<key> starting the main DAG with conf { mode, loop, page_size } (loop when anything loops, page_size when set); silver is the silver task: config the job's --pipeline_config (a custom job's is optional), job_name the Glue job, custom a pipeline's own job (the task passes no sizing: the job's own applies), timeout_min the run's Glue timeout (the task waits that long plus a margin, O17); null is no silver task; silver.table and silver.pool name the table the run writes and its pool when they are another pipeline's (a keys pipeline's target)."
  type = object({
    name               = string
    source_system_name = string
    bronze             = string
    config             = string
    function_arn       = optional(string)
    state_machine_arn  = optional(string)
    timeout_min        = optional(number)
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
      config      = optional(string)
      job_name    = string
      custom      = optional(bool, false)
      timeout_min = number
      # The silver table the run writes (default: the pipeline's name) and the one-slot Airflow pool
      # its task runs in (default silver__<source_id>__<table>): a keys pipeline (S13) names its target's.
      table = optional(string)
      pool  = optional(string)
    }))
  })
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

variable "custom_dag" {
  description = "Path of a custom DAG file (docs/orchestration/design.md O19), validated by the caller: uploaded as <dag_prefix>/<source_id>__<name>.py in place of the YAML, with the spec beside it as <source_id>__<name>.json. Null: the generated YAML."
  type        = string
  default     = null
}

variable "dag_prefix" {
  description = "Key prefix of the DAG YAML: <dag_prefix>/<source_id>__<name>.yaml."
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
