# A source's silver (docs/orchestration/design.md O8): each table's silver config, the Glue job
# that runs it, and the pipeline's custom job when it has one (silver S1).

locals {
  pipeline_configs = {
    for t, s in var.tables : t => jsonencode(merge(s.config, {
      source_id = var.source_id
      table     = t
      kind      = var.kind
    }))
  }

  custom_job_name = var.custom_job == null ? null : coalesce(var.custom_job.name, "silver-${replace(var.source_id, "_", "-")}")
  job_names       = { for t, s in var.tables : t => try(s.custom, false) ? local.custom_job_name : var.lake.silver_job_name }
}
