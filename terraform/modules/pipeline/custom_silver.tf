# A custom silver (docs/silver/design.md S1, spec 9): the pipeline's own Glue job, built like the
# shared one (_internal/glue_job): the lake's common_arguments (silver_glue.zip included, so the
# script can reuse the reader, the SCD2 merge and the quarantine writer) plus --bronze_root and
# silver.custom.arguments.

locals {
  custom_silver = try(var.silver.custom, null)

  # "s3://<bucket>/<artifacts_prefix>" -> "<artifacts_prefix>"
  artifacts_prefix = trimprefix(var.data_source.lake.artifacts_root, "s3://${var.data_source.lake.bucket}/")

  custom_silver_job_name = local.custom_silver == null ? null : "silver-${replace(local.source_id, "_", "-")}-${replace(var.name, "_", "-")}"
  custom_silver_key      = local.custom_silver == null ? null : "${local.artifacts_prefix}/glue/pipelines/${local.source_id}/${var.name}/${basename(local.custom_silver.script)}"

  # The script's own configuration, as the shared job gets its silver config: base64 JSON.
  custom_silver_config = try(local.custom_silver.config, null) == null ? null : jsonencode(local.custom_silver.config)

  # The job's timeout, which its DAG task waits for (plus a margin, O17): custom.timeout_min, else
  # the shared job's default (silver_default_timeout_min, main.tf).
  custom_silver_timeout_min = try(local.custom_silver.timeout_min, null) == null ? local.silver_default_timeout_min : local.custom_silver.timeout_min

  # A custom --extra-py-files follows silver_glue.zip (the lake's), never replaces it.
  custom_silver_arguments = merge(
    try(local.custom_silver.arguments, {}),
    contains(keys(try(local.custom_silver.arguments, {})), "--extra-py-files") ? {
      "--extra-py-files" = "${var.data_source.lake.common_arguments["--extra-py-files"]},${local.custom_silver.arguments["--extra-py-files"]}"
    } : {},
  )
}

resource "aws_s3_object" "custom_silver_script" {
  count = local.custom_silver == null ? 0 : 1

  bucket       = var.data_source.lake.bucket
  key          = local.custom_silver_key
  source       = local.custom_silver.script
  source_hash  = filemd5(local.custom_silver.script)
  content_type = "text/x-python"
  tags         = local.tags
}

module "custom_silver_job" {
  count  = local.custom_silver == null ? 0 : 1
  source = "../_internal/glue_job"

  lake            = var.data_source.lake
  name            = local.custom_silver_job_name
  description     = "Custom silver for ${local.source_id}.${var.name}."
  role_arn        = coalesce(try(local.custom_silver.role_arn, null), var.data_source.lake.glue_role_arn)
  script_location = "s3://${var.data_source.lake.bucket}/${local.custom_silver_key}"
  arguments = merge(
    { "--bronze_root" = var.data_source.lake.bronze_root },
    local.custom_silver_arguments,
    local.custom_silver_config == null ? {} : { "--pipeline_config" = base64encode(local.custom_silver_config) },
  )
  timeout = local.custom_silver_timeout_min

  glue_version      = try(local.custom_silver.glue_version, null)
  worker_type       = try(local.custom_silver.worker_type, null)
  number_of_workers = try(local.custom_silver.number_of_workers, null)
  connections       = try(local.custom_silver.connections, [])
  max_retries       = try(local.custom_silver.max_retries, 0)

  # A run and a re-run (a retry or a backfill that overlaps the schedule).
  max_concurrent_runs = coalesce(try(local.custom_silver.max_concurrency, null), 2)
  tags                = local.tags

  depends_on = [aws_s3_object.custom_silver_script]
}
