# A pipeline whose silver needs more than config gets its own Glue job (silver S1), built like
# the shared one (_internal/glue_job): the lake's common_arguments (silver_glue.zip included, so
# it can reuse the reader, the SCD2 merge and the quarantine writer) plus --bronze_root and
# custom_job.arguments.

locals {
  # "s3://<bucket>/<artifacts_prefix>" -> "<artifacts_prefix>"
  artifacts_prefix  = trimprefix(var.lake.artifacts_root, "s3://${var.lake.bucket}/")
  custom_script_key = var.custom_job == null ? null : "${local.artifacts_prefix}/glue/pipelines/${var.source_id}/${basename(var.custom_job.script)}"
  custom_tables     = [for t, s in var.silver : t if try(s.custom, false)]
}

resource "aws_s3_object" "custom_script" {
  count = var.custom_job == null ? 0 : 1

  bucket       = var.lake.bucket
  key          = local.custom_script_key
  source       = var.custom_job.script
  source_hash  = filemd5(var.custom_job.script)
  content_type = "text/x-python"
  tags         = var.tags
}

module "custom_job" {
  count  = var.custom_job == null ? 0 : 1
  source = "../_internal/glue_job"

  lake            = var.lake
  name            = local.custom_job_name
  description     = "Custom silver for ${var.source_id}: ${join(", ", local.custom_tables)}."
  role_arn        = coalesce(var.custom_job.role_arn, var.lake.glue_role_arn)
  script_location = "s3://${var.lake.bucket}/${local.custom_script_key}"
  arguments       = merge({ "--bronze_root" = var.lake.bronze_root }, var.custom_job.arguments)
  timeout         = 60
  max_retries     = var.custom_job.max_retries

  max_concurrent_runs = max(length(local.custom_tables), 1) * 2
  tags                = var.tags

  depends_on = [aws_s3_object.custom_script]
}
