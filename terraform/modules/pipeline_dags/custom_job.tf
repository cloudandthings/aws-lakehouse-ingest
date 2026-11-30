# A pipeline whose silver needs more than config gets its own Glue job (silver S1). It receives
# the shared job's arguments and silver_glue.zip, so it can reuse the reader, the SCD2 merge and
# the quarantine writer.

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

resource "aws_glue_job" "custom" {
  count = var.custom_job == null ? 0 : 1

  name                   = local.custom_job_name
  description            = "Custom silver for ${var.source_id}: ${join(", ", local.custom_tables)}."
  role_arn               = coalesce(var.custom_job.role_arn, var.lake.glue_role_arn)
  glue_version           = "6.0"
  worker_type            = "G.1X" # each run sizes itself through run_job_kwargs
  number_of_workers      = 2
  timeout                = 60
  max_retries            = var.custom_job.max_retries
  security_configuration = var.lake.glue_security_configuration

  command {
    name            = "glueetl"
    python_version  = "3"
    script_location = "s3://${var.lake.bucket}/${local.custom_script_key}"
  }

  default_arguments = merge({
    "--extra-py-files"                   = var.lake.silver_glue_zip
    "--datalake-formats"                 = "iceberg"
    "--conf"                             = var.lake.spark_conf
    "--warehouse"                        = var.lake.warehouse
    "--bronze_root"                      = var.lake.bronze_root
    "--enable-continuous-cloudwatch-log" = "true"
    "--job-language"                     = "python"
  }, var.custom_job.arguments)

  execution_property {
    max_concurrent_runs = max(length(local.custom_tables), 1) * 2
  }

  tags = var.tags

  depends_on = [aws_s3_object.custom_script]
}
