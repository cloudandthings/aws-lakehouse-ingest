# Glue: the silver database, and the shared silver and iceberg_maintenance jobs.

locals {
  # Fixed by silver.job (DATABASE): one database `silver`, tables <source_id>__<table>.
  database_name = var.create_database ? aws_glue_catalog_database.silver[0].name : var.existing_database_name
}

# Terraform owns the database only; the silver job creates and evolves its tables. No
# location_uri: tables land under the job's --warehouse.
resource "aws_glue_catalog_database" "silver" {
  count = var.create_database ? 1 : 0

  name        = "silver"
  description = "Silver Iceberg tables <source_id>__<table>, written by the silver Glue job."
  tags        = var.tags
}

# --- Jobs (create only: they run this repo's code) -----------------------------------

locals {
  artifacts_root = "s3://${local.bucket}/${var.artifacts_prefix}"
  bronze_root    = "s3://${local.bucket}/${var.bronze_prefix}"
  warehouse      = "s3://${local.bucket}/${var.silver_prefix}"

  # `mise run silver:package` output, uploaded under artifacts/glue/ for the jobs that are on.
  artifacts = merge(
    var.create_silver_job || var.create_maintenance_job ? { "silver_glue.zip" = "application/zip" } : {},
    var.create_silver_job ? { "silver_job.py" = "text/x-python" } : {},
    var.create_maintenance_job ? { "maintenance_job.py" = "text/x-python" } : {},
  )
  artifact_uri = { for f in ["silver_glue.zip", "silver_job.py", "maintenance_job.py"] : f => "${local.artifacts_root}/glue/${f}" }

  # Glue takes one --conf argument; further settings chain as " --conf k=v". Defines the
  # catalog silver.job expects (glue_catalog, Glue Data Catalog, S3FileIO).
  spark_conf = join(" --conf ", [
    "spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
    "spark.sql.catalog.glue_catalog=org.apache.iceberg.spark.SparkCatalog",
    "spark.sql.catalog.glue_catalog.type=glue",
    "spark.sql.catalog.glue_catalog.io-impl=org.apache.iceberg.aws.s3.S3FileIO",
    "spark.sql.catalog.glue_catalog.warehouse=${local.warehouse}",
  ])

  common_arguments = {
    "--extra-py-files"                   = local.artifact_uri["silver_glue.zip"]
    "--datalake-formats"                 = "iceberg"
    "--conf"                             = local.spark_conf
    "--warehouse"                        = local.warehouse
    "--enable-continuous-cloudwatch-log" = "true"
    "--job-language"                     = "python"
  }

  security_configuration = var.kms_key_arn == null ? null : aws_glue_security_configuration.lake[0].name
}

resource "aws_s3_object" "artifact" {
  for_each = local.artifacts

  bucket       = local.bucket
  key          = "${var.artifacts_prefix}/glue/${each.key}"
  source       = "${var.glue_artifacts_dir}/${each.key}"
  source_hash  = filemd5("${var.glue_artifacts_dir}/${each.key}")
  content_type = each.value
  tags         = var.tags
}

resource "aws_glue_security_configuration" "lake" {
  count = var.kms_key_arn == null ? 0 : 1

  name = "${var.name_prefix}-lake"

  encryption_configuration {
    s3_encryption {
      s3_encryption_mode = "SSE-KMS"
      kms_key_arn        = var.kms_key_arn
    }
    cloudwatch_encryption {
      cloudwatch_encryption_mode = "DISABLED"
    }
    job_bookmarks_encryption {
      job_bookmarks_encryption_mode = "DISABLED"
    }
  }
}

# Every job built from this lake (the two below, pipelines' custom silver jobs) goes through
# _internal/glue_job, which takes these defaults and common_arguments from the lake object.
locals {
  glue_job_defaults = {
    glue_version      = "6.0"
    worker_type       = "G.1X" # each run sizes itself through run_job_kwargs
    number_of_workers = 2
    command           = "glueetl"
    python_version    = "3"
  }

  # What module "..._job" gets as `lake`: the same attributes as this module's outputs.
  glue_job_lake = {
    common_arguments            = local.common_arguments
    glue_job_defaults           = local.glue_job_defaults
    glue_security_configuration = local.security_configuration
  }
}

# One job for every config-driven silver table. A run's --pipeline_config, --mode and
# --partition_date come from the DAG, sizing from run_job_kwargs (docs/silver/configuration.md).
module "silver_job" {
  count  = var.create_silver_job ? 1 : 0
  source = "../_internal/glue_job"

  lake            = local.glue_job_lake
  name            = "${var.name_prefix}-silver"
  description     = "Config-driven silver: one bronze {table, mode, partition_date} into one Iceberg table."
  role_arn        = local.glue_role_arn
  script_location = local.artifact_uri["silver_job.py"]
  arguments       = { "--bronze_root" = local.bronze_root }
  timeout         = 60
  max_retries     = 0 # Airflow retries

  max_concurrent_runs = var.silver_job_max_concurrent_runs
  tags                = var.tags

  depends_on = [aws_s3_object.artifact]
}

# iceberg_maintenance (docs/silver/maintenance.md), weekly for `silver`. Gold (another repo)
# can run it with --database gold.
module "maintenance_job" {
  count  = var.create_maintenance_job ? 1 : 0
  source = "../_internal/glue_job"

  lake            = local.glue_job_lake
  name            = "${var.name_prefix}-iceberg-maintenance"
  description     = "Iceberg maintenance: compaction, snapshot expiry, orphan files, quarantine retention."
  role_arn        = local.maintenance_role_arn
  script_location = local.artifact_uri["maintenance_job.py"]
  arguments       = { "--database" = local.database_name }
  timeout         = local.maintenance_timeout_min
  max_retries     = 0

  max_concurrent_runs = 2 # silver, plus another database's run (gold)
  tags                = var.tags

  depends_on = [aws_s3_object.artifact]
}
