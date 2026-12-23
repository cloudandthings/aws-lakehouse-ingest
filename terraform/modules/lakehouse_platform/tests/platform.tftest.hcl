# Offline: mocked AWS provider, plan only. Two variants of one environment: everything
# created ("create_all") and everything brought in ("bring_all"). Outputs must have the
# same shape either way.

mock_provider "aws" {
  override_during = plan

  mock_data "aws_region" {
    defaults = { region = "eu-west-1" }
  }
  mock_data "aws_caller_identity" {
    defaults = { account_id = "123456789012" }
  }
  mock_data "aws_partition" {
    defaults = { partition = "aws" }
  }
  mock_data "aws_ecr_repository" {
    defaults = { repository_url = "123456789012.dkr.ecr.eu-west-1.amazonaws.com/existing", arn = "arn:aws:ecr:eu-west-1:123456789012:repository/existing" }
  }
  mock_data "aws_iam_policy_document" {
    defaults = { json = "{\"Version\":\"2012-10-17\",\"Statement\":[]}" }
  }
}

override_resource {
  target          = aws_s3_bucket.lake[0]
  override_during = plan
  values          = { id = "test-lake", arn = "arn:aws:s3:::test-lake" }
}

override_resource {
  target          = aws_iam_role.glue["silver"]
  override_during = plan
  values          = { arn = "arn:aws:iam::123456789012:role/test-silver-glue" }
}

override_resource {
  target          = aws_iam_role.glue["maintenance"]
  override_during = plan
  values          = { arn = "arn:aws:iam::123456789012:role/test-iceberg-maintenance" }
}

# Distinct documents, so a test can tell which one an output or a created role carries.
override_data {
  target          = data.aws_iam_policy_document.glue["silver"]
  override_during = plan
  values          = { json = "{\"Version\":\"2012-10-17\",\"Statement\":[{\"Sid\":\"SilverDoc\"}]}" }
}

override_data {
  target          = data.aws_iam_policy_document.glue["maintenance"]
  override_during = plan
  values          = { json = "{\"Version\":\"2012-10-17\",\"Statement\":[{\"Sid\":\"MaintenanceDoc\"}]}" }
}

variables {
  # Roles are off by default; these tests exercise the created-role path.
  create_glue_role = true

  name_prefix        = "test"
  glue_artifacts_dir = "tests/fixtures/silver" # stands in for `mise run silver:package` output
}

run "create_all" {
  command = plan

  assert {
    condition     = aws_s3_bucket.lake[0].bucket == "test-lake"
    error_message = "A created lake bucket is named <name_prefix>-lake."
  }

  assert {
    condition     = { for k, r in aws_ecr_repository.this : k => r.name } == { api = "test-bronze-api", db = "test-bronze-db" }
    error_message = "Created repositories are named <name_prefix>-bronze-api and <name_prefix>-bronze-db."
  }

  assert {
    condition     = output.api_repository_name == "test-bronze-api" && output.db_repository_name == "test-bronze-db"
    error_message = "The created repositories' names are output, for the examples' image digest lookup."
  }

  assert {
    condition     = aws_glue_catalog_database.silver[0].name == "silver" && output.database_name == "silver"
    error_message = "The created Glue database is `silver`: silver.job writes there."
  }

  assert {
    condition     = keys(aws_iam_role.glue) == ["silver"] && aws_iam_role.glue["silver"].name == "test-silver-glue"
    error_message = "One Glue role by default, <name_prefix>-silver-glue."
  }

  assert {
    condition     = output.maintenance_role_arn == output.glue_role_arn
    error_message = "The maintenance job shares the silver role by default."
  }

  assert {
    condition = output.glue_job_defaults == {
      glue_version      = "6.0"
      worker_type       = "G.1X"
      number_of_workers = 2
      command           = "glueetl"
      python_version    = "3"
    }
    error_message = "Glue job defaults for every job: Glue 6.0, G.1X x 2, a Python 3 glueetl job."
  }

  assert {
    condition = output.common_arguments == {
      "--extra-py-files"                   = "s3://test-lake/artifacts/glue/silver_glue.zip"
      "--datalake-formats"                 = "iceberg"
      "--conf"                             = output.spark_conf
      "--warehouse"                        = "s3://test-lake/silver"
      "--enable-continuous-cloudwatch-log" = "true"
      "--job-language"                     = "python"
    }
    error_message = "The arguments every silver-reading job shares: the zip, Iceberg, the warehouse, logging."
  }

  assert {
    condition = output.spark_conf == join(" --conf ", [
      "spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
      "spark.sql.catalog.glue_catalog=org.apache.iceberg.spark.SparkCatalog",
      "spark.sql.catalog.glue_catalog.type=glue",
      "spark.sql.catalog.glue_catalog.io-impl=org.apache.iceberg.aws.s3.S3FileIO",
      "spark.sql.catalog.glue_catalog.warehouse=s3://test-lake/silver",
    ])
    error_message = "Iceberg conf: the extensions and the glue_catalog silver.job expects."
  }

  assert {
    condition = (
      module.silver_job[0].name == "test-silver" &&
      module.silver_job[0].role_arn == "arn:aws:iam::123456789012:role/test-silver-glue" &&
      module.silver_job[0].glue_version == "6.0" &&
      module.silver_job[0].worker_type == "G.1X" &&
      module.silver_job[0].number_of_workers == 2 &&
      module.silver_job[0].timeout == 60 &&
      module.silver_job[0].max_retries == 0 &&
      module.silver_job[0].max_concurrent_runs == 20 &&
      module.silver_job[0].command == {
        name            = "glueetl"
        python_version  = "3"
        script_location = "s3://test-lake/artifacts/glue/silver_job.py"
      } &&
      output.silver_job_name == "test-silver"
    )
    error_message = "The shared silver job: Glue 6.0, G.1X x 2, 60 minutes, no retries, the silver role, the packaged entry script, parallel runs."
  }

  assert {
    condition = module.silver_job[0].default_arguments == tomap({
      "--extra-py-files"                   = "s3://test-lake/artifacts/glue/silver_glue.zip"
      "--datalake-formats"                 = "iceberg"
      "--conf"                             = output.spark_conf
      "--warehouse"                        = "s3://test-lake/silver"
      "--enable-continuous-cloudwatch-log" = "true"
      "--job-language"                     = "python"
      "--bronze_root"                      = "s3://test-lake/bronze"
    })
    error_message = "The silver job gets the shared arguments plus --bronze_root."
  }

  assert {
    condition = (
      module.maintenance_job[0].name == "test-iceberg-maintenance" &&
      module.maintenance_job[0].role_arn == output.maintenance_role_arn &&
      module.maintenance_job[0].glue_version == "6.0" &&
      module.maintenance_job[0].worker_type == "G.1X" &&
      module.maintenance_job[0].number_of_workers == 2 &&
      module.maintenance_job[0].timeout == 240 &&
      module.maintenance_job[0].max_retries == 0 &&
      module.maintenance_job[0].max_concurrent_runs == 2 &&
      module.maintenance_job[0].command == {
        name            = "glueetl"
        python_version  = "3"
        script_location = "s3://test-lake/artifacts/glue/maintenance_job.py"
      } &&
      output.maintenance_job_name == "test-iceberg-maintenance"
    )
    error_message = "The maintenance job: Glue 6.0, G.1X x 2, 240 minutes, no retries, the maintenance role, two runs (silver, gold)."
  }

  assert {
    condition = module.maintenance_job[0].default_arguments == tomap({
      "--extra-py-files"                   = "s3://test-lake/artifacts/glue/silver_glue.zip"
      "--datalake-formats"                 = "iceberg"
      "--conf"                             = output.spark_conf
      "--warehouse"                        = "s3://test-lake/silver"
      "--enable-continuous-cloudwatch-log" = "true"
      "--job-language"                     = "python"
      "--database"                         = "silver"
    })
    error_message = "The maintenance job gets the shared arguments plus --database silver."
  }

  assert {
    condition = { for k, o in aws_s3_object.artifact : k => o.key } == {
      "silver_glue.zip"    = "artifacts/glue/silver_glue.zip"
      "silver_job.py"      = "artifacts/glue/silver_job.py"
      "maintenance_job.py" = "artifacts/glue/maintenance_job.py"
    }
    error_message = "silver:package output is uploaded under artifacts/glue/."
  }

  assert {
    condition     = length(aws_glue_security_configuration.lake) == 0 && module.silver_job[0].security_configuration == null
    error_message = "No security configuration without kms_key_arn."
  }

  assert {
    condition = jsonencode({
      for st in data.aws_iam_policy_document.glue["silver"].statement : st.sid => sort(tolist(st.resources))
      if contains(["ReadBronze", "ReadArtifacts", "ReadWriteSilver"], st.sid)
      }) == jsonencode({
      ReadArtifacts   = ["arn:aws:s3:::test-lake/artifacts/*"]
      ReadBronze      = ["arn:aws:s3:::test-lake/bronze/*"]
      ReadWriteSilver = ["arn:aws:s3:::test-lake/silver/*"]
    })
    error_message = "The silver role reads bronze/ and artifacts/ and writes silver/."
  }

  assert {
    condition     = length([for st in data.aws_iam_policy_document.glue["silver"].statement : st if st.sid == "Kms"]) == 0
    error_message = "No KMS grant without kms_key_arn."
  }

  assert {
    condition = (
      output.bucket == "test-lake" &&
      output.bronze_root == "s3://test-lake/bronze" &&
      output.warehouse == "s3://test-lake/silver" &&
      output.artifacts_root == "s3://test-lake/artifacts"
    )
    error_message = "Prefix roots are s3://<bucket>/<prefix>."
  }

  assert {
    condition = (
      length(aws_s3_bucket_versioning.lake) == 1 &&
      length(aws_s3_bucket_server_side_encryption_configuration.lake) == 1 &&
      one(aws_s3_bucket_server_side_encryption_configuration.lake[0].rule).apply_server_side_encryption_by_default[0].sse_algorithm == "AES256"
    )
    error_message = "A created bucket is versioned and encrypted (SSE-S3 without kms_key_arn)."
  }

  assert {
    condition = {
      for r in aws_s3_bucket_lifecycle_configuration.lake[0].rule : r.filter[0].prefix => {
        transition = [for t in r.transition : { days = t.days, storage_class = t.storage_class }]
        expiration = length(r.expiration)
        abort      = r.abort_incomplete_multipart_upload[0].days_after_initiation
      }
      } == {
      "bronze/"    = { transition = [{ days = 30, storage_class = "INTELLIGENT_TIERING" }], expiration = 1, abort = 7 }
      "silver/"    = { transition = [], expiration = 1, abort = 7 }
      "artifacts/" = { transition = [], expiration = 1, abort = 7 }
    }
    error_message = "Lifecycle per O12: bronze tiers after 30 days, silver gets no transition, nothing expires a current object."
  }

  assert {
    condition = alltrue([
      for r in aws_s3_bucket_lifecycle_configuration.lake[0].rule :
      r.expiration[0].expired_object_delete_marker == true && r.noncurrent_version_expiration[0].noncurrent_days == 30
    ])
    error_message = "Expiration removes only expired delete markers and noncurrent versions (versioning is bucket-wide)."
  }

  assert {
    condition     = output.lifecycle_rules[1] == { id = "silver", prefix = "silver/", transition = null, noncurrent_version_expiration_days = 30, abort_incomplete_multipart_upload_days = 7, expired_object_delete_marker = true }
    error_message = "The required rules are output as data, for an existing bucket's owner to merge."
  }
}

run "bring_all" {
  command = plan

  variables {
    create_bucket                = false
    existing_bucket_name         = "test-lake"
    create_api_repository        = false
    existing_api_repository_name = "shared-bronze-api"
    create_db_repository         = false
    existing_db_repository_name  = "shared-bronze-db"
    create_database              = false
    existing_database_name       = "silver"
    create_glue_role             = false
    existing_glue_role_arn       = "arn:aws:iam::123456789012:role/shared-glue"
  }

  assert {
    condition = (
      length(aws_iam_role.glue) == 0 && length(aws_iam_role_policy.glue) == 0 &&
      output.glue_role_arn == "arn:aws:iam::123456789012:role/shared-glue" &&
      output.maintenance_role_arn == output.glue_role_arn
    )
    error_message = "An existing role is used as is: no role, no policy attached to it."
  }

  assert {
    condition     = length(aws_glue_catalog_database.silver) == 0 && output.database_name == run.create_all.database_name
    error_message = "An existing silver database is used as is."
  }

  assert {
    condition     = length(aws_ecr_repository.this) == 0 && output.api_repository_url != null && output.db_repository_url != null
    error_message = "Existing repositories are looked up, not created; their URLs are output."
  }

  assert {
    condition     = output.api_repository_name == "shared-bronze-api" && output.db_repository_name == "shared-bronze-db"
    error_message = "An existing repository's name is output as given."
  }

  assert {
    condition = (
      length(aws_s3_bucket.lake) == 0 &&
      length(aws_s3_bucket_lifecycle_configuration.lake) == 0 &&
      length(aws_s3_bucket_versioning.lake) == 0 &&
      length(aws_s3_bucket_server_side_encryption_configuration.lake) == 0 &&
      length(aws_s3_bucket_public_access_block.lake) == 0 &&
      length(aws_s3_bucket_ownership_controls.lake) == 0
    )
    error_message = "An existing bucket gets no bucket-level resources (lifecycle, versioning, encryption, access)."
  }

  assert {
    condition = (
      output.bucket == run.create_all.bucket &&
      output.bronze_root == run.create_all.bronze_root &&
      output.warehouse == run.create_all.warehouse &&
      output.artifacts_root == run.create_all.artifacts_root &&
      output.lifecycle_rules == run.create_all.lifecycle_rules
    )
    error_message = "Bucket outputs are the same whether the bucket is created or brought in."
  }

  assert {
    condition = (
      output.silver_job_name == run.create_all.silver_job_name &&
      output.maintenance_job_name == run.create_all.maintenance_job_name &&
      module.silver_job[0].role_arn == output.glue_role_arn
    )
    error_message = "The jobs are created either way, on the brought-in role."
  }
}

run "bucket_both_created_and_existing" {
  command = plan

  variables {
    existing_bucket_name = "other"
  }

  expect_failures = [var.create_bucket]
}

run "bucket_neither_created_nor_existing" {
  command = plan

  variables {
    create_bucket = false
  }

  expect_failures = [var.create_bucket]
}

run "api_repository_both_created_and_existing" {
  command = plan

  variables {
    existing_api_repository_name = "x"
  }

  expect_failures = [var.create_api_repository]
}

run "api_repository_neither_created_nor_existing" {
  command = plan

  variables {
    create_api_repository = false
  }

  expect_failures = [var.create_api_repository]
}

run "db_repository_both_created_and_existing" {
  command = plan

  variables {
    existing_db_repository_name = "x"
  }

  expect_failures = [var.create_db_repository]
}

run "db_repository_neither_created_nor_existing" {
  command = plan

  variables {
    create_db_repository = false
  }

  expect_failures = [var.create_db_repository]
}

run "database_both_created_and_existing" {
  command = plan

  variables {
    existing_database_name = "silver"
  }

  expect_failures = [var.create_database]
}

run "database_neither_created_nor_existing" {
  command = plan

  variables {
    create_database = false
  }

  expect_failures = [var.create_database]
}

run "database_existing_must_be_silver" {
  command = plan

  variables {
    create_database        = false
    existing_database_name = "lake_silver"
  }

  expect_failures = [var.existing_database_name]
}

run "separate_maintenance_role" {
  command = plan

  variables {
    create_maintenance_role = true
  }

  assert {
    condition     = aws_iam_role.glue["maintenance"].name == "test-iceberg-maintenance" && output.maintenance_role_arn != output.glue_role_arn
    error_message = "create_maintenance_role gives the maintenance job its own role."
  }

  assert {
    condition     = jsonencode(sort([for st in data.aws_iam_policy_document.glue["maintenance"].statement : st.sid if startswith(st.sid, "Read")])) == jsonencode(["ReadArtifacts", "ReadWriteSilver"])
    error_message = "The maintenance role does not read bronze."
  }
}

run "existing_maintenance_role" {
  command = plan

  variables {
    existing_maintenance_role_arn = "arn:aws:iam::123456789012:role/maint"
  }

  assert {
    condition     = keys(aws_iam_role.glue) == ["silver"] && output.maintenance_role_arn == "arn:aws:iam::123456789012:role/maint"
    error_message = "An existing maintenance role is used as is."
  }
}

run "kms_key" {
  command = plan

  variables {
    kms_key_arn = "arn:aws:kms:eu-west-1:123456789012:key/k"
  }

  assert {
    condition     = jsonencode([for st in data.aws_iam_policy_document.glue["silver"].statement : sort(tolist(st.actions)) if st.sid == "Kms"]) == jsonencode([["kms:Decrypt", "kms:GenerateDataKey"]])
    error_message = "With kms_key_arn, created roles may use the key."
  }

  assert {
    condition     = one(aws_s3_bucket_server_side_encryption_configuration.lake[0].rule).apply_server_side_encryption_by_default[0].kms_master_key_id == "arn:aws:kms:eu-west-1:123456789012:key/k"
    error_message = "A created bucket is encrypted with the key."
  }

  assert {
    condition = (
      aws_glue_security_configuration.lake[0].name == "test-lake" &&
      one(aws_glue_security_configuration.lake[0].encryption_configuration[0].s3_encryption).s3_encryption_mode == "SSE-KMS" &&
      one(aws_glue_security_configuration.lake[0].encryption_configuration[0].s3_encryption).kms_key_arn == "arn:aws:kms:eu-west-1:123456789012:key/k" &&
      module.silver_job[0].security_configuration == "test-lake" &&
      module.maintenance_job[0].security_configuration == "test-lake"
    )
    error_message = "With kms_key_arn, both jobs run under a security configuration that uses the key."
  }

  assert {
    condition     = output.kms_key_arn == "arn:aws:kms:eu-west-1:123456789012:key/k"
    error_message = "The key is output, for data sources to grant their functions."
  }
}

run "glue_role_both_created_and_existing" {
  command = plan

  variables {
    existing_glue_role_arn = "arn:aws:iam::123456789012:role/x"
  }

  expect_failures = [var.create_glue_role]
}

run "glue_role_neither_created_nor_existing" {
  command = plan

  variables {
    create_glue_role = false
  }

  expect_failures = [var.create_glue_role]
}

run "maintenance_role_both_created_and_existing" {
  command = plan

  variables {
    create_maintenance_role       = true
    existing_maintenance_role_arn = "arn:aws:iam::123456789012:role/x"
  }

  expect_failures = [var.create_maintenance_role]
}

run "jobs_off" {
  command = plan

  variables {
    create_silver_job      = false
    create_maintenance_job = false
    glue_artifacts_dir     = null
  }

  assert {
    condition = (
      length(module.silver_job) == 0 && length(module.maintenance_job) == 0 && length(aws_s3_object.artifact) == 0 &&
      output.silver_job_name == null && output.maintenance_job_name == null
    )
    error_message = "Turned-off jobs create nothing and upload nothing."
  }

  assert {
    condition     = output.maintenance_dag_yaml == null && length(aws_s3_object.maintenance_dag) == 0
    error_message = "No maintenance job, no maintenance DAG."
  }

  assert {
    condition     = output.platform_airflow_policy_json == null
    error_message = "No platform job, no platform Airflow policy."
  }
}

run "maintenance_job_only" {
  command = plan

  variables {
    create_silver_job = false
  }

  assert {
    condition     = length(module.silver_job) == 0 && length(module.maintenance_job) == 1 && keys(aws_s3_object.artifact) == ["maintenance_job.py", "silver_glue.zip"]
    error_message = "Only the artifacts of the jobs that are on are uploaded."
  }

  assert {
    condition = [for s in jsondecode(output.platform_airflow_policy_json).Statement : [s.Sid, s.Resource]] == [
      ["RunMaintenance", ["arn:aws:glue:eu-west-1:123456789012:job/test-iceberg-maintenance"]],
    ]
    error_message = "Without the shared silver job, the policy covers the maintenance job only."
  }
}

run "silver_job_only" {
  command = plan

  variables {
    create_maintenance_job = false
  }

  assert {
    condition = [for s in jsondecode(output.platform_airflow_policy_json).Statement : [s.Sid, s.Resource]] == [
      ["RunSilver", ["arn:aws:glue:eu-west-1:123456789012:job/test-silver"]],
    ]
    error_message = "Without the maintenance job, the policy covers the shared silver job only."
  }
}

# --- What the Airflow role may do on the platform's jobs ------------------------------

run "platform_airflow_policy" {
  command = plan

  assert {
    condition = [for s in jsondecode(output.platform_airflow_policy_json).Statement : [s.Sid, s.Resource]] == [
      ["RunSilver", ["arn:aws:glue:eu-west-1:123456789012:job/test-silver"]],
      ["RunMaintenance", ["arn:aws:glue:eu-west-1:123456789012:job/test-iceberg-maintenance"]],
    ]
    error_message = "One statement per platform job: the shared silver job (every standard silver task) and the maintenance job."
  }

  assert {
    condition = alltrue([for s in jsondecode(output.platform_airflow_policy_json).Statement : s.Effect == "Allow" && toset(s.Action) == toset([
      "glue:StartJobRun", "glue:GetJobRun", "glue:GetJobRuns", "glue:GetJob", "glue:BatchStopJobRun",
    ])])
    error_message = "GlueJobOperator's actions: start, wait, re-attach on retry, describe, stop on kill."
  }
}

run "jobs_need_artifacts" {
  command = plan

  variables {
    glue_artifacts_dir = null
  }

  expect_failures = [var.glue_artifacts_dir]
}

# --- The weekly maintenance DAG (docs/orchestration/design.md O8, O11) ----------------

run "maintenance_dag" {
  command = plan

  variables {
    dag_bucket = "airflow-dags"
  }

  assert {
    condition     = keys(yamldecode(output.maintenance_dag_yaml)) == ["iceberg_maintenance"] && output.maintenance_dag_id == "iceberg_maintenance"
    error_message = "One DAG, iceberg_maintenance (no \"__\": it can never be a pipeline's <source_id>__<group>)."
  }

  assert {
    condition     = yamldecode(output.maintenance_dag_yaml).iceberg_maintenance.schedule == "0 3 * * 0"
    error_message = "Weekly by default."
  }

  assert {
    condition = [for t in yamldecode(output.maintenance_dag_yaml).iceberg_maintenance.tasks : [t.task_id, t.operator, t.job_name, t.script_args["--database"]]] == [
      ["iceberg_maintenance", "airflow.providers.amazon.aws.operators.glue.GlueJobOperator", "test-iceberg-maintenance", "silver"],
    ]
    error_message = "One Glue task runs the maintenance job on the silver database."
  }

  assert {
    condition = (
      yamldecode(output.maintenance_dag_yaml).iceberg_maintenance.tasks[0].durable == true
      && yamldecode(output.maintenance_dag_yaml).iceberg_maintenance.tasks[0].resume_glue_job_on_retry == true
      && yamldecode(output.maintenance_dag_yaml).iceberg_maintenance.tasks[0].waiter_delay == 60
      && yamldecode(output.maintenance_dag_yaml).iceberg_maintenance.tasks[0].waiter_max_attempts == 255
      && !contains(keys(yamldecode(output.maintenance_dag_yaml).iceberg_maintenance.tasks[0]), "stop_job_run_on_kill")
      && module.maintenance_job[0].timeout == 240
    )
    error_message = "The task waits the job's 240-minute timeout plus 15 one-minute polls and reattaches to its run on a retry (durable, and resume_glue_job_on_retry below Airflow 3.3; no stop_job_run_on_kill): a retry never starts a second run (O17)."
  }

  assert {
    condition     = yamldecode(output.maintenance_dag_yaml) == yamldecode(file("../../../tests/fixtures/dags/iceberg_maintenance.yaml"))
    error_message = "The maintenance DAG renders the file the DagBag tests load."
  }

  assert {
    condition     = aws_s3_object.maintenance_dag[0].bucket == "airflow-dags" && aws_s3_object.maintenance_dag[0].key == "dags/iceberg_maintenance.yaml"
    error_message = "The YAML is written next to the pipelines' DAGs."
  }

}

run "scaffolding_upload" {
  command = plan

  variables {
    dag_bucket = "airflow-dags"
    dag_prefix = "teams/lake/dags/"
  }

  assert {
    condition = (
      { for k, o in aws_s3_object.scaffolding : o.key => o.bucket }
      == { "teams/lake/dags/lake_dags.py" = "airflow-dags", "teams/lake/dags/lake_airflow.py" = "airflow-dags", "teams/lake/dags/defaults.yml" = "airflow-dags" }
    )
    error_message = "The three scaffolding files are uploaded under dag_prefix (a trailing slash does not double)."
  }

  assert {
    condition     = aws_s3_object.scaffolding["lake_dags.py"].source_hash == filemd5("../../../src/orchestration/lake_dags.py")
    error_message = "A release changes the objects: each is hashed from src/orchestration/."
  }
}

run "scaffolding_not_uploaded_without_dag_bucket" {
  command = plan

  assert {
    condition     = length(aws_s3_object.scaffolding) == 0
    error_message = "Without dag_bucket nothing is uploaded."
  }
}

run "maintenance_dag_schedule" {
  command = plan

  variables {
    maintenance_schedule = "0 1 * * 6"
  }

  assert {
    condition     = yamldecode(output.maintenance_dag_yaml).iceberg_maintenance.schedule == "0 1 * * 6" && length(aws_s3_object.maintenance_dag) == 0
    error_message = "The schedule is a variable; without dag_bucket the YAML is output only."
  }
}

run "maintenance_dag_off" {
  command = plan

  variables {
    create_maintenance_dag = false
  }

  assert {
    condition     = output.maintenance_dag_yaml == null && length(module.maintenance_job) == 1
    error_message = "The DAG can be turned off on its own; the job stays."
  }
}

# --- Policy outputs: the IAM repo attaches what a created role would get ---------------------

run "policy_outputs_are_the_created_roles_documents" {
  command = plan

  variables {
    create_maintenance_role = true
  }

  assert {
    condition     = output.glue_role_policy_json == aws_iam_role_policy.glue["silver"].policy && strcontains(output.glue_role_policy_json, "SilverDoc")
    error_message = "glue_role_policy_json is the policy attached to the created silver role."
  }

  assert {
    condition     = output.maintenance_role_policy_json == aws_iam_role_policy.glue["maintenance"].policy && strcontains(output.maintenance_role_policy_json, "MaintenanceDoc")
    error_message = "maintenance_role_policy_json is the policy attached to the created maintenance role."
  }

  assert {
    condition     = output.glue_role_trust_principal == "glue.amazonaws.com" && output.maintenance_role_trust_principal == "glue.amazonaws.com"
    error_message = "Both Glue roles are trusted by the Glue service principal."
  }
}

run "policy_outputs_with_roles_brought_in" {
  command = plan

  variables {
    create_glue_role       = false
    existing_glue_role_arn = "arn:aws:iam::123456789012:role/shared-glue"
  }

  assert {
    condition     = length(aws_iam_role_policy.glue) == 0 && strcontains(output.glue_role_policy_json, "SilverDoc") && strcontains(output.maintenance_role_policy_json, "MaintenanceDoc")
    error_message = "With roles brought in nothing is attached, and the policy outputs are what the IAM repo attaches to them."
  }
}
