output "bronze_config" {
  description = "The rendered bronze config (JSON) of a standard pipeline, as its DAG sends it inline in the event's config: secret references unresolved. Validate before apply. Null for custom ingestion (its event's config is bronze.custom.config, as given)."
  value       = local.bronze_config == null ? null : jsonencode(local.bronze_config)
}

output "parallel_bronze_config" {
  description = "kind db: the bronze config (JSON) under the dlt pipeline name <source_id>__<name>_parallel, as the DAG sends it to the paged-snapshot and windowed-backfill state machines (null for api). Validate before apply."
  value       = local.parallel_bronze_config == null ? null : jsonencode(local.parallel_bronze_config)
}

output "silver_config" {
  description = "The rendered silver config (JSON), as the Glue job gets it base64 in --pipeline_config (null without silver). Validate before apply."
  value       = local.silver_config == null ? null : jsonencode(local.silver_config)
}

output "schedule" {
  description = "The main DAG's schedule, defaults filled in (null: manual runs only)."
  value       = local.schedule
}

output "extra_schedules" {
  description = "The extra schedules, defaults filled in: each is a trigger DAG <source_id>__<name>__<key>."
  value       = local.extra_schedules
}

output "dag_bucket" {
  description = "Bucket of the pipeline's DAG file (null: output only), the data source's unless overridden."
  value       = local.dag_bucket
}

output "dag_prefix" {
  description = "Key prefix of the pipeline's DAG file, the data source's unless overridden."
  value       = local.dag_prefix
}

output "airflow" {
  description = "The pipeline's DAG settings: the data source's, with the pipeline's overrides; tags merged."
  value       = local.airflow
}

output "tags" {
  description = "The pipeline's tags: the data source's, with the pipeline's merged over them."
  value       = local.tags
}

output "dag_ids" {
  description = "The pipeline's DAG ids: its main DAG <source_id>__<name>."
  value       = module.dags.dag_ids
}

output "dag_yaml" {
  description = "The pipeline's DAG file (dag-factory YAML), as written to dag_key; null with dag.custom. Validate before apply (tf:configs loads it into a DagBag)."
  value       = module.dags.dag_yaml
}

output "dag_key" {
  description = "S3 key of the pipeline's DAG file in dag_bucket: <dag_prefix>/<source_id>__<name>.yaml, or .py with dag.custom (written only with a dag_bucket; destroying the pipeline deletes it)."
  value       = module.dags.dag_key
}

output "dag_s3_uri" {
  description = "Where the DAG file was written (null without a dag_bucket)."
  value       = module.dags.dag_s3_uri
}

output "dag_custom" {
  description = "The custom DAG file's content, as uploaded to dag_key (null without dag.custom). tf:configs loads it, with dag_spec, into a DagBag."
  value       = local.custom_dag == null ? null : file(local.custom_dag)
}

output "dag_spec" {
  description = "The pipeline's spec (JSON, docs/orchestration/design.md O19): its main DAG's settings and params, its tasks (as dag-factory task entries: the ingest event and targets, the route, the silver job and its arguments, the waits), its ingest and silver pools and its asset. The generated YAML is built from it; with dag.custom it is written beside the DAG file for lake_airflow.pipeline_tasks."
  value       = module.dags.spec_json
}

output "dag_spec_key" {
  description = "S3 key of the spec beside a custom DAG: <dag_prefix>/<source_id>__<name>.json (null without dag.custom)."
  value       = module.dags.spec_key
}

output "dag_spec_s3_uri" {
  description = "Where the spec was written (null without dag.custom or a dag_bucket)."
  value       = module.dags.spec_s3_uri
}

output "silver_table" {
  description = "The silver table, silver.<source_id>__<name> (null without silver; a keys pipeline's is its target's, the table it tombstones); its main DAG's silver task emits it as an Airflow Asset of the same name."
  value       = local.silver_config == null && local.custom_silver == null ? null : "silver.${local.source_id}__${local.silver_table_name}"
}

output "silver_pool" {
  description = "The Airflow pool the pipeline's silver task runs in (null without silver, and for a keys pipeline, whose task runs in its target's pool): name silver__<source_id>__<name>, slots 1 (one writer per silver table, docs/silver/design.md S13), include_deferred (true: a deferred Glue wait holds its slot), description. Create it in Airflow with these settings."
  value = local.keys_target != null || (local.silver_config == null && local.custom_silver == null) ? null : {
    name             = local.silver_pool_name
    slots            = 1
    include_deferred = true
    description      = "Silver writes of ${local.source_id}__${var.name}: one at a time."
  }
}

output "silver_job" {
  description = "The pipeline's custom silver Glue job (null unless silver.custom): name, arn, role_arn, script_location, default_arguments, max_retries, max_concurrent_runs, glue_version, worker_type, number_of_workers, timeout (minutes) and connections."
  value = one([for j in module.custom_silver_job : {
    name                = j.name
    arn                 = j.arn
    role_arn            = j.role_arn
    script_location     = j.command.script_location
    default_arguments   = j.default_arguments
    max_retries         = j.max_retries
    max_concurrent_runs = j.max_concurrent_runs
    glue_version        = j.glue_version
    worker_type         = j.worker_type
    number_of_workers   = j.number_of_workers
    timeout             = j.timeout
    connections         = tolist(j.connections)
  }])
}

output "airflow_policy_json" {
  description = "IAM policy (JSON) for the Airflow role, which lives outside this repo, for what is the pipeline's own: with bronze.custom, lambda:InvokeFunction on its function (and, with a looping schedule, starting and watching the data source's drain loop); with silver.custom, the Glue job-run actions on its job. Null when it has neither (the data source's policy covers the rest)."
  value       = local.custom_silver == null && local.custom_ingest == null ? null : module.dags.airflow_policy_json
}

output "keys_target" {
  description = "What a keys pipeline (another pipeline's keys_of = module.<this>) derives from this one (docs/silver/design.md S13): name, data_source, bronze (the standard table entry, null for custom ingestion), silver_config (the rendered config, null without the shared silver job), custom_silver (true with silver.custom), silver_table and silver_pool."
  value = {
    name          = var.name
    data_source   = local.ds
    bronze        = local.bronze_standard
    silver_config = local.silver_config
    custom_silver = local.custom_silver != null
    silver_table  = local.silver_config == null && local.custom_silver == null ? null : "silver.${local.source_id}__${local.silver_table_name}"
    silver_pool   = local.silver_config == null && local.custom_silver == null ? null : local.silver_pool_name
  }
}

output "custom_ingest_role_policy_json" {
  description = "IAM policy (JSON) for bronze.custom.package.role_arn, which lives outside this repo and has nothing attached by this repo: logs of the function, and listing and writing the pipeline's bronze table folder, its _dlt_loads entries and its _manifests. Add the grants your code needs besides (secrets, a KMS key). Null unless bronze.custom is a package."
  value       = local.custom_ingest_role_policy == null ? null : jsonencode(local.custom_ingest_role_policy)
}

output "custom_ingest_function" {
  description = "The function deployed from bronze.custom.package: name, arn, log_group_name (null unless a package)."
  value = one([for f in module.custom_function : {
    name           = f.function_name
    arn            = f.function_arn
    log_group_name = f.log_group_name
  }])
}

output "custom_ingest_drain_loop_policy_json" {
  description = "IAM policy (JSON): lambda:InvokeFunction on the custom ingestion function, for the data source's state machine role, which the drain loop runs under. Output whether or not that role was created (a created one has it attached already; one brought in, existing_state_machine_role_arn, needs it added by the IAM repo). Null unless a schedule loops (bronze.custom with loop = true, on the pipeline's schedule or an extra one)."
  value       = local.custom_ingest_drain_loop_policy
}
