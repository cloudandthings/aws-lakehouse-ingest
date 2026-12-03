# STEP 3 — what to look at after `terraform plan`, before anything is applied, and what to
# hand to the people who run Airflow.
#
# configs, silver_configs and dags are exactly what the runtimes will receive.
# `mise run tf:configs` validates them with the Python code (config.py) and loads the DAGs
# into Airflow, offline.

output "configs" {
  description = "Rendered bronze config per function, as it receives it in CONFIG_JSON."
  value       = { shopfront = module.shopfront.config_json }
}

output "silver_configs" {
  description = "Rendered silver config per source and table (what the Glue job gets in --pipeline_config)."
  value       = { shopfront = module.shopfront.silver_configs }
}

output "silver_jobs" {
  description = "The Glue job each silver table runs on: the shared one, or the source's custom job."
  value       = { shopfront = module.shopfront.silver_jobs }
}

output "dags" {
  description = "Rendered dag-factory YAML per source, plus the platform's maintenance DAG (also written to dag_bucket)."
  value       = { shopfront = module.shopfront.dag_yaml, iceberg_maintenance = module.platform.maintenance_dag_yaml }
}

output "api_repository_url" {
  description = "Push the bronze_api image here (terraform/README.md)."
  value       = module.platform.api_repository_url
}

output "functions" {
  description = "Function name per source."
  value       = { shopfront = module.shopfront.function_name }
}

output "pools" {
  description = "Airflow pools to create, 1 slot each: a source's silver tasks run one at a time."
  value       = [module.shopfront.pool]
}

output "airflow_policy_json" {
  description = "IAM policy per source (and the maintenance DAG) to attach to the Airflow role, which lives outside this repo."
  value       = { shopfront = module.shopfront.airflow_policy_json, iceberg_maintenance = module.platform.maintenance_airflow_policy_json }
}
