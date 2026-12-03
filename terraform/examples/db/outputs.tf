# STEP 3 — what to look at after `terraform plan`, before anything is applied, and what to
# hand to the people who run Airflow and the database.
#
# configs, silver_configs and dags are exactly what the runtimes will receive.
# `mise run tf:configs` validates them with the Python code (config.py) and loads the DAGs
# into Airflow, offline.

output "configs" {
  description = "Rendered bronze config per function, as it receives it in CONFIG_JSON (the parallel function's has its own pipeline_name)."
  value = {
    inventory          = module.inventory.config_json
    inventory_parallel = module.inventory.parallel_config_json
  }
}

output "silver_configs" {
  description = "Rendered silver config per source and table (what the Glue job gets in --pipeline_config)."
  value       = { inventory = module.inventory.silver_configs }
}

output "dags" {
  description = "Rendered dag-factory YAML per source, plus the platform's maintenance DAG (also written to dag_bucket)."
  value       = { inventory = module.inventory.dag_yaml, iceberg_maintenance = module.platform.maintenance_dag_yaml }
}

output "db_repository_url" {
  description = "Push the bronze_db image (linux/amd64) here (terraform/README.md)."
  value       = module.platform.db_repository_url
}

output "functions" {
  description = "Function names: the main one and the parallel one (paged snapshots, windowed backfills)."
  value       = { inventory = module.inventory.function_name, inventory_parallel = module.inventory.parallel_function_name }
}

output "backfill_state_machine_arn" {
  description = "The windowed-backfill state machine; the manual DAG starts it for mode=backfill with windows."
  value       = module.inventory.backfill_state_machine_arn
}

output "function_security_group_ids" {
  description = "Allow these in the database's ingress: the main and the parallel function's security groups."
  value       = { inventory = module.inventory.security_group_id, inventory_parallel = module.inventory.parallel_security_group_id }
}

output "pools" {
  description = "Airflow pools to create, 1 slot each: a source's silver tasks run one at a time."
  value       = [module.inventory.pool]
}

output "airflow_policy_json" {
  description = "IAM policy per source (and the maintenance DAG) to attach to the Airflow role, which lives outside this repo."
  value       = { inventory = module.inventory.airflow_policy_json, iceberg_maintenance = module.platform.maintenance_airflow_policy_json }
}
