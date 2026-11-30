output "db_repository_url" {
  description = "Push the db_bronze image here (see terraform/README.md)."
  value       = module.platform.db_repository_url
}

output "bronze_root" {
  description = "Bronze root in the lake bucket (every source's bucket_url)."
  value       = module.platform.bronze_root
}

output "function_security_group_ids" {
  description = "Allow these in the database's ingress."
  value = {
    core_banking          = module.core_banking.security_group_id
    core_banking_parallel = module.core_banking.parallel_security_group_id
  }
}

output "configs" {
  description = "Rendered bronze config per function, as each receives it in CONFIG_JSON."
  value = {
    core_banking          = module.core_banking.config_json
    core_banking_parallel = module.core_banking.parallel_config_json
  }
}

output "silver_configs" {
  description = "Rendered silver configs per source and table."
  value       = { core_banking = module.core_banking.silver_configs }
}

output "dags" {
  description = "Rendered DAG YAML per source and the platform's maintenance DAG (also written to dag_bucket)."
  value       = { core_banking = module.core_banking.dag_yaml, iceberg_maintenance = module.platform.maintenance_dag_yaml }
}

output "pools" {
  description = "Airflow pools to create, 1 slot each."
  value       = [module.core_banking.pool]
}

output "airflow_policy_json" {
  description = "Policy per source, and for the maintenance DAG, for the Airflow role."
  value       = { core_banking = module.core_banking.airflow_policy_json, iceberg_maintenance = module.platform.maintenance_airflow_policy_json }
}

output "backfill_state_machine_arn" {
  description = "The windowed-backfill state machine core_banking__manual starts (mode=backfill with windows); also startable by hand."
  value       = module.core_banking.backfill_state_machine_arn
}
