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
  description = "Rendered DAG YAML per source (also written to dag_bucket)."
  value       = { core_banking = module.core_banking.dag_yaml }
}

output "pools" {
  description = "Airflow pools to create, 1 slot each."
  value       = [module.core_banking.pool]
}

output "airflow_policy_json" {
  description = "Policy per source for the Airflow role."
  value       = { core_banking = module.core_banking.airflow_policy_json }
}

output "backfill_state_machine_arn" {
  description = "Start a windowed backfill here."
  value       = module.core_banking.backfill_state_machine_arn
}
