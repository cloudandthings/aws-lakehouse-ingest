# STEP 4 — what to look at after `terraform plan`, before anything is applied, and what to
# hand to the people who run Airflow and the database.
#
# configs, silver_configs and dags are exactly what the runtimes will receive.
# `mise run tf:configs` validates them with the Python code (config.py) and loads the DAGs
# into Airflow, offline.

output "configs" {
  description = "Rendered bronze config per function, as it receives it in CONFIG_JSON."
  value = {
    shopfront = module.shopfront.config_json
    inventory = module.inventory.config_json
  }
}

output "silver_configs" {
  description = "Rendered silver config per source and table (what the Glue job gets in --pipeline_config)."
  value = {
    shopfront = module.shopfront.silver_configs
    inventory = module.inventory.silver_configs
  }
}

output "dags" {
  description = "Rendered dag-factory YAML per source, plus the platform's maintenance DAG (also written to dag_bucket)."
  value = {
    shopfront           = module.shopfront.dag_yaml
    inventory           = module.inventory.dag_yaml
    iceberg_maintenance = module.platform.maintenance_dag_yaml
  }
}

output "api_repository_url" {
  description = "Push the bronze_api image here (README.md step 5)."
  value       = module.platform.api_repository_url
}

output "db_repository_url" {
  description = "Push the bronze_db image here (README.md step 5)."
  value       = module.platform.db_repository_url
}

output "pools" {
  description = "Airflow pools to create, 1 slot each: a source's silver tasks run one at a time."
  value       = [module.shopfront.pool, module.inventory.pool]
}

output "airflow_policy_json" {
  description = "IAM policy per source (and the maintenance DAG) to attach to the Airflow role, which lives outside this repo."
  value = {
    shopfront           = module.shopfront.airflow_policy_json
    inventory           = module.inventory.airflow_policy_json
    iceberg_maintenance = module.platform.maintenance_airflow_policy_json
  }
}

output "function_security_group_ids" {
  description = "Allow this in the inventory database's ingress."
  value       = { inventory = module.inventory.security_group_id }
}
