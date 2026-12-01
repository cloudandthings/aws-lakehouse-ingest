output "api_repository_url" {
  description = "Push the bronze_api image here (see terraform/README.md)."
  value       = module.platform.api_repository_url
}

output "bronze_root" {
  description = "Bronze root in the lake bucket (every source's bucket_url)."
  value       = module.platform.bronze_root
}

output "functions" {
  description = "Function name per source."
  value       = { vendor = module.vendor.function_name }
}

output "configs" {
  description = "Rendered bronze config per source, as each function receives it in CONFIG_JSON."
  value       = { vendor = module.vendor.config_json }
}

output "silver_configs" {
  description = "Rendered silver configs per source and table."
  value       = { vendor = module.vendor.silver_configs }
}

output "dags" {
  description = "Rendered DAG YAML per source and the platform's maintenance DAG (also written to dag_bucket)."
  value       = { vendor = module.vendor.dag_yaml, iceberg_maintenance = module.platform.maintenance_dag_yaml }
}

output "pools" {
  description = "Airflow pools to create, 1 slot each."
  value       = [module.vendor.pool]
}

output "airflow_policy_json" {
  description = "Policy per source, and for the maintenance DAG, for the Airflow role."
  value       = { vendor = module.vendor.airflow_policy_json, iceberg_maintenance = module.platform.maintenance_airflow_policy_json }
}
