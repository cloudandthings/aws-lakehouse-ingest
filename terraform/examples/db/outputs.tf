# STEP 3 — what to look at after `terraform plan`, before anything is applied, and what to
# hand to the people who run Airflow and the database (see the *_handoff output, docs/handoff.md).
#
# configs, silver_configs and dags are exactly what the runtimes will receive.
# `mise run tf:configs` validates them with the Python code (config.py) and loads the DAGs
# into Airflow, offline.

output "configs" {
  description = "Rendered bronze config per pipeline, as its DAG sends it inline in the event's config, and its _parallel config, as its DAG sends it to the paged-snapshot and windowed-backfill state machines."
  value = {
    inventory__stock_movements          = module.inventory_stock_movements.bronze_config
    inventory__stock_movements_parallel = module.inventory_stock_movements.parallel_bronze_config
    inventory__warehouses               = module.inventory_warehouses.bronze_config
    inventory__warehouses_parallel      = module.inventory_warehouses.parallel_bronze_config
    inventory__warehouses_keys          = module.inventory_warehouses_keys.bronze_config
    inventory__warehouses_keys_parallel = module.inventory_warehouses_keys.parallel_bronze_config
  }
}

output "silver_configs" {
  description = "Rendered silver config per source and table (what the Glue job gets in --pipeline_config)."
  value = {
    inventory = {
      stock_movements = module.inventory_stock_movements.silver_config
      warehouses      = module.inventory_warehouses.silver_config
      warehouses_keys = module.inventory_warehouses_keys.silver_config
    }
  }
}

output "dags" {
  description = "Rendered dag-factory YAML per DAG file (also written to dag_bucket), plus the platform's maintenance DAG."
  value = {
    inventory__stock_movements = module.inventory_stock_movements.dag_yaml
    inventory__warehouses      = module.inventory_warehouses.dag_yaml
    inventory__warehouses_keys = module.inventory_warehouses_keys.dag_yaml
    iceberg_maintenance        = module.platform.maintenance_dag_yaml
  }
}

output "db_repository_url" {
  description = "Push the bronze_db image (linux/amd64) here: mise run docker:push --db-repo <this> (terraform/README.md)."
  value       = module.platform.db_repository_url
}

output "images" {
  description = "The image each kind of function runs: repository URL @ the digest image_tag points at."
  value       = { bronze_db = local.bronze_db_image_uri }
}

output "functions" {
  description = "Function names per data source: the shared one and the parallel one (paged snapshots, windowed backfills)."
  value       = { inventory = module.inventory.function.name, inventory_parallel = module.inventory.parallel_function.name }
}

output "function_security_group_ids" {
  description = "Allow these in the database's ingress: the shared and the parallel function's security groups."
  value       = { inventory = module.inventory.security_group_ids }
}

output "pools" {
  description = "Airflow pools to create, name => slots: a data source's ingestions run in its pool (max_concurrency at a time), each pipeline's silver task in its own pool (one at a time; a keys pipeline's task takes its target's, so it adds none)."
  value = merge(
    { (module.inventory.pool.name) = module.inventory.pool.slots },
    { for p in [module.inventory_stock_movements, module.inventory_warehouses] : p.silver_pool.name => p.silver_pool.slots if p.silver_pool != null },
  )
}

output "inventory_handoff" {
  description = "Everything the IAM and Airflow repos need for the inventory data source in one object (docs/handoff.md): role policies and trust principals, the ingest pool, the Airflow policy, the secret ids that must exist, the security groups the database must allow. A new data source adds one output like this."
  value       = module.inventory.handoff
}

output "airflow_policies" {
  description = "IAM policy per data source and for the platform's Glue jobs (the shared silver job and the maintenance job), to attach to the Airflow role, which lives outside this repo."
  value = {
    inventory = module.inventory.airflow_policy_json
    platform  = module.platform.platform_airflow_policy_json
  }
}
