# STEP 3 — what to look at after `terraform plan`, before anything is applied, and what to
# hand to the people who run Airflow.
#
# configs, silver_configs and dags are exactly what the runtimes will receive.
# `mise run tf:configs` validates them with the Python code (config.py) and loads the DAGs
# into Airflow, offline.

output "configs" {
  description = "Rendered bronze config per pipeline, as its DAG sends it inline in the event's config."
  value = {
    shopfront__orders    = module.shopfront_orders.bronze_config
    shopfront__products  = module.shopfront_products.bronze_config
    shopfront__customers = module.shopfront_customers.bronze_config
    # orders_export, refunds_export and inventory_sync are custom ingestion: no standard bronze config to validate.
  }
}

output "silver_configs" {
  description = "Rendered silver config per source and table (what the Glue job gets in --pipeline_config)."
  value = {
    shopfront = {
      orders         = module.shopfront_orders.silver_config
      products       = module.shopfront_products.silver_config
      customers      = jsonencode(local.customers_silver_config)
      orders_export  = module.shopfront_orders_export.silver_config
      refunds_export = module.shopfront_refunds_export.silver_config
    }
  }
}

output "silver_jobs" {
  description = "The Glue job each pipeline's silver runs on: the shared one, or the pipeline's custom job."
  value = {
    shopfront__orders         = module.shopfront_orders.silver_job == null ? module.platform.silver_job_name : module.shopfront_orders.silver_job.name
    shopfront__products       = module.shopfront_products.silver_job == null ? module.platform.silver_job_name : module.shopfront_products.silver_job.name
    shopfront__customers      = module.shopfront_customers.silver_job == null ? module.platform.silver_job_name : module.shopfront_customers.silver_job.name
    shopfront__orders_export  = module.shopfront_orders_export.silver_job == null ? module.platform.silver_job_name : module.shopfront_orders_export.silver_job.name
    shopfront__refunds_export = module.shopfront_refunds_export.silver_job == null ? module.platform.silver_job_name : module.shopfront_refunds_export.silver_job.name
  }
}

output "dags" {
  description = "Rendered dag-factory YAML per DAG file (also written to dag_bucket), plus the platform's maintenance DAG. Null for a pipeline with a custom DAG (custom_dags)."
  value = {
    shopfront__orders         = module.shopfront_orders.dag_yaml
    shopfront__products       = module.shopfront_products.dag_yaml
    shopfront__customers      = module.shopfront_customers.dag_yaml
    shopfront__orders_export  = module.shopfront_orders_export.dag_yaml
    shopfront__refunds_export = module.shopfront_refunds_export.dag_yaml
    shopfront__inventory_sync = module.shopfront_inventory_sync.dag_yaml
    iceberg_maintenance       = module.platform.maintenance_dag_yaml
  }
}

output "custom_ingest_role_policies" {
  description = "IAM policy (JSON) per pipeline that deploys custom ingestion from a zip, for the role you passed as its package.role_arn: grant it in your IAM repo (nothing is attached here)."
  value = {
    shopfront__refunds_export = module.shopfront_refunds_export.custom_ingest_role_policy_json
  }
}

output "custom_dags" {
  description = "Custom DAG files (also written to dag_bucket) with the spec each reads: `mise run tf:configs` loads them into a DagBag and checks each DAG id is <source_id>__<name>."
  value = {
    shopfront__products = { dag = module.shopfront_products.dag_custom, spec = module.shopfront_products.dag_spec }
  }
}

output "api_repository_url" {
  description = "Push the bronze_api image here: mise run docker:push --api-repo <this> (terraform/README.md)."
  value       = module.platform.api_repository_url
}

output "images" {
  description = "The image each kind of function runs: repository URL @ the digest image_tag points at."
  value       = { bronze_api = local.bronze_api_image_uri }
}

output "functions" {
  description = "Function name per data source."
  value       = { shopfront = module.shopfront.function.name }
}

output "pools" {
  description = "Airflow pools to create, name => slots: a data source's ingestions run in its pool (max_concurrency at a time), each pipeline's silver task in its own pool (one at a time)."
  value = merge(
    { (module.shopfront.pool.name) = module.shopfront.pool.slots },
    { for p in [module.shopfront_orders, module.shopfront_products, module.shopfront_customers, module.shopfront_orders_export, module.shopfront_refunds_export] : p.silver_pool.name => p.silver_pool.slots if p.silver_pool != null },
  )
}

output "shopfront_handoff" {
  description = "Everything the IAM and Airflow repos need for the shopfront data source in one object (docs/handoff.md): role policies and trust principals, the ingest pool, the Airflow policy, the secret ids that must exist (an api function has no security groups). A new data source adds one output like this."
  value       = module.shopfront.handoff
}

output "airflow_policies" {
  description = "IAM policy per data source, per pipeline with a custom Glue job or custom ingestion, and for the platform's Glue jobs (the shared silver job and the maintenance job), to attach to the Airflow role, which lives outside this repo."
  value = {
    shopfront                 = module.shopfront.airflow_policy_json
    shopfront__customers      = module.shopfront_customers.airflow_policy_json
    shopfront__orders_export  = module.shopfront_orders_export.airflow_policy_json
    shopfront__refunds_export = module.shopfront_refunds_export.airflow_policy_json
    shopfront__inventory_sync = module.shopfront_inventory_sync.airflow_policy_json
    platform                  = module.platform.platform_airflow_policy_json
  }
}
