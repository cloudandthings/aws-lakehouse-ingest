# The dev environment: the only things that differ from other environments. Placeholders: replace
# them with the client's values.
region          = "af-south-1" # where the lake data lives (data residency, e.g. POPIA)
assume_role_arn = "arn:aws:iam::111111111111:role/REPLACE-ME-terraform-dev"
name_prefix     = "acme-data-dev"

existing_glue_role_arn = "arn:aws:iam::111111111111:role/REPLACE-ME-dev-glue"

dag_bucket = "acme-airflow-dags-dev"
dag_prefix = "dags"

# false: DAGs are created paused.
schedules_enabled = false
