# The prod environment: the only things that differ from other environments. Placeholders: replace
# them with the client's values.
region          = "af-south-1" # where the lake data lives (data residency, e.g. POPIA)
assume_role_arn = "arn:aws:iam::222222222222:role/REPLACE-ME-terraform-prod"
name_prefix     = "acme-data-prod"

existing_glue_role_arn = "arn:aws:iam::222222222222:role/REPLACE-ME-prod-glue"

dag_bucket = "acme-airflow-dags-prod"
dag_prefix = "dags"

# false: DAGs are created paused.
schedules_enabled = true
