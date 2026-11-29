# Glue: the silver database, and the shared silver and iceberg_maintenance jobs.

locals {
  # Fixed by silver_glue.job (DATABASE): one database `silver`, tables <source_id>__<table>.
  database_name = var.create_database ? aws_glue_catalog_database.silver[0].name : var.existing_database_name
}

# Terraform owns the database only; the silver job creates and evolves its tables. No
# location_uri: tables land under the job's --warehouse.
resource "aws_glue_catalog_database" "silver" {
  count = var.create_database ? 1 : 0

  name        = "silver"
  description = "Silver Iceberg tables <source_id>__<table>, written by the silver Glue job."
  tags        = var.tags
}
