output "config" {
  description = "The bronze config: bronze.yaml with the table list (<tables_key>) from tables/, sorted by name. Null without dir."
  value       = length(local.dirs) == 0 ? null : merge(local.bronze, { (var.tables_key) = [for t, x in local.raw_tables : merge({ name = t }, x)] })

  precondition {
    condition     = length(local.stray) == 0
    error_message = "config_dir holds files it does not read (expected bronze.yaml, schedules.yaml, tables/<table>/bronze.yaml, tables/<table>/silver.yaml, *.md; table folders match ^[a-z0-9_]+$): ${join(", ", local.stray)}."
  }

  precondition {
    condition     = !contains(keys(local.bronze), var.tables_key)
    error_message = "config_dir: bronze.yaml may not hold ${var.tables_key}; each table is tables/<table>/bronze.yaml."
  }

  precondition {
    condition     = length(local.misnamed) == 0
    error_message = "config_dir: a table's name is its folder (leave name out or make it match): ${join(", ", local.misnamed)}."
  }

  precondition {
    condition     = length(setsubtract(local.silver_names, local.table_names)) == 0
    error_message = "config_dir: silver.yaml without a bronze.yaml beside it: ${join(", ", setsubtract(local.silver_names, local.table_names))}."
  }
}

output "schedules" {
  description = "schedules.yaml as read ({} without it)."
  value       = local.schedules

  precondition {
    condition     = alltrue([for g in values(local.schedules) : can(keys(g)) && length(setsubtract(keys(g), var.schedule_keys)) == 0])
    error_message = "config_dir: every group in schedules.yaml is a map of ${join(", ", var.schedule_keys)}."
  }
}

output "silver" {
  description = "{ <table> = { config = <silver.yaml> } } for every table with a silver.yaml."
  value       = local.silver
}
