# The pipeline's documents: config_dir's, with the config, silver and schedules variables merged
# over them by key. Variable validations cannot see the merged values (a validation that reads a
# local derived from its own variable is a cycle), so every rule on them is a precondition on
# terraform_data.inputs, which tests name in expect_failures.
#
# The two kinds differ in the config's table list (api: `resources`, an incremental resource has
# `incremental`; db: `tables`, an incremental table has a `cursor`), in what a loop needs (api:
# sorted resources) and in page_size (db only: a paged snapshot).

module "config_dir" {
  source = "../_internal/config_dir"

  dir        = var.config_dir
  tables_key = local.tables_key
  # page_size is read for either kind; terraform_data.inputs rejects it for api with its reason.
  schedule_keys = concat(local.schedule_keys, ["page_size"])
}

locals {
  tables_key = var.kind == "api" ? "resources" : "tables"
  noun       = var.kind == "api" ? "resource" : "table"

  schedule_keys = concat(["mode", "tables", "schedule", "timezone", "loop"], var.kind == "db" ? ["page_size"] : [])

  config_in   = merge(module.config_dir.config, var.config)
  tables      = try(local.config_in[local.tables_key], [])
  table_names = [for t in local.tables : try(t.name, "")]

  # api: a resource with `incremental`; db: a table with a `cursor`. Everything else is a snapshot.
  incremental_tables = [for t in local.tables : try(t.name, "") if try(t[var.kind == "api" ? "incremental" : "cursor"], null) != null]

  silver = {
    for t in distinct(concat(keys(module.config_dir.silver), keys(var.silver))) : t => merge(
      [for m in [module.config_dir.silver, var.silver] : m[t] if contains(keys(m), t)]...
    )
  }

  schedule_overrides = { for g, s in var.schedules : g => { for k, v in s : k => v if v != null } }
  schedules_in = {
    for g in distinct(concat(keys(module.config_dir.schedules), keys(var.schedules))) : g => merge(
      [for m in [module.config_dir.schedules, local.schedule_overrides] : m[g] if contains(keys(m), g)]...
    )
  }
  schedules = {
    for g, s in local.schedules_in : g => {
      mode      = try(tostring(s.mode), null)
      tables    = try(tolist(s.tables), [])
      schedule  = try(tostring(s.schedule), null)
      timezone  = try(coalesce(s.timezone, "UTC"), "UTC")
      loop      = try(coalesce(tobool(s.loop), false), false)
      page_size = try(tonumber(s.page_size), null)
    }
  }

  # Every rule on the merged inputs. Each is a precondition below; until all hold, silver and
  # schedules reach the inner modules empty, so a broken input fails here and nowhere else.
  checks = {
    config_set         = var.config != null || var.config_dir != null
    no_tables_with_dir = var.config_dir == null || !can(var.config[local.tables_key])
    required_keys      = can(local.config_in.pipeline_name) && (var.kind == "api" || can(local.config_in.connection)) && length(local.tables) > 0
    dataset_name       = try(local.config_in.dataset_name, var.source_id) == var.source_id
    table_names        = alltrue([for n in local.table_names : can(regex("^[a-z][a-z0-9_]*$", n)) && !strcontains(n, "__")])
    silver_tables      = alltrue([for t, s in local.silver : contains(local.table_names, t) && can(s.config.columns)])
    silver_names = alltrue([
      for t, s in local.silver : try(s.config.source_id, var.source_id) == var.source_id && try(s.config.table, t) == t && try(s.config.kind, var.kind) == var.kind
    ])
    # Glue arguments are limited to 260 KB in total (docs/silver/design.md S9); keep each config well under.
    silver_size        = alltrue([for t, s in local.silver : length(base64encode(jsonencode(try(s.config, {})))) <= 100000])
    silver_shared_job  = var.lake.silver_job_name != null || alltrue([for s in values(local.silver) : try(s.custom, false)])
    silver_custom_job  = var.custom_job != null || !anytrue([for s in values(local.silver) : try(s.custom, false)])
    page_size_db_only  = var.kind == "db" || alltrue([for s in values(local.schedules_in) : !contains(keys(s), "page_size")])
    group_keys         = alltrue([for s in values(var.schedules) : can(keys(s)) && length(setsubtract(keys(s), concat(local.schedule_keys, ["page_size"]))) == 0])
    group_names        = alltrue([for g in keys(local.schedules) : can(regex("^[a-z][a-z0-9_]*$", g)) && !strcontains(g, "__") && g != "manual"])
    group_mode_tables  = alltrue([for s in values(local.schedules) : contains(["incremental", "full"], coalesce(s.mode, "-")) && length(s.tables) > 0])
    group_tables_known = alltrue(flatten([for s in values(local.schedules) : [for t in s.tables : contains(local.table_names, t)]]))
    incremental_groups = alltrue(flatten([
      for s in values(local.schedules) : [
        for t in local.tables : contains(local.incremental_tables, try(t.name, "")) if s.mode == "incremental" && contains(s.tables, try(t.name, ""))
      ]
    ]))
    loop_incremental = alltrue([for s in values(local.schedules) : !s.loop || s.mode == "incremental"])
    # api: split loading applies only when every resource of the run is sorted (docs/api/runs.md).
    loop_sorted = var.kind == "db" || alltrue(flatten([
      for s in values(local.schedules) : [
        for r in local.tables : try(r.incremental.sorted_ascending, false) if s.loop && contains(s.tables, try(r.name, ""))
      ]
    ]))
    page_size      = alltrue([for s in values(local.schedules) : s.page_size == null || (s.mode == "full" && length(s.tables) == 1 && !s.loop)])
    group_schedule = alltrue([for s in values(local.schedules) : s.schedule != null])
  }
  valid = alltrue(values(local.checks))

  # `valid ? x : {}` would not type-check (two object types): select through a list instead.
  valid_silver    = merge([for ok in [local.valid] : local.silver if ok]...)
  valid_schedules = merge([for ok in [local.valid] : local.schedules if ok]...)
}

resource "terraform_data" "inputs" {
  lifecycle {
    precondition {
      condition     = local.checks.config_set
      error_message = "Set config or config_dir."
    }

    precondition {
      condition     = local.checks.no_tables_with_dir
      error_message = "With config_dir the ${local.tables_key} are tables/<name>/bronze.yaml: leave ${local.tables_key} out of config."
    }

    precondition {
      condition     = local.checks.required_keys
      error_message = "config must have pipeline_name, ${var.kind == "db" ? "connection, " : ""}and ${local.tables_key}."
    }

    precondition {
      condition     = local.checks.dataset_name
      error_message = "config.dataset_name must be the source_id (or left out): silver reads <bronze_root>/<source_id>/<table>."
    }

    precondition {
      condition     = local.checks.table_names
      error_message = "${title(local.noun)} names must match ^[a-z][a-z0-9_]*$ with no '__' (silver table silver.<source_id>__<name>)."
    }

    precondition {
      condition     = local.checks.silver_tables
      error_message = "silver: every key must be a ${local.noun} name of the config, with a config (columns, key, ...)."
    }

    precondition {
      condition     = local.checks.silver_names
      error_message = "silver: a config's source_id, table and kind (if given) must be this source_id, its key and \"${var.kind}\"."
    }

    precondition {
      condition     = local.checks.silver_size
      error_message = "silver: a rendered config exceeds 100000 bytes of base64 (the Glue arguments limit is 260 KB): shorten it."
    }

    precondition {
      condition     = local.checks.silver_shared_job
      error_message = "silver: tables on the shared job need lake.silver_job_name (lake_platform create_silver_job = true)."
    }

    precondition {
      condition     = local.checks.silver_custom_job
      error_message = "custom_job is required while a silver table has custom = true."
    }

    precondition {
      condition     = local.checks.page_size_db_only
      error_message = "page_size (a paged snapshot) is for kind = \"db\" only: an API source has no paged snapshot."
    }

    precondition {
      condition     = local.checks.group_keys
      error_message = "A schedules group's attributes are ${join(", ", local.schedule_keys)}. expression and orchestrator are gone: Airflow is the only scheduler (docs/orchestration/design.md O7)."
    }

    precondition {
      condition     = local.checks.group_names
      error_message = "Group names (DAG ids <source_id>__<name>) must match ^[a-z][a-z0-9_]*$ with no '__', and not be \"manual\"."
    }

    precondition {
      condition     = local.checks.group_mode_tables
      error_message = "A group has mode incremental or full and at least one table (backfills run from the manual DAG)."
    }

    precondition {
      condition     = local.checks.group_tables_known
      error_message = "A group's tables must be ${local.noun} names of the config."
    }

    precondition {
      condition     = local.checks.incremental_groups
      error_message = var.kind == "api" ? "An incremental group may only name incremental resources: a snapshot resource runs mode=full only." : "An incremental group may only name tables with a cursor: a snapshot table runs mode=full only."
    }

    precondition {
      condition     = local.checks.loop_incremental
      error_message = "Only incremental groups may loop."
    }

    precondition {
      condition     = local.checks.loop_sorted
      error_message = "loop = true needs every resource of the group to be incremental with sorted_ascending = true: split loading is off otherwise, and one run must finish inside the timeout."
    }

    precondition {
      condition     = local.checks.page_size
      error_message = "page_size (a paged snapshot) needs mode = full, exactly one table and no loop."
    }

    precondition {
      condition     = local.checks.group_schedule
      error_message = "Every group needs a schedule (Airflow cron or preset)."
    }
  }
}
