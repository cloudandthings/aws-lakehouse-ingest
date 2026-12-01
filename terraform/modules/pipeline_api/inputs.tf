# The pipeline's documents: config_dir's, with the config, silver and schedules variables merged
# over them by key. Variable validations cannot see the merged values (a validation that reads a
# local derived from its own variable is a cycle), so every rule on them is a precondition on
# terraform_data.inputs, which tests name in expect_failures.

module "config_dir" {
  source = "../_internal/config_dir"

  dir           = var.config_dir
  tables_key    = "resources"
  schedule_keys = local.schedule_keys
}

locals {
  schedule_keys = ["mode", "tables", "schedule", "timezone", "loop"]

  config_in      = merge(module.config_dir.config, var.config)
  resources      = try(local.config_in.resources, [])
  resource_names = [for r in local.resources : try(r.name, "")]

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
      mode     = try(tostring(s.mode), null)
      tables   = try(tolist(s.tables), [])
      schedule = try(tostring(s.schedule), null)
      timezone = try(coalesce(s.timezone, "UTC"), "UTC")
      loop     = try(coalesce(tobool(s.loop), false), false)
    }
  }

  # Every rule on the merged inputs. Each is a precondition below; until all hold, silver and
  # schedules reach the inner modules empty, so a broken input fails here and nowhere else.
  checks = {
    config_set                  = var.config != null || var.config_dir != null
    no_resources_with_dir       = var.config_dir == null || !can(var.config.resources)
    pipeline_name_and_resources = can(local.config_in.pipeline_name) && length(local.resources) > 0
    dataset_name                = try(local.config_in.dataset_name, var.source_id) == var.source_id
    resource_names              = alltrue([for n in local.resource_names : can(regex("^[a-z][a-z0-9_]*$", n)) && !strcontains(n, "__")])
    silver_tables               = alltrue([for t, s in local.silver : contains(local.resource_names, t) && can(s.config.columns)])
    silver_names = alltrue([
      for t, s in local.silver : try(s.config.source_id, var.source_id) == var.source_id && try(s.config.table, t) == t && try(s.config.kind, "api") == "api"
    ])
    # Glue arguments are limited to 260 KB in total (docs/silver/design.md S9); keep each config well under.
    silver_size        = alltrue([for t, s in local.silver : length(base64encode(jsonencode(try(s.config, {})))) <= 100000])
    silver_shared_job  = var.lake.silver_job_name != null || alltrue([for s in values(local.silver) : try(s.custom, false)])
    silver_custom_job  = var.custom_job != null || !anytrue([for s in values(local.silver) : try(s.custom, false)])
    group_keys         = alltrue([for s in values(var.schedules) : can(keys(s)) && length(setsubtract(keys(s), local.schedule_keys)) == 0])
    group_names        = alltrue([for g in keys(local.schedules) : can(regex("^[a-z][a-z0-9_]*$", g)) && !strcontains(g, "__") && g != "manual"])
    group_mode_tables  = alltrue([for s in values(local.schedules) : contains(["incremental", "full"], coalesce(s.mode, "-")) && length(s.tables) > 0])
    group_tables_known = alltrue(flatten([for s in values(local.schedules) : [for t in s.tables : contains(local.resource_names, t)]]))
    incremental_groups = alltrue(flatten([
      for s in values(local.schedules) : [
        for r in local.resources : try(r.incremental, null) != null if s.mode == "incremental" && contains(s.tables, try(r.name, ""))
      ]
    ]))
    loop_incremental = alltrue([for s in values(local.schedules) : !s.loop || s.mode == "incremental"])
    # Split loading applies only when every resource of the run is sorted (docs/api/runs.md).
    loop_sorted = alltrue(flatten([
      for s in values(local.schedules) : [
        for r in local.resources : try(r.incremental.sorted_ascending, false) if s.loop && contains(s.tables, try(r.name, ""))
      ]
    ]))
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
      condition     = local.checks.no_resources_with_dir
      error_message = "With config_dir the resources are tables/<name>/bronze.yaml: leave resources out of config."
    }

    precondition {
      condition     = local.checks.pipeline_name_and_resources
      error_message = "config must have pipeline_name and resources."
    }

    precondition {
      condition     = local.checks.dataset_name
      error_message = "config.dataset_name must be the source_id (or left out): silver reads <bronze_root>/<source_id>/<table>."
    }

    precondition {
      condition     = local.checks.resource_names
      error_message = "Resource names must match ^[a-z][a-z0-9_]*$ with no '__' (silver table silver.<source_id>__<name>)."
    }

    precondition {
      condition     = local.checks.silver_tables
      error_message = "silver: every key must be a resource name of the config, with a config (columns, key, ...)."
    }

    precondition {
      condition     = local.checks.silver_names
      error_message = "silver: a config's source_id, table and kind (if given) must be this source_id, its key and \"api\"."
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
      error_message = "A group's tables must be resource names of the config."
    }

    precondition {
      condition     = local.checks.incremental_groups
      error_message = "An incremental group may only name incremental resources: a snapshot resource runs mode=full only."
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
      condition     = local.checks.group_schedule
      error_message = "Every group needs a schedule (Airflow cron or preset)."
    }
  }
}
