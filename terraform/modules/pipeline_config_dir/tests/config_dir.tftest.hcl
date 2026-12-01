# The folder layout only; pipeline_api and pipeline_db test what they render from it.

variables {
  dir           = "../pipeline_api/tests/fixtures/vendor"
  tables_key    = "resources"
  schedule_keys = ["mode", "tables", "schedule", "timezone", "loop", "expression"]
}

run "reads_the_folder" {
  command = plan

  assert {
    condition     = [for r in output.config.resources : r.name] == ["countries_raw", "orders_raw"]
    error_message = "One resource per tables/<name>/bronze.yaml, named after the folder, sorted."
  }

  assert {
    condition     = output.config.pipeline_name == "vendor" && output.config.resources[1].incremental.sorted_ascending
    error_message = "bronze.yaml is the top level, each table's bronze.yaml its entry."
  }

  assert {
    condition     = keys(output.silver) == ["countries_raw", "orders_raw"] && output.silver.orders_raw.config.table == "orders_raw"
    error_message = "silver.yaml (JSON is YAML) is the table's silver config."
  }

  assert {
    condition     = output.schedules.incremental.loop && output.schedules.snapshot.tables == ["countries_raw"]
    error_message = "schedules.yaml is read as is."
  }
}

run "no_dir" {
  command = plan
  variables {
    dir = null
  }

  assert {
    condition     = output.config == null && output.schedules == {} && output.silver == {}
    error_message = "Without dir every output is empty."
  }
}

run "markdown_and_empty_files" {
  command = plan
  variables {
    dir = "tests/fixtures/ignored"
  }

  assert {
    condition     = output.config.resources == [{ name = "a" }] && output.schedules == {}
    error_message = "*.md files are ignored; an empty bronze.yaml is a table with only its name; schedules.yaml is optional."
  }
}

run "stray_file" {
  command = plan
  variables {
    dir = "tests/fixtures/stray_file"
  }
  expect_failures = [output.config]
}

run "table_named_other_than_its_folder" {
  command = plan
  variables {
    dir = "tests/fixtures/misnamed"
  }
  expect_failures = [output.config]
}

run "silver_without_bronze" {
  command = plan
  variables {
    dir = "tests/fixtures/orphan_silver"
  }
  expect_failures = [output.config]
}

run "table_list_in_bronze_yaml" {
  command = plan
  variables {
    dir = "tests/fixtures/tables_in_bronze"
  }
  expect_failures = [output.config]
}

run "unknown_schedule_key" {
  command = plan
  variables {
    dir = "tests/fixtures/bad_schedule"
  }
  expect_failures = [output.schedules]
}
