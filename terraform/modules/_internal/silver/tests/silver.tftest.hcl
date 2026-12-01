# Offline: mocked AWS provider, plan only. A source's silver: the rendered per-table configs,
# the table -> Glue job map, and the optional custom job (silver S1) built through glue_job.

mock_provider "aws" {
  override_during = plan
}

variables {
  source_id = "vendor"
  kind      = "api"

  lake = {
    bucket                      = "lake"
    bronze_root                 = "s3://lake/bronze"
    artifacts_root              = "s3://lake/artifacts"
    silver_job_name             = "acme-silver"
    glue_role_arn               = "arn:aws:iam::123456789012:role/acme-silver-glue"
    glue_security_configuration = null
    common_arguments = {
      "--extra-py-files" = "s3://lake/artifacts/glue/silver_glue.zip"
      "--warehouse"      = "s3://lake/silver"
      "--job-language"   = "python"
    }
    glue_job_defaults = {
      glue_version      = "6.0"
      worker_type       = "G.1X"
      number_of_workers = 2
      command           = "glueetl"
      python_version    = "3"
    }
  }

  tables = {
    orders_raw    = { config = { key = ["id"], cursor = "updated_at" } }
    countries_raw = { config = { key = ["code"], glue = { workers = 4 } } }
  }
}

run "shared_job" {
  command = plan

  assert {
    condition = {
      for t, c in output.pipeline_configs : t => jsondecode(c)
      } == {
      orders_raw    = { key = ["id"], cursor = "updated_at", source_id = "vendor", table = "orders_raw", kind = "api" }
      countries_raw = { key = ["code"], glue = { workers = 4 }, source_id = "vendor", table = "countries_raw", kind = "api" }
    }
    error_message = "Each table's config gets source_id, table and kind filled in."
  }

  assert {
    condition     = output.job_names == { orders_raw = "acme-silver", countries_raw = "acme-silver" }
    error_message = "Without custom tables every table runs the lake's shared job."
  }

  assert {
    condition     = output.custom_job == null && length(aws_s3_object.custom_script) == 0
    error_message = "No custom_job: no script upload and no custom job."
  }
}

run "filled_in_keys_win" {
  command = plan

  variables {
    tables = { orders_raw = { config = { key = ["id"], source_id = "other", table = "x", kind = "db" } } }
  }

  assert {
    condition     = jsondecode(output.pipeline_configs.orders_raw) == { key = ["id"], source_id = "vendor", table = "orders_raw", kind = "api" }
    error_message = "source_id, table and kind come from the pipeline, never from the config."
  }
}

run "no_tables" {
  command = plan

  variables {
    tables = {}
  }

  assert {
    condition     = output.pipeline_configs == {} && output.job_names == {}
    error_message = "A source without silver renders nothing."
  }
}

run "custom_job" {
  command = plan

  variables {
    tables = {
      orders_raw    = { config = { key = ["id"] } }
      countries_raw = { config = { key = ["code"] }, custom = true }
    }
    custom_job = { script = "tests/fixtures/custom_silver.py", arguments = { "--extra" = "1" } }
  }

  assert {
    condition     = output.job_names == { orders_raw = "acme-silver", countries_raw = "silver-vendor" }
    error_message = "A custom table runs the pipeline's own job (silver-<source_id>), the rest the shared one."
  }

  assert {
    condition = (
      aws_s3_object.custom_script[0].bucket == "lake"
      && aws_s3_object.custom_script[0].key == "artifacts/glue/pipelines/vendor/custom_silver.py"
    )
    error_message = "The script is uploaded under the lake's artifacts/glue/pipelines/<source_id>/."
  }

  assert {
    condition = (
      output.custom_job.name == "silver-vendor"
      && output.custom_job.role_arn == var.lake.glue_role_arn
      && output.custom_job.glue_version == "6.0"
      && output.custom_job.worker_type == "G.1X"
      && output.custom_job.number_of_workers == 2
      && output.custom_job.timeout == 60
      && output.custom_job.max_retries == 0
      && output.custom_job.max_concurrent_runs == 2
      && output.custom_job.security_configuration == null
      && output.custom_job.command_name == "glueetl"
      && output.custom_job.python_version == "3"
      && output.custom_job.script_location == "s3://lake/artifacts/glue/pipelines/vendor/custom_silver.py"
    )
    error_message = "The custom job is a glue_job with the lake's defaults, two runs per custom table, running the uploaded script."
  }

  assert {
    condition = output.custom_job.default_arguments == tomap({
      "--extra-py-files" = "s3://lake/artifacts/glue/silver_glue.zip"
      "--warehouse"      = "s3://lake/silver"
      "--job-language"   = "python"
      "--bronze_root"    = "s3://lake/bronze"
      "--extra"          = "1"
    })
    error_message = "lake.common_arguments + --bronze_root + custom_job.arguments."
  }
}

run "custom_job_settings" {
  command = plan

  variables {
    tables = {
      a = { config = {}, custom = true }
      b = { config = {}, custom = true }
      c = { config = {}, custom = true }
    }
    custom_job = {
      script      = "tests/fixtures/custom_silver.py"
      name        = "vendor-special"
      role_arn    = "arn:aws:iam::123456789012:role/special"
      max_retries = 1
      arguments   = { "--bronze_root" = "s3://elsewhere/bronze" }
    }
  }

  assert {
    condition = (
      output.job_names == { a = "vendor-special", b = "vendor-special", c = "vendor-special" }
      && output.custom_job.name == "vendor-special"
      && output.custom_job.role_arn == "arn:aws:iam::123456789012:role/special"
      && output.custom_job.max_retries == 1
      && output.custom_job.max_concurrent_runs == 6
      && output.custom_job.default_arguments["--bronze_root"] == "s3://elsewhere/bronze"
    )
    error_message = "name, role_arn, max_retries and arguments override the defaults; two runs per custom table."
  }
}

run "source_id_underscores_in_job_name" {
  command = plan

  variables {
    source_id  = "core_banking"
    tables     = { a = { config = {}, custom = true } }
    custom_job = { script = "tests/fixtures/custom_silver.py" }
  }

  assert {
    condition     = output.custom_job.name == "silver-core-banking"
    error_message = "The default custom job name is silver-<source_id> with _ as -."
  }
}
