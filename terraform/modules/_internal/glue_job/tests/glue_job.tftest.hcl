# Offline: mocked AWS provider, plan only. One Glue job from the lake's defaults plus the
# caller's settings; the caller's arguments override the lake's shared ones.

mock_provider "aws" {
  override_during = plan
}

variables {
  lake = {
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
    glue_security_configuration = null
  }

  name            = "acme-job"
  role_arn        = "arn:aws:iam::123456789012:role/acme-glue"
  script_location = "s3://lake/artifacts/glue/job.py"
  timeout         = 60
}

run "defaults" {
  command = plan

  assert {
    condition = (
      aws_glue_job.this.name == "acme-job" &&
      aws_glue_job.this.role_arn == "arn:aws:iam::123456789012:role/acme-glue" &&
      aws_glue_job.this.glue_version == "6.0" &&
      aws_glue_job.this.worker_type == "G.1X" &&
      aws_glue_job.this.number_of_workers == 2 &&
      aws_glue_job.this.timeout == 60 &&
      aws_glue_job.this.max_retries == 0 &&
      aws_glue_job.this.security_configuration == null &&
      aws_glue_job.this.execution_property[0].max_concurrent_runs == 1
    )
    error_message = "The lake's Glue defaults (6.0, G.1X x 2), no retries (Airflow retries), one run at a time."
  }

  assert {
    condition = (
      aws_glue_job.this.command[0].name == "glueetl" &&
      aws_glue_job.this.command[0].python_version == "3" &&
      aws_glue_job.this.command[0].script_location == "s3://lake/artifacts/glue/job.py"
    )
    error_message = "A Python 3 glueetl job running the caller's script."
  }

  assert {
    condition     = aws_glue_job.this.default_arguments == var.lake.common_arguments
    error_message = "Without caller arguments the job gets exactly the lake's shared arguments."
  }

  assert {
    condition = (
      output.name == "acme-job" &&
      output.default_arguments == var.lake.common_arguments &&
      output.command.script_location == "s3://lake/artifacts/glue/job.py"
    )
    error_message = "Outputs carry the rendered job."
  }
}

run "caller_settings" {
  command = plan

  variables {
    description         = "A job."
    max_retries         = 1
    max_concurrent_runs = 4
    timeout             = 240
    tags                = { team = "data" }
    arguments = {
      "--warehouse" = "s3://other/silver"
      "--database"  = "gold"
    }
    lake = merge(var.lake, { glue_security_configuration = "acme-lake" })
  }

  assert {
    condition = aws_glue_job.this.default_arguments == tomap({
      "--extra-py-files" = "s3://lake/artifacts/glue/silver_glue.zip"
      "--warehouse"      = "s3://other/silver"
      "--job-language"   = "python"
      "--database"       = "gold"
    })
    error_message = "Caller arguments are added to the shared ones and override them by key."
  }

  assert {
    condition = (
      aws_glue_job.this.description == "A job." &&
      aws_glue_job.this.max_retries == 1 &&
      aws_glue_job.this.timeout == 240 &&
      aws_glue_job.this.execution_property[0].max_concurrent_runs == 4 &&
      aws_glue_job.this.tags["team"] == "data" &&
      aws_glue_job.this.security_configuration == "acme-lake"
    )
    error_message = "Caller settings and the lake's security configuration reach the job."
  }
}
