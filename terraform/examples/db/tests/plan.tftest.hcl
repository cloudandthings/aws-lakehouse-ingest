# Offline plan of the whole example against a mocked AWS provider: no credentials needed.
# Behaviour is asserted in the modules' own tests; this proves the example wires together.

mock_provider "aws" {
  override_during = plan

  mock_data "aws_region" {
    defaults = { region = "eu-west-1" }
  }
  mock_data "aws_caller_identity" {
    defaults = { account_id = "123456789012" }
  }
  mock_data "aws_partition" {
    defaults = { partition = "aws" }
  }
  mock_data "aws_ecr_image" {
    defaults = { image_digest = "sha256:0000000000000000000000000000000000000000000000000000000000000000" }
  }
  mock_data "aws_iam_policy_document" {
    defaults = { json = "{\"Version\":\"2012-10-17\",\"Statement\":[]}" }
  }
  mock_resource "aws_lambda_function" {
    defaults = { arn = "arn:aws:lambda:eu-west-1:123456789012:function:bronze-db-inventory" }
  }
  mock_resource "aws_sfn_state_machine" {
    defaults = { arn = "arn:aws:states:eu-west-1:123456789012:stateMachine:sm" }
  }
}

# Repository URLs are computed; give the mock the URL the platform would create.
override_resource {
  target          = module.platform.aws_ecr_repository.this["db"]
  override_during = plan
  values          = { repository_url = "123456789012.dkr.ecr.eu-west-1.amazonaws.com/test-bronze-db" }
}

# Bucket names are computed; give the mock the name the platform would create.
override_resource {
  target          = module.platform.aws_s3_bucket.lake[0]
  override_during = plan
  values          = { id = "test-lake", arn = "arn:aws:s3:::test-lake" }
}

variables {
  region             = "eu-west-1"
  name_prefix        = "test"
  image_tag          = "v1"
  vpc_id             = "vpc-1"
  subnet_ids         = ["subnet-1"]
  db_cidr_blocks     = ["10.0.0.10/32"]
  dag_bucket         = "airflow-dags"
  glue_artifacts_dir = "../../modules/lake_platform/tests/fixtures/silver" # stands in for `mise run silver:package` output
}

run "plan" {
  command = plan

  assert {
    condition     = output.images.bronze_db == "123456789012.dkr.ecr.eu-west-1.amazonaws.com/test-bronze-db@sha256:0000000000000000000000000000000000000000000000000000000000000000"
    error_message = "Functions run the image pinned by the digest image_tag points at, not by the tag."
  }

  assert {
    condition     = jsondecode(output.configs.inventory__warehouses).bucket_url == "s3://test-lake/bronze" && jsondecode(output.configs.inventory__warehouses).dataset_name == "inventory"
    error_message = "Terraform sets bucket_url (the lake's bronze root) and dataset_name (the source_id)."
  }

  assert {
    condition = alltrue([for name in ["stock_movements", "warehouses"] :
      jsondecode(output.configs["inventory__${name}"]).pipeline_name == "inventory__${name}" && length(jsondecode(output.configs["inventory__${name}"]).tables) == 1
    ])
    error_message = "One bronze config per table, each with its own derived dlt pipeline name and one table."
  }

  assert {
    condition = alltrue([for name in ["stock_movements", "warehouses"] :
      jsondecode(output.configs["inventory__${name}_parallel"]).pipeline_name == "inventory__${name}_parallel"
    ])
    error_message = "Paged snapshots and windowed backfills run under each pipeline's own <source_id>__<name>_parallel."
  }

  assert {
    condition     = toset(keys(output.dags)) == toset(["inventory__stock_movements", "inventory__warehouses", "inventory__warehouses_keys", "iceberg_maintenance"])
    error_message = "One DAG file per table, plus the platform's maintenance DAG."
  }

  assert {
    condition     = toset(keys(yamldecode(output.dags.inventory__stock_movements))) == toset(["inventory__stock_movements", "inventory__stock_movements__weekly_full"])
    error_message = "stock_movements: its main DAG and the weekly_full trigger DAG."
  }

  assert {
    condition     = yamldecode(output.dags.inventory__stock_movements).inventory__stock_movements__weekly_full.tasks[0].conf == { mode = "full", loop = false, page_size = 500000 }
    error_message = "The weekly trigger starts a paged full snapshot."
  }

  assert {
    condition = (
      [for t in yamldecode(output.dags.inventory__stock_movements).inventory__stock_movements.tasks : t.task_id] == ["ingest_needed", "ingest_route", "ingest", "ingest_loop", "ingest_snapshot", "ingest_windows", "silver__stock_movements"]
      && [for t in yamldecode(output.dags.inventory__warehouses).inventory__warehouses.tasks : t.task_id] == ["ingest_needed", "ingest_route", "ingest", "ingest_snapshot", "silver__warehouses"]
    )
    error_message = "stock_movements routes to the drain loop and both state machines; warehouses (no cursor) never backfills."
  }

  assert {
    condition     = jsondecode(output.silver_configs.inventory.warehouses).source_id == "inventory" && jsondecode(output.silver_configs.inventory.warehouses).kind == "db"
    error_message = "source_id, table and kind are filled into each silver config."
  }

  assert {
    condition = (
      jsondecode(output.silver_configs.inventory.warehouses_keys).deletes_of == "warehouses"
      && jsondecode(output.silver_configs.inventory.warehouses_keys).key == ["warehouse_id"]
      && jsondecode(output.configs.inventory__warehouses_keys).tables[0].columns == ["warehouse_id"]
      && !contains(keys(jsondecode(output.configs.inventory__warehouses_keys).tables[0]), "cursor")
    )
    error_message = "The keys pipeline derives its bronze (the target's table, only its key column, no cursor) and its silver (the keys form over the target) from warehouses."
  }

  assert {
    condition     = [for t in yamldecode(output.dags.inventory__warehouses_keys).inventory__warehouses_keys.tasks : t.pool if t.task_id == "silver__warehouses_keys"] == ["silver__inventory__warehouses"]
    error_message = "The keys pipeline's silver task runs in its target's silver pool."
  }

  assert {
    condition     = output.pools == { ingest__inventory = 1, silver__inventory__stock_movements = 1, silver__inventory__warehouses = 1 }
    error_message = "One ingest pool for the data source, sized by max_concurrency, and one single-slot silver pool per pipeline."
  }

  assert {
    condition     = output.inventory_handoff.pool.name == "ingest__inventory" && output.inventory_handoff.airflow_policy_json == output.airflow_policies.inventory && length(output.inventory_handoff.security_group_ids) > 0
    error_message = "The example reads handoff: the pool, the Airflow policy and the security groups to allow."
  }

  assert {
    condition     = toset(keys(output.airflow_policies)) == toset(["inventory", "platform"])
    error_message = "Policies: the data source's (function and state machines) and the platform's (shared silver and maintenance jobs)."
  }

  assert {
    condition     = [for s in jsondecode(output.airflow_policies.platform).Statement : s.Sid] == ["RunSilver", "RunMaintenance"]
    error_message = "The platform policy lets Airflow run the shared silver job (the standard silver tasks) and the maintenance job."
  }

  assert {
    condition     = keys(yamldecode(output.dags.iceberg_maintenance)) == ["iceberg_maintenance"]
    error_message = "The platform's weekly maintenance DAG is rendered and checked with the pipelines' DAGs."
  }
}
