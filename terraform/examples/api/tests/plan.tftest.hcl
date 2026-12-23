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
    defaults = { arn = "arn:aws:lambda:eu-west-1:123456789012:function:bronze-api-shopfront" }
  }
  mock_resource "aws_sfn_state_machine" {
    defaults = { arn = "arn:aws:states:eu-west-1:123456789012:stateMachine:bronze-api-shopfront-loop" }
  }
}

# Repository URLs are computed; give the mock the URL the platform would create.
override_resource {
  target          = module.platform.aws_ecr_repository.this["api"]
  override_during = plan
  values          = { repository_url = "123456789012.dkr.ecr.eu-west-1.amazonaws.com/test-bronze-api" }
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
  dag_bucket         = "airflow-dags"
  glue_artifacts_dir = "../../modules/lakehouse_platform/tests/fixtures/silver" # stands in for `mise run silver:package` output

  inventory_sync_state_machine_arn = "arn:aws:states:eu-west-1:123456789012:stateMachine:shopfront-inventory-sync"
  orders_export_function_arn       = "arn:aws:lambda:eu-west-1:123456789012:function:shopfront-orders-export"
  refunds_export_role_arn          = "arn:aws:iam::123456789012:role/shopfront-refunds-export"
}

run "plan" {
  command = plan

  assert {
    condition     = output.images.bronze_api == "123456789012.dkr.ecr.eu-west-1.amazonaws.com/test-bronze-api@sha256:0000000000000000000000000000000000000000000000000000000000000000"
    error_message = "Functions run the image pinned by the digest image_tag points at, not by the tag."
  }

  assert {
    condition     = jsondecode(output.configs.shopfront__orders).bucket_url == "s3://test-lake/bronze" && jsondecode(output.configs.shopfront__orders).dataset_name == "shopfront"
    error_message = "Terraform sets bucket_url (the lake's bronze root) and dataset_name (the source_id)."
  }

  assert {
    condition = alltrue([for name in ["orders", "products", "customers"] :
      jsondecode(output.configs["shopfront__${name}"]).pipeline_name == "shopfront__${name}" && length(jsondecode(output.configs["shopfront__${name}"]).resources) == 1
    ])
    error_message = "One bronze config per table, each with its own derived dlt pipeline name and one resource."
  }

  assert {
    condition     = jsondecode(output.configs.shopfront__products).client.base_url == "https://api.shopfront.example/v1/"
    error_message = "The data source's client, with the per-environment base_url, reaches every table's config."
  }

  assert {
    condition     = toset(keys(output.dags)) == toset(["shopfront__orders", "shopfront__products", "shopfront__customers", "shopfront__orders_export", "shopfront__inventory_sync", "shopfront__refunds_export", "iceberg_maintenance"])
    error_message = "One DAG file per table, plus the platform's maintenance DAG."
  }

  assert {
    condition = (
      output.dags.shopfront__products == null
      && output.custom_dags.shopfront__products.dag == file("dags/shopfront__products.py")
      && jsondecode(output.custom_dags.shopfront__products.spec).dag_id == "shopfront__products"
    )
    error_message = "products runs its own DAG file, with the spec it reads, instead of the generated YAML."
  }

  assert {
    condition     = keys(yamldecode(output.dags.shopfront__orders)) == ["shopfront__orders"] && yamldecode(output.dags.shopfront__orders).shopfront__orders.schedule == "*/15 * * * *"
    error_message = "orders has its own main DAG on its own schedule."
  }

  assert {
    condition     = contains([for t in yamldecode(output.dags.shopfront__orders).shopfront__orders.tasks : t.operator], "airflow.providers.amazon.aws.operators.step_function.StepFunctionStartExecutionOperator")
    error_message = "orders ingests through the drain loop."
  }

  assert {
    condition     = output.silver_jobs == { shopfront__orders = "test-silver", shopfront__products = "test-silver", shopfront__customers = "silver-shopfront-customers", shopfront__orders_export = "test-silver", shopfront__refunds_export = "test-silver" }
    error_message = "orders, products and orders_export run on the shared job, customers on its own custom job."
  }

  assert {
    condition     = keys(output.silver_configs.shopfront) == ["customers", "orders", "orders_export", "products", "refunds_export"]
    error_message = "Every table's silver config is rendered for validation, the custom one included."
  }

  assert {
    condition     = jsondecode(output.silver_configs.shopfront.orders).source_id == "shopfront" && jsondecode(output.silver_configs.shopfront.orders).kind == "api"
    error_message = "source_id, table and kind are filled into each silver config."
  }

  assert {
    condition     = output.pools == { ingest__shopfront = 1, silver__shopfront__orders = 1, silver__shopfront__products = 1, silver__shopfront__customers = 1, silver__shopfront__orders_export = 1, silver__shopfront__refunds_export = 1 }
    error_message = "One ingest pool for the data source, sized by max_concurrency, and one single-slot silver pool per pipeline."
  }

  assert {
    condition     = toset(keys(output.airflow_policies)) == toset(["shopfront", "shopfront__customers", "shopfront__orders_export", "shopfront__inventory_sync", "shopfront__refunds_export", "platform"])
    error_message = "Policies: the data source's, the pipelines with a custom Glue job or custom ingestion, and the platform's (shared silver and maintenance jobs)."
  }

  assert {
    condition     = [for s in jsondecode(output.airflow_policies.platform).Statement : s.Sid] == ["RunSilver", "RunMaintenance"]
    error_message = "The platform policy lets Airflow run the shared silver job (the standard silver tasks) and the maintenance job."
  }

  assert {
    condition = (
      [for t in yamldecode(output.dags.shopfront__orders_export).shopfront__orders_export.tasks : t.function_name if t.task_id == "ingest"] == [var.orders_export_function_arn]
      && contains(yamldecode(output.dags.shopfront__orders_export).shopfront__orders_export.tags, "bronze:custom")
    )
    error_message = "orders_export ingests through the operator's own function, tagged bronze:custom."
  }

  assert {
    condition     = jsondecode(output.airflow_policies.shopfront__orders_export).Statement[0].Resource == [var.orders_export_function_arn]
    error_message = "The custom pipeline's policy lets Airflow invoke its function."
  }

  assert {
    condition     = !contains(keys(output.configs), "shopfront__orders_export")
    error_message = "A custom pipeline has no standard bronze config to validate."
  }

  assert {
    condition = (
      [for t in yamldecode(output.dags.shopfront__inventory_sync).shopfront__inventory_sync.tasks : t.state_machine_arn if t.task_id == "ingest"] == [var.inventory_sync_state_machine_arn]
      && [for t in yamldecode(output.dags.shopfront__inventory_sync).shopfront__inventory_sync.tasks : t.deferrable if t.task_id == "ingest"] == [true]
      && [for t in yamldecode(output.dags.shopfront__inventory_sync).shopfront__inventory_sync.tasks : t.waiter_max_attempts if t.task_id == "ingest"] == [180]
    )
    error_message = "inventory_sync starts the operator's state machine, deferred, waiting timeout_min = 180 minutes."
  }

  assert {
    condition     = [for s in jsondecode(output.airflow_policies.shopfront__inventory_sync).Statement : s.Sid] == ["StartIngestion", "WatchIngestion"]
    error_message = "The state-machine pipeline's policy lets Airflow start and watch its executions."
  }

  assert {
    condition = (
      [for t in yamldecode(output.dags.shopfront__refunds_export).shopfront__refunds_export.tasks : t.task_id if t.task_id == "ingest"] == ["ingest"]
      && contains(yamldecode(output.dags.shopfront__refunds_export).shopfront__refunds_export.tags, "bronze:custom")
    )
    error_message = "refunds_export ingests through the function its package deploys, tagged bronze:custom."
  }

  assert {
    condition     = toset(keys(output.custom_ingest_role_policies)) == toset(["shopfront__refunds_export"]) && contains(flatten([for s in jsondecode(output.custom_ingest_role_policies.shopfront__refunds_export).Statement : s.Resource]), "arn:aws:s3:::test-lake/bronze/shopfront/refunds_export/*")
    error_message = "The package's role policy is an output for the IAM repo."
  }
}
