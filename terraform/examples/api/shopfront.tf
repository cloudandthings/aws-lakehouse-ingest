# STEP 2 — the API source "shopfront": one data source for the access path, one pipeline per
# table. A pipeline is one table end to end (bronze, silver, schedule), so each table is
# changed, scheduled and run on its own.
#
#   data source  shopfront      the REST API: its client (base URL, auth), the shared bronze
#                               function and drain loop, the ingest pool
#   pipeline     orders         incremental, sorted oldest first: every 15 minutes through the
#                               drain loop; silver keeps history (scd2) and cleans messy values
#   pipeline     products       a snapshot endpoint: reloaded in full daily; silver keeps the
#                               latest (scd1); its DAG is our own Python file
#                               (dags/shopfront__products.py), around the standard tasks
#   pipeline     customers      a snapshot endpoint, reloaded daily; its silver runs on its own
#                               custom Glue job (glue/shopfront_customers.py)
#   pipeline     orders_export  custom ingestion: a signed export endpoint the shared function
#                               cannot call, ingested hourly by your own Lambda function
#   pipeline     refunds_export custom ingestion from a zip: a migrated Lambda the pipeline
#                               deploys itself, on a role your IAM repo owns
#
# On apply the data source creates:
#   - the Lambda function bronze-api-shopfront (the bronze_api image), shared by the pipelines
#   - its IAM role: S3 on bronze/shopfront/, GetSecretValue on the secret the client names
#   - the drain-loop state machine, its role and alarms
#   - the Airflow pool ingest__shopfront (see outputs.tf) and an IAM policy for the Airflow role
#
# and each pipeline creates:
#   - the bronze config of its one table, rendered here and sent inline by its DAG: the function
#     itself carries no config
#   - its silver config (run by the platform's shared Glue job), or for customers its own Glue
#     job silver-shopfront-customers
#   - for orders_export, nothing for the function itself: only an IAM policy letting Airflow
#     invoke it
#   - for refunds_export, the function ingest-shopfront-refunds_export from its zip (log group,
#     error alarm), and the IAM policy its role needs as an output (nothing is attached to it)
#   - its DAG file dags/shopfront__<table>.yaml in dag_bucket (for products, the custom DAG
#     dags/shopfront__products.py and its spec dags/shopfront__products.json instead)
#
# Nothing here is read from anywhere else: to add a table, add a pipeline block.
#
# One consequence of a pipeline per table: each has its own dlt pipeline name
# (shopfront__orders, ...), derived and never configurable. dlt keeps its cursor under that
# name, so moving a source from one pipeline per source to this layout starts every cursor
# fresh, from initial_value. A pipeline you rename or recreate does the same.

module "shopfront" {
  source = "../../modules/data_source"

  # api: a REST API source (the bronze_api function). The kind decides which connection
  # (`client`) and which function image apply.
  kind = "api"

  # The id everything is named from: bronze/shopfront/..., silver.shopfront__<table>, DAGs
  # shopfront__<table>, pool ingest__shopfront. ^[a-z][a-z0-9_]*$, no "__".
  source_id = "shopfront"

  lake = module.platform

  # Roles are off by default. Created here so the example applies on its own; production
  # passes existing ARNs from the IAM repo instead (docs/deployment.md "IAM"):
  #   existing_function_role_arn      = "arn:aws:iam::123456789012:role/bronze-api-shopfront"
  #   existing_state_machine_role_arn = "arn:aws:iam::123456789012:role/bronze-shopfront-states"
  create_function_role      = true
  create_state_machine_role = true

  # The shared function's settings have defaults (terraform/README.md); image_uri is the only
  # one you must give: the pushed image, pinned by digest (platform.tf). memory_mb is raised here for an API whose largest page needs more than
  # the api default of 1536 (docs/deployment.md "Memory sizing"). architecture must match the
  # platform the image was built for.
  function = {
    image_uri    = local.bronze_api_image_uri
    memory_mb    = 2048
    architecture = var.architecture
  }

  # One ingestion against the API at a time, whichever table: the size of the Airflow pool
  # every pipeline's ingest task runs in (and the function's reserved concurrency).
  max_concurrency = 1

  alarm_actions = [aws_sns_topic.alarms.arn]
  dag_bucket    = var.dag_bucket

  # The client, shared by every table (docs/api/configuration.md). Terraform adds bucket_url
  # (the lake's bronze root) and dataset_name (the source_id) to each pipeline's config, so
  # bronze lands at bronze/shopfront/<table>/year=/month=/day=/mode=/.
  client = {
    # Differs per environment (sandbox in dev), so it is a variable: see variables.tf.
    base_url = var.shopfront_base_url
    # How to get the next page; a pipeline may override it (products below).
    paginator = { type = "json_link", next_url_path = "links.next" }
    # Never put a token here. {secret_id, key} is read from Secrets Manager at run time, and
    # Terraform grants the function GetSecretValue on exactly this secret.
    auth = {
      type  = "bearer"
      token = { secret_id = "ingest/shopfront", key = "api_token" }
    }
  }
}

# --- orders: incremental, history kept ---------------------------------------------------
module "shopfront_orders" {
  source = "../../modules/pipeline"

  data_source = module.shopfront
  name        = "orders" # the bronze table, silver.shopfront__orders and the DAG shopfront__orders

  # Bronze: one entry of the config's resources (docs/api/configuration.md), without its name.
  bronze = {
    standard = {
      path         = "orders"            # GET <base_url>orders
      params       = { page_size = 250 } # static query parameters
      records_path = "data"              # where the list of records is in the response body
      id_path      = "id"                # each record's id, kept beside its verbatim JSON

      # An incremental cursor makes this an incremental resource: each run asks only for
      # records changed since the last run. Without it a resource is a snapshot (mode=full only).
      incremental = {
        cursor_path      = "updated_at"           # field in each record holding its change time
        initial_value    = "2024-01-01T00:00:00Z" # where the very first run starts
        start_param      = "updated_since"        # query parameters the API filters on
        end_param        = "updated_before"
        param_format     = "iso8601_z"
        sorted_ascending = true # oldest first: allows split loading, so the schedule can loop
        # max_future_s = 86400  # the default: a cursor more than a day past the run start (a
        #                       # 9999-12-31 sentinel) lands with error set and never becomes the cursor
      }
    }
  }

  # Silver: a typed Iceberg table (docs/silver/configuration.md), run by the platform's shared
  # Glue job. source_id, table and kind are filled in. api columns: `path` is a JSONPath into
  # the record's verbatim JSON, `type` its Spark type.
  silver = {
    config = {
      # Applies to every string column unless the column says otherwise: trim (all Unicode
      # spaces, BOMs, control characters) and turn the API's placeholders into null.
      string_cleaning = { trim = true, null_if = ["", "N/A"] }

      columns = [
        { name = "order_id", path = "$.id", type = "string" },
        { name = "customer_id", path = "$.customer.id", type = "string" },
        # Mixed case and two spellings in the wild: lower-case, then map onto one.
        { name = "status", path = "$.status", type = "string", case = "lower", map = { canceled = "cancelled" } },
        # The API sends "R 1,234.50": strip everything but digits and the point before the cast.
        { name = "total", path = "$.totals.grand", type = "decimal(18,2)", expr = "regexp_replace(total, '[^0-9.]', '')" },
        { name = "currency", path = "$.totals.currency", type = "string", case = "upper" },
        # Local wall-clock text without an offset: parse the pattern, read it as Johannesburg
        # time, store UTC.
        { name = "placed_at", path = "$.placed_at", type = "timestamp", format = "dd/MM/yyyy HH:mm", source_timezone = "Africa/Johannesburg" },
        # Milliseconds since the epoch (UTC by definition).
        { name = "paid_at", path = "$.payment.paid_at_ms", type = "timestamp", format = "epoch_ms" },
        { name = "updated_at", path = "$.updated_at", type = "timestamp" },
      ]

      key        = ["order_id"] # business key: one current row per order
      cursor     = "updated_at" # newest version wins; with scd2 also each version's _valid_from
      write_mode = "scd2"       # keep history (_valid_from/_valid_to); the default

      # Glue sizing for this table's runs (default G.1X, 2 workers, 60 min).
      glue = { worker_type = "G.1X", workers = 4, timeout_min = 90 }
    }
  }

  # This table's own schedule. The DAG shopfront__orders is: ingest_needed -> ingest (the
  # drain loop here) -> silver__orders. It also runs by hand (docs/orchestration/airflow.md):
  # trigger it with mode = backfill for backfills and re-runs.
  schedule = {
    cron = "*/15 * * * *" # Airflow cron or preset, in `timezone` (default UTC)
    mode = "incremental"  # only an incremental resource runs this mode
    loop = true           # ingest through the drain loop: re-invoke until caught up.
    # Needs sorted_ascending on the resource.
  }
}

# --- products: a snapshot, latest version only --------------------------------------------
module "shopfront_products" {
  source = "../../modules/pipeline"

  data_source = module.shopfront
  name        = "products"

  # A snapshot resource: no `incremental`, so every run reads the whole list.
  bronze = {
    standard = {
      path         = "catalog/products"
      paginator    = { type = "single_page" } # overrides the client's: one response, no next link
      records_path = "items"
      id_path      = "sku"
    }
  }

  silver = {
    config = {
      columns = [
        { name = "sku", path = "$.sku", type = "string", trim = true, case = "upper" },
        { name = "title", path = "$.title", type = "string", trim = true },
        { name = "list_price", path = "$.price.list", type = "decimal(18,2)" },
        { name = "active", path = "$.active", type = "boolean" },
      ]
      key        = ["sku"]
      write_mode = "scd1" # reference data: keep only the latest version of each product
    }
  }

  schedule = {
    cron     = "0 2 * * *"
    mode     = "full"                # a full reload; the only mode a snapshot resource runs
    timezone = "Africa/Johannesburg" # the schedule's zone; bronze dates stay UTC
  }

  # A custom DAG instead of the generated YAML (docs/orchestration/airflow.md "A custom DAG"):
  # the file rebuilds the standard tasks from the spec Terraform writes beside it and waits for
  # the catalog to be published before ingesting. Its DAG id must stay shopfront__products;
  # `mise run tf:configs` checks it. Everything else (function, silver, pools, policy) is as for
  # any pipeline.
  dag = { custom = "${path.module}/dags/shopfront__products.py" }
}

# --- customers: a snapshot with a custom silver job ---------------------------------------
locals {
  # The silver config the custom job reads (--pipeline_config). A custom job gets whatever
  # object you give, so source_id, table and kind are spelled out here, not filled in.
  customers_silver_config = {
    source_id = "shopfront"
    table     = "customers"
    kind      = "api"
    columns = [
      { name = "customer_id", path = "$.id", type = "string" },
      { name = "email", path = "$.email", type = "string", trim = true, case = "lower" },
      { name = "name", path = "$.name", type = "string", trim = true },
    ]
    key = ["customer_id"]
  }
}

module "shopfront_customers" {
  source = "../../modules/pipeline"

  data_source = module.shopfront
  name        = "customers"

  bronze = {
    standard = {
      path         = "customers"
      records_path = "data"
      id_path      = "id"
    }
  }

  # silver.custom instead of silver.config: this table runs on its own Glue job
  # silver-shopfront-customers, not the shared one. The job gets the same arguments, the
  # config below and the shared library (silver_glue.zip). Use it for what config cannot
  # express (docs/silver/configuration.md "Where config stops"): here, merging duplicate
  # customers by e-mail needs other rows.
  silver = {
    custom = {
      script = "${path.module}/glue/shopfront_customers.py"
      config = local.customers_silver_config
    }
  }

  schedule = {
    cron     = "0 2 * * *"
    mode     = "full"
    timezone = "Africa/Johannesburg"
  }
}

# --- orders_export: custom ingestion ---------------------------------------------------------
# The orders export endpoint signs every request with a per-request HMAC, which the shared
# function's client cannot do. So this table runs on a Lambda function you build and deploy
# yourself (nothing here builds it); the modules only invoke it. Custom ingestion is for
# authentication or pagination only: the function must land exactly what the shared function
# would (docs/bronze-contract.md "Custom ingestion"), so silver reads it like any api table.
module "shopfront_orders_export" {
  source = "../../modules/pipeline"

  data_source = module.shopfront
  name        = "orders_export"

  bronze = {
    custom = {
      # Your function. Its role, S3 access to bronze/shopfront/, secrets and networking are
      # yours too; Terraform grants only Airflow (output airflow_policies) invoke on it.
      function_arn = var.orders_export_function_arn
      # Your function's timeout: the DAG waits this long, plus a minute, for each invocation.
      timeout_s = 900
      # Anything your function needs, sent verbatim as the event's `config`. Secrets stay
      # references; resolving them is your function's job.
      config = {
        path        = "exports/orders"
        signing_key = { secret_id = "ingest/shopfront", key = "export_signing_key" }
      }
    }
  }

  silver = {
    config = {
      columns = [
        { name = "order_id", path = "$.id", type = "string" },
        { name = "status", path = "$.status", type = "string", case = "lower" },
        { name = "updated_at", path = "$.updated_at", type = "timestamp" },
      ]
      key        = ["order_id"]
      cursor     = "updated_at"
      write_mode = "scd1"
    }
  }

  # page_size and windows are not available: they need the shared function.
  schedule = {
    cron = "0 * * * *"
    mode = "incremental" # your function decides what each mode means
  }
}

# --- inventory_sync: custom ingestion on your own state machine ------------------------------
# Ingestion you already run as a Step Functions state machine (a migrated job, a fan-out over
# warehouses) is started as it is: the DAG starts an execution with the standard custom event
# as its input, deferred, in the ingest pool, and waits up to timeout_min; a succeeded execution
# is a finished ingestion. Draining, retries and anything else inside are the state machine's,
# so loop = true is rejected here. Bronze only (no silver).
module "shopfront_inventory_sync" {
  source = "../../modules/pipeline"

  data_source = module.shopfront
  name        = "inventory_sync"

  bronze = {
    custom = {
      # Yours, like its role and everything it calls. Terraform grants only Airflow
      # (output airflow_policies) StartExecution on it and DescribeExecution on its executions.
      state_machine_arn = var.inventory_sync_state_machine_arn
      # How long the DAG waits for the execution, in minutes.
      timeout_min = 180
      config = {
        warehouses = ["north", "south"]
      }
    }
  }

  schedule = {
    cron = "0 3 * * *"
    mode = "full"
  }
}

# --- refunds_export: custom ingestion from a zip ---------------------------------------------
# Migrated code: a zip Lambda that already exists. Give the pipeline the zip, its handler and
# runtime, and the role it runs as; it deploys ingest-shopfront-refunds_export (same log group,
# error alarm and invoke config as the shared functions) and its DAG invokes it exactly as it
# invokes a function_arn. Nothing is attached to the role: the custom_ingest_role_policies output
# is what your IAM repo grants it (bronze write on this table's folder, _dlt_loads, _manifests).
module "shopfront_refunds_export" {
  source = "../../modules/pipeline"

  data_source = module.shopfront
  name        = "refunds_export"

  bronze = {
    custom = {
      package = {
        zip_path   = "${path.module}/custom/refunds_export.zip" # a stub: your build output
        zip_sha256 = filebase64sha256("${path.module}/custom/refunds_export.zip")
        handler    = "app.handler"
        runtime    = "python3.13"
        role_arn   = var.refunds_export_role_arn
        # Optional: memory_mb (default 512), architecture (default arm64), environment, vpc.
      }
      # The function's timeout (at most 900): the DAG waits this long, plus a minute. Longer
      # runs need a state machine instead.
      timeout_s = 300
      config = {
        path = "exports/refunds"
      }
    }
  }

  silver = {
    config = {
      columns = [
        { name = "refund_id", path = "$.id", type = "string" },
        { name = "updated_at", path = "$.updated_at", type = "timestamp" },
      ]
      key        = ["refund_id"]
      cursor     = "updated_at"
      write_mode = "scd1"
    }
  }

  schedule = {
    cron = "0 2 * * *"
    mode = "incremental"
  }
}
