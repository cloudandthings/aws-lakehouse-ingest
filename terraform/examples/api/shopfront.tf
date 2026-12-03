# STEP 2 — the API source "shopfront": everything about it is in this one module block.
#
#   orders     incremental, sorted oldest first: every 15 minutes through the drain loop;
#              silver keeps history (scd2) and cleans the API's messy values
#   products   a snapshot endpoint: reloaded in full daily; silver keeps the latest (scd1)
#   customers  a snapshot endpoint, reloaded with products; its silver runs on this source's
#              own custom Glue job (glue/shopfront_customers.py)
#
# On apply this creates:
#   - the Lambda function bronze-api-shopfront (the bronze_api image), its config in the
#     CONFIG_JSON environment variable, rendered from `config` below
#   - its IAM role: S3 on bronze/shopfront/, GetSecretValue on the secret `config` names
#   - the drain-loop state machine (orders is incremental), its role and alarms
#   - one silver config per `silver` entry, run by the platform's shared Glue job, and the
#     custom job silver-shopfront for customers
#   - the DAG file dags/shopfront.yaml in dag_bucket, from `schedules`
#
# Nothing here is read from anywhere else: to add a table, add a resource to config.resources,
# its silver entry and its schedule group, all in this file.

module "shopfront" {
  source = "../../modules/legacy_pipeline"

  # api: a REST API source (the bronze_api function). The kind decides the config's shape
  # (`resources`) and which of the `api` / `db` objects applies.
  kind = "api"

  # The id everything is named from: bronze/shopfront/..., silver.shopfront__<table>, DAGs
  # shopfront__<group>, pool silver__shopfront. ^[a-z][a-z0-9_]*$, no "__".
  source_id = "shopfront"

  lake = module.platform

  # Roles are off by default. Created here so the example applies on its own; production
  # passes existing ARNs from the IAM repo instead (docs/deployment.md "IAM"):
  #   existing_function_role_arn      = "arn:aws:iam::123456789012:role/bronze-api-shopfront"
  #   existing_state_machine_role_arn = "arn:aws:iam::123456789012:role/bronze-shopfront-states"
  create_function_role      = true
  create_state_machine_role = true

  # The function's settings have defaults (terraform/README.md); image_uri is the only one you
  # must give. memory_mb is raised here for an API whose largest page needs more than the
  # api default of 1536 (docs/deployment.md "Memory sizing").
  function = {
    image_uri = "${module.platform.api_repository_url}:${var.image_tag}"
    memory_mb = 2048
  }
  api = { architecture = var.architecture } # must match the platform the image was built for

  alarm_actions = [aws_sns_topic.alarms.arn]
  dag_bucket    = var.dag_bucket

  # --- Bronze: the bronze_api config (docs/api/configuration.md) -------------------------
  # Terraform sets bucket_url (the lake's bronze root) and dataset_name (the source_id), so
  # bronze lands at bronze/shopfront/<resource>/year=/month=/day=/mode=/.
  config = {
    # State identity: dlt stores its cursor under this name. Never change it on a running
    # source, or the next run starts again from initial_value.
    pipeline_name = "shopfront"

    client = {
      # Differs per environment (sandbox in dev), so it is a variable: see variables.tf.
      base_url = var.shopfront_base_url
      # How to get the next page; a resource may override it (products below).
      paginator = { type = "json_link", next_url_path = "links.next" }
      # Never put a token here. {secret_id, key} is read from Secrets Manager at run time, and
      # Terraform grants the function GetSecretValue on exactly this secret.
      auth = {
        type  = "bearer"
        token = { secret_id = "ingest/shopfront", key = "api_token" }
      }
    }

    resources = [
      {
        name         = "orders"            # the bronze table name, and silver.shopfront__orders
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
          sorted_ascending = true # oldest first: allows split loading, so the group can loop
        }
      },
      {
        # Snapshot resources: no `incremental`, so every run reads the whole list.
        name         = "products"
        path         = "catalog/products"
        paginator    = { type = "single_page" } # overrides the client's: one response, no next link
        records_path = "items"
        id_path      = "sku"
      },
      {
        name         = "customers"
        path         = "customers"
        records_path = "data"
        id_path      = "id"
      },
    ]
  }

  # --- Silver: one typed Iceberg table per entry (docs/silver/configuration.md) ----------
  # The key is the bronze resource name. source_id, table and kind are filled in. api columns:
  # `path` is a JSONPath into the record's verbatim JSON, `type` its Spark type.
  silver = {
    orders = {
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

    products = {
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

    customers = {
      # custom = true: this table runs on the source's own Glue job (custom_job below), not
      # the shared one. It still gets this config, the shared job's arguments and the shared
      # library. Use it for what config cannot express (docs/silver/configuration.md "Where
      # config stops"): here, merging duplicate customers by e-mail needs other rows.
      custom = true
      config = {
        columns = [
          { name = "customer_id", path = "$.id", type = "string" },
          { name = "email", path = "$.email", type = "string", trim = true, case = "lower" },
          { name = "name", path = "$.name", type = "string", trim = true },
        ]
        key = ["customer_id"]
      }
    }
  }

  # The Glue job for tables with custom = true: named silver-shopfront by default, uploaded
  # under the lake's artifacts/, run with the lake's Glue role and defaults.
  custom_job = {
    script = "${path.module}/glue/shopfront_customers.py"
  }

  # --- Schedules: one Airflow DAG per group, named shopfront__<group> --------------------
  # Each DAG: ingest_needed -> ingest (the Lambda or a state machine) -> one silver task per
  # table. shopfront__manual (no schedule) is added because orders is incremental: trigger it
  # by hand for backfills and re-runs (docs/orchestration/airflow.md).
  schedules = {
    incremental = {
      mode     = "incremental" # only incremental resources
      tables   = ["orders"]
      schedule = "*/15 * * * *" # Airflow cron or preset, in `timezone` (default UTC)
      loop     = true           # ingest through the drain loop: re-invoke until caught up.
      # Needs sorted_ascending on every resource of the group.
    }
    daily_full = {
      mode     = "full" # a full reload; the only mode a snapshot resource runs
      tables   = ["products", "customers"]
      schedule = "0 2 * * *"
      timezone = "Africa/Johannesburg" # the schedule's zone; bronze dates stay UTC
    }
  }
}
