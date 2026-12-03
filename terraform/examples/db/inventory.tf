# STEP 2 — the Postgres source "inventory": everything about it is in this one module block.
#
#   stock_movements  a cursor table, read in keyset pages: incremental every 30 minutes through
#                    the drain loop, and reloaded weekly as a paged snapshot (many pages in
#                    parallel on a Step Functions state machine); silver appends each event once
#   warehouses       a snapshot table (no cursor): reloaded nightly; silver keeps history (scd2)
#                    and cleans the free-text columns
#
# The database stores timestamps without a time zone, as Johannesburg wall-clock time.
#
# On apply this creates:
#   - the Lambda function bronze-db-inventory (the bronze_db image) in your VPC, its config in
#     CONFIG_JSON, rendered from `config` below, with a security group whose egress reaches the
#     database port
#   - a parallel function bronze-db-inventory-parallel (pipeline_name inventory_parallel) for
#     the paged snapshot and the windowed backfill, which run many invocations at once
#   - the drain-loop, paged-snapshot and windowed-backfill state machines, their role and alarms
#   - one silver config per `silver` entry, run by the platform's shared Glue job
#   - the DAG file dags/inventory.yaml in dag_bucket, from `schedules`
#
# Nothing here is read from anywhere else: to add a table, add it to config.tables, its silver
# entry and its schedule group, all in this file.

module "inventory" {
  source = "../../modules/legacy_pipeline"

  # db: a relational database source (the bronze_db function): the config has `tables`, and
  # the `db` object below is required.
  kind = "db"

  # The id everything is named from: bronze/inventory/..., silver.inventory__<table>, DAGs
  # inventory__<group>, pool silver__inventory.
  source_id = "inventory"

  lake = module.platform

  # Roles are off by default. Created here so the example applies on its own; production
  # passes existing ARNs from the IAM repo instead (docs/deployment.md "IAM"):
  #   existing_function_role_arn      = "arn:aws:iam::123456789012:role/bronze-db-inventory"
  #   existing_state_machine_role_arn = "arn:aws:iam::123456789012:role/bronze-inventory-states"
  create_function_role      = true
  create_state_machine_role = true

  # The bronze_db image is linux/amd64 only. memory_mb defaults to 1024 for db.
  function = { image_uri = "${module.platform.db_repository_url}:${var.image_tag}" }

  db = {
    # The functions run in these private subnets; they need a path to S3, Secrets Manager and
    # CloudWatch (VPC endpoints or NAT) as well as to the database.
    vpc_id      = var.vpc_id
    subnet_ids  = var.subnet_ids
    cidr_blocks = var.db_cidr_blocks # the database, for the egress rule (port: connection.port)
    # Or a security group instead of CIDRs:  security_group_id = "sg-0123456789abcdef0"

    # The windowed-backfill state machine: trigger inventory__manual with mode=backfill and
    # windows=12 to re-read the cursor's whole range in 12 parallel windows, then run silver.
    backfill_state_machine = true
    # Pages / windows in flight at once (default 4 each): bounds the load on the database.
    snapshot_max_concurrency = 4
    backfill_max_concurrency = 4
  }

  alarm_actions = [aws_sns_topic.alarms.arn]
  dag_bucket    = var.dag_bucket

  # --- Bronze: the bronze_db config (docs/db/configuration.md) ---------------------------
  # Terraform sets bucket_url and dataset_name (= "inventory"). Bronze is typed Parquet with
  # the database's column names.
  config = {
    pipeline_name = "inventory" # state identity: never change it on a running source

    connection = {
      dialect = "postgres"
      # The host differs per environment, so it comes from the secret too: each account's
      # secret holds its own host.
      host     = { secret_id = "ingest/inventory", key = "host" }
      port     = 5432 # also opens the function's security group egress to this port
      database = "inventory"
      # Secret references, resolved at run time. Terraform grants GetSecretValue on this secret.
      username       = { secret_id = "ingest/inventory", key = "username" }
      password       = { secret_id = "ingest/inventory", key = "password" }
      driver_options = { sslmode = "require" }
      # Timestamp columns without a time zone hold Johannesburg time: cursor bounds are
      # converted to it. The data itself lands as it is; silver converts it (source_timezone).
      naive_timezone = "Africa/Johannesburg"
    }

    defaults = { batch_size = 50000 } # rows per Arrow batch; postgres implies ConnectorX

    tables = [
      {
        name        = "stock_movements" # the bronze table name, and silver.inventory__stock_movements
        schema      = "public"          # where it lives, spelled as in the database
        table       = "stock_movements"
        primary_key = ["movement_id"]

        # A cursor makes this an incremental table: each run reads rows with moved_at past the
        # last run's high-water mark. Without `cursor` a table is a snapshot (mode=full only).
        cursor = {
          column        = "moved_at"
          type          = "timestamp"
          initial_value = "2024-01-01T00:00:00Z"
          lag           = 120 # re-read the last 2 minutes each run, for late commits; silver
          # deduplicates on key + cursor
        }

        # Keyset pages (ORDER BY moved_at, movement_id): a run can stop between pages when its
        # time budget ends and the drain loop continues. The default "stream" cannot stop early.
        chunking = {
          strategy  = "keyset"
          order_by  = ["moved_at", "movement_id"] # the cursor column first, then the primary key
          page_size = 100000
        }
      },
      {
        # A snapshot table: no cursor, read whole on every (full) run.
        name        = "warehouses"
        schema      = "public"
        table       = "warehouses"
        primary_key = ["warehouse_id"]
      },
    ]
  }

  # --- Silver: one typed Iceberg table per entry (docs/silver/configuration.md) ----------
  # db columns: `source` is the bronze (= database) column name; `type` only to cast.
  silver = {
    stock_movements = {
      config = {
        columns = [
          { name = "movement_id", source = "movement_id" },
          { name = "sku", source = "sku", trim = true, case = "upper" },
          { name = "warehouse_id", source = "warehouse_id" },
          { name = "quantity", source = "quantity" },
          # Free-text reason codes: normalise, then fold the legacy codes onto the current ones.
          { name = "reason", source = "reason", trim = true, case = "lower", map = { rcv = "received", shp = "shipped" } },
          # Naive Johannesburg time in the database: stored as UTC in silver.
          { name = "moved_at", source = "moved_at", type = "timestamp", source_timezone = "Africa/Johannesburg" },
        ]
        key    = ["movement_id"]
        cursor = "moved_at"
        # Events, never updated: each key + cursor is inserted once, so the rows `lag` re-reads
        # into bronze are not inserted twice.
        write_mode = "append"

        # Glue sizing for this table's runs (default G.1X, 2 workers, 60 min).
        glue = { worker_type = "G.1X", workers = 4, timeout_min = 90 }
      }
    }

    warehouses = {
      config = {
        # For every string column unless it says otherwise: trim, and the placeholders to null.
        string_cleaning = { trim = true, null_if = ["N/A", "-"] }

        columns = [
          { name = "warehouse_id", source = "warehouse_id" },
          { name = "code", source = "code", case = "upper" },
          { name = "name", source = "name" },
          { name = "region", source = "region", case = "lower", map = { gauteng = "gp", "western cape" = "wc" } },
          # Multi-line text: keep its line breaks (trim would turn them into spaces).
          { name = "address", source = "address", trim = false },
          # Stored as text "dd/MM/yyyy", with "00/00/0000" for unknown.
          { name = "opened_on", source = "opened_on", type = "date", format = "dd/MM/yyyy", null_if = ["00/00/0000"] },
          { name = "updated_at", source = "updated_at", type = "timestamp", source_timezone = "Africa/Johannesburg" },
        ]
        key    = ["warehouse_id"]
        cursor = "updated_at"
        # write_mode left out: scd2 (the default), so a renamed warehouse keeps its old name in
        # history (_valid_from/_valid_to).
      }
    }
  }

  # --- Schedules: one Airflow DAG per group, named inventory__<group> --------------------
  # inventory__manual (no schedule) is added because stock_movements has a cursor: trigger it
  # by hand for backfills and re-runs (docs/orchestration/airflow.md).
  schedules = {
    incremental = {
      mode     = "incremental" # only tables with a cursor
      tables   = ["stock_movements"]
      schedule = "*/30 * * * *"
      loop     = true # ingest through the drain loop until caught up
    }
    nightly_full = {
      mode     = "full"
      tables   = ["warehouses"]
      schedule = "0 1 * * *"
      timezone = "Africa/Johannesburg" # the schedule's zone; bronze dates stay UTC
    }
    weekly_full = {
      # page_size makes this a paged snapshot: plan -> Map over pages -> finalize on the
      # parallel function. One table, mode full, no loop. Silver uses the snapshot only once
      # finalize has written its manifest.
      mode      = "full"
      tables    = ["stock_movements"]
      schedule  = "0 4 * * 0"
      page_size = 500000
    }
  }
}
