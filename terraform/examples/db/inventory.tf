# STEP 2 — the Postgres source "inventory": one data source for the access path, one pipeline
# per table. A pipeline is one table end to end (bronze, silver, schedules), so each table is
# changed, scheduled and run on its own.
#
#   data source  inventory        the database: its connection, the shared bronze function in
#                                 your VPC, the drain loop, the paged-snapshot and windowed-
#                                 backfill state machines, the ingest pool
#   pipeline     stock_movements  a cursor table, read in keyset pages: incremental every 15
#                                 minutes through the drain loop, and reloaded weekly as a paged
#                                 snapshot (many pages in parallel on a Step Functions state
#                                 machine); silver appends each event once
#   pipeline     warehouses       a snapshot table (no cursor): reloaded nightly; silver keeps
#                                 history (scd2) and cleans the free-text columns
#   pipeline     warehouses_keys  a keys pipeline: names warehouses as its target and finds the
#                                 rows the database hard-deletes (weekly keys snapshot, below)
#
# The database stores timestamps without a time zone, as Johannesburg wall-clock time.
#
# On apply the data source creates:
#   - the Lambda function bronze-db-inventory (the bronze_db image) in your VPC, shared by the
#     pipelines, with a security group whose egress reaches the database port
#   - a parallel function bronze-db-inventory-parallel for the paged snapshot and the windowed
#     backfill, which run many invocations at once
#   - the drain-loop, paged-snapshot and windowed-backfill state machines, their role and alarms
#   - its IAM role: S3 on bronze/inventory/, GetSecretValue on the secret the connection names
#   - the Airflow pool ingest__inventory (see outputs.tf) and an IAM policy for the Airflow role
#
# and each pipeline creates:
#   - the bronze config of its one table, rendered here and sent inline by its DAG (the
#     functions carry no config), and a second one under the dlt pipeline name
#     inventory__<table>_parallel that its DAG sends to the state machines
#   - its silver config, run by the platform's shared Glue job
#   - its DAG file dags/inventory__<table>.yaml in dag_bucket
#   - alarms on the bronze_db error metrics of its table (docs/deployment.md "Alarms")
#
# Nothing here is read from anywhere else: to add a table, add a pipeline block.
#
# One consequence of a pipeline per table: each has its own dlt pipeline name
# (inventory__stock_movements, ...), derived and never configurable. dlt keeps its cursor under
# that name, so moving a source from one pipeline per source to this layout starts every cursor
# fresh, from initial_value. A pipeline you rename or recreate does the same.

module "inventory" {
  source = "../../modules/data_source"

  # db: a relational database source (the bronze_db function). The kind decides which
  # connection (`connection`) and which function image apply; `db` below is required with it.
  kind = "db"

  # The id everything is named from: bronze/inventory/..., silver.inventory__<table>, DAGs
  # inventory__<table>, pool ingest__inventory. ^[a-z][a-z0-9_]*$, no "__".
  source_id = "inventory"

  lake = module.platform

  # Roles are off by default. Created here so the example applies on its own; production
  # passes existing ARNs from the IAM repo instead (docs/deployment.md "IAM"):
  #   existing_function_role_arn      = "arn:aws:iam::123456789012:role/bronze-db-inventory"
  #   existing_state_machine_role_arn = "arn:aws:iam::123456789012:role/bronze-inventory-states"
  create_function_role      = true
  create_state_machine_role = true

  # The pushed bronze_db image, pinned by digest (platform.tf); it is linux/amd64 only.
  # memory_mb defaults to 1024 for db.
  function = { image_uri = local.bronze_db_image_uri }

  # One ingestion against the database at a time, whichever table: the size of the Airflow
  # pool every pipeline's ingest task runs in (and the shared function's reserved concurrency).
  # A paged snapshot or windowed backfill holds one slot for its whole run; its pages run on
  # the parallel function, bounded by the state machine's max_concurrency below.
  max_concurrency = 1

  db = {
    # The functions run in these private subnets; they need a path to S3, Secrets Manager and
    # CloudWatch (VPC endpoints or NAT) as well as to the database.
    vpc_id      = var.vpc_id
    subnet_ids  = var.subnet_ids
    cidr_blocks = var.db_cidr_blocks # the database, for the egress rule (port: connection.port)
    # Or a security group instead of CIDRs:  security_group_id = "sg-0123456789abcdef0"
  }

  # The paged-snapshot state machine: a run with page_size (stock_movements' weekly_full below)
  # reads the table in pages of that many rows, in parallel. Pages in flight at once (default 4):
  # bounds the load on the database.
  snapshot_state_machine = { max_concurrency = 4 }

  # The windowed-backfill state machine: trigger a pipeline's DAG with mode=backfill and
  # windows=12 to re-read its cursor's whole range in 12 parallel windows, then run silver.
  backfill_state_machine = { max_concurrency = 4 }

  alarm_actions = [aws_sns_topic.alarms.arn]
  dag_bucket    = var.dag_bucket

  # The connection, shared by every table (docs/db/configuration.md). Terraform adds
  # bucket_url (the lake's bronze root) and dataset_name (the source_id) to each pipeline's
  # config, so bronze lands at bronze/inventory/<table>/year=/month=/day=/mode=/. Bronze is
  # typed Parquet with the database's column names.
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
}

# --- stock_movements: incremental plus a weekly paged snapshot, appended once ---------------
module "inventory_stock_movements" {
  source = "../../modules/pipeline"

  data_source = module.inventory
  name        = "stock_movements" # the bronze table, silver.inventory__stock_movements and the DAG inventory__stock_movements

  # Bronze: one entry of the config's tables (docs/db/configuration.md), without its name.
  bronze = {
    standard = {
      schema      = "public" # where it lives, spelled as in the database
      table       = "stock_movements"
      primary_key = ["movement_id"]
      batch_size  = 50000 # rows per Arrow batch; postgres implies ConnectorX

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
    }
  }

  # Silver: a typed Iceberg table (docs/silver/configuration.md), run by the platform's shared
  # Glue job. source_id, table and kind are filled in. db columns: `source` is the bronze
  # (= database) column name; `type` only to cast.
  silver = {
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

  # The main schedule. The DAG inventory__stock_movements is: ingest_needed -> ingest_route ->
  # ingest | ingest_loop | ingest_snapshot | ingest_windows -> silver__stock_movements. It
  # also runs by hand (docs/orchestration/airflow.md): mode = backfill with window_start and
  # window_end, or with windows for a windowed backfill; mode = full with page_size for a
  # paged snapshot.
  schedule = {
    cron = "*/15 * * * *" # Airflow cron or preset, in `timezone` (default UTC)
    mode = "incremental"  # only a table with a cursor runs this mode
    loop = true           # ingest through the drain loop until caught up
  }

  # More schedules for the same table. Each is a small trigger DAG
  # inventory__stock_movements__<key> that starts the main DAG with its mode (and page_size).
  # The main DAG runs one run at a time, so the weekly snapshot queues behind an incremental
  # run in progress: the table never ingests twice at once.
  extra_schedules = {
    weekly_full = {
      cron = "0 4 * * 0"
      mode = "full"
      # page_size makes this a paged snapshot: plan -> Map over pages -> finalize, on the
      # parallel function under the dlt pipeline name inventory__stock_movements_parallel.
      # Silver uses the snapshot only once finalize has written its manifest.
      page_size = 500000
    }
  }
}

# --- warehouses: a snapshot, history kept -------------------------------------------------
module "inventory_warehouses" {
  source = "../../modules/pipeline"

  data_source = module.inventory
  name        = "warehouses"

  # A snapshot table: no cursor, read whole on every (full) run.
  bronze = {
    standard = {
      schema      = "public"
      table       = "warehouses"
      primary_key = ["warehouse_id"]
    }
  }

  silver = {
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

  schedule = {
    cron     = "0 1 * * *"
    mode     = "full"                # a full reload; the only mode a snapshot table runs
    timezone = "Africa/Johannesburg" # the schedule's zone; bronze dates stay UTC
  }
}

# --- warehouses_keys: finds the rows the source hard-deletes -------------------------------
# The database deletes rows from warehouses without recording it, and incremental or full runs
# of warehouses cannot see a row that is simply gone. A keys pipeline can: it names its target,
# and a schedule, and nothing else (docs/silver/design.md S13).
#
#   bronze  a full landing of only the target's key columns (warehouse_id), with the target's
#           table, schema, where and backend, on the same data source and ingest pool
#   silver  tombstones every key that is live in silver.inventory__warehouses and missing from
#           the snapshot, with the target's key cleaning and snapshot_guard; it writes no table
#           of its own, and its silver task runs in the target's silver pool, so the two never
#           write the table at once
#
# Rules the target must meet (each is a validation on keys_of): a standard db ingestion with a
# table (no query), shared-job silver in write mode scd2, and no integer cursor. A key that is
# recreated comes back through the target's own run. data_source, bronze and silver are taken
# from the target: setting them here is an error.
module "inventory_warehouses_keys" {
  source = "../../modules/pipeline"

  keys_of = module.inventory_warehouses
  name    = "warehouses_keys" # the bronze folder and DAG inventory__warehouses_keys

  # A keys snapshot is a full landing: mode = "full" is the only mode a keys schedule takes.
  schedule = {
    cron = "0 3 * * 0" # weekly, before the week's first nightly warehouses run
    mode = "full"
  }
}
