# Walkthrough: two sources, one environment

A complete deployment root for one environment with two sources, each laid out as a folder
per table (`config_dir`):

- **`shopfront`**: a REST API (bronze_api). `orders` is incremental every 15 minutes;
  `products` is reloaded in full daily.
- **`inventory`**: a Postgres database (bronze_db). `stock_movements` is incremental every
  30 minutes; `warehouses` is reloaded in full nightly.

For the concepts behind it, read [docs/terraform.md](../../../docs/terraform.md) first. This
folder is the hands-on part: open the files in the order below. Each one has comments
explaining what it does.

```
walkthrough/
  versions.tf, variables.tf          step 0: provider, per-environment inputs
  terraform.tfvars.example
  platform.tf                        step 1: the shared lake platform (once per environment)
  sources/                           step 2: what each source reads, table by table (YAML)
    shopfront/                       an API source
      bronze.yaml                      2a  source-level bronze config (client, auth)
      schedules.yaml                   2d  schedule groups -> Airflow DAGs
      tables/orders/bronze.yaml        2b  one endpoint (incremental)
      tables/orders/silver.yaml        2c  its typed silver table
      tables/products/...                  a snapshot endpoint
    inventory/                       a database source (same files, db flavour)
  shopfront.tf, inventory.tf         step 3: one module block per source, pointing at its folder
  outputs.tf                         step 4: what to inspect and hand over
  tests/plan.tftest.hcl              an offline plan of all of it (mocked AWS)
```

## Step 0: environment inputs

[versions.tf](versions.tf) and [variables.tf](variables.tf). One copy of this folder (one
state, one `terraform.tfvars`) is one environment. Only what differs between environments is
a variable. The sources themselves are the same everywhere.

## Step 1: the platform

[platform.tf](platform.tf). `module "platform"` creates what every source shares: the lake
bucket, the ECR repositories, the Glue `silver` database, the shared silver Glue job and
the maintenance job. Every source takes `lake = module.platform`.

## Step 2: a source's folder

Start with `sources/shopfront/` and read in the order 2a → 2d marked in the files:

1. `bronze.yaml`: how to reach the API (base URL, paginator, auth from Secrets Manager).
2. `tables/orders/bronze.yaml`: one endpoint. The **folder name is the table name**.
3. `tables/orders/silver.yaml`: the columns pulled out of each record into
   `silver.shopfront__orders`.
4. `schedules.yaml`: which tables run when. Each group becomes one DAG.

Then compare `sources/inventory/`: the same four kinds of file, with a database connection
instead of an HTTP client, and `schema`/`table`/`cursor` instead of `path`/`incremental`.

To add a table, add a folder with a `bronze.yaml` (and a `silver.yaml` if it should reach
silver), then name the table in a `schedules.yaml` group.

## Step 3: the module blocks

[shopfront.tf](shopfront.tf) and [inventory.tf](inventory.tf). Both use the one `pipeline`
module; `kind` (`"api"` or `"db"`) says which source it is. Each is about 20 lines:
`source_id`, `config_dir`, the platform, the `function` object (the image and function
settings) and, for the database, the `db` object (its network). The comment at the top of
each lists every AWS resource the block creates.

## Step 4: plan and inspect, without AWS

From the repo root:

```sh
mise run tf:test       # plans every example, this one included, against a mocked AWS provider
mise run tf:configs    # renders this folder's outputs, checks them with the Python config
                       # classes, and loads the DAGs into a local Airflow
```

To see the rendered documents yourself:

```sh
cd terraform/examples/walkthrough
terraform init -backend=false
terraform test -verbose          # prints the planned outputs: configs, silver_configs, dags
```

[outputs.tf](outputs.tf) explains each output. `configs.shopfront` is exactly the JSON the
Lambda receives in `CONFIG_JSON`. `dags.inventory` is the DAG file Airflow will load.

## Step 5: deploy for real (two-phase)

A Lambda cannot be created before its image is in ECR, and ECR is created by the platform.
So the first apply happens in two phases:

```sh
cd terraform/examples/walkthrough
cp terraform.tfvars.example terraform.tfvars   # edit; set up the backend in versions.tf
mise run silver:package                        # builds build/silver (glue_artifacts_dir)
terraform init
terraform apply -target=module.platform        # phase 1: bucket, ECR, Glue

tag=$(git rev-parse --short HEAD)
api=$(terraform output -raw api_repository_url)
db=$(terraform output -raw db_repository_url)
aws ecr get-login-password | docker login --username AWS --password-stdin "${api%%/*}"
mise run docker:build -t "$api:$tag" && docker push "$api:$tag"
mise run docker:build --db -t "$db:$tag" && docker push "$db:$tag"

terraform apply -var api_image_tag="$tag" -var db_image_tag="$tag"   # phase 2: everything else
```

After the apply, outside Terraform:

- **Secrets:** create `ingest/shopfront` (`api_token`) and `ingest/inventory` (`host`,
  `username`, `password`) in Secrets Manager.
- **Database:** allow output `function_security_group_ids.inventory` in the database's
  ingress.
- **Airflow:**
  - Create each pool in output `pools` with 1 slot.
  - Attach `airflow_policy_json` to the Airflow role.
  - Deploy `deploy/airflow/` once ([docs/orchestration/airflow.md](../../../docs/orchestration/airflow.md)).
- **Database check:** before the first scheduled run, invoke `bronze-db-inventory` with
  `{"mode": "validate"}` ([docs/db/preflight.md](../../../docs/db/preflight.md)).

From then on, any change to a YAML file or a `.tf` file is just `terraform apply`. It updates
the function's `CONFIG_JSON`, the silver configs and the DAG files. The next run uses them.
