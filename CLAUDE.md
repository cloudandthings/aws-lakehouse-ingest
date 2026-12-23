# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

`aws-lakehouse-ingest` lands REST API and relational database sources in an S3 lakehouse: dlt-based Lambdas (`bronze_api`, `bronze_db`) write bronze, `silver_glue` writes Iceberg silver, Airflow orchestrates, and Terraform deploys.

`bronze_api`: a dlt-based AWS Lambda that lands REST API records into an S3 bronze layer as Parquet, **one row per record, with the record's JSON text cut verbatim** from the response body (never parsed and re-serialised). A separate Spark/Glue job (`src/silver/`, entry `silver.job.main(argv)`) parses bronze into typed Iceberg silver tables.

Layout: Python code in `src/` (`bronze/common`, `bronze/api`, `bronze/db`, `silver`; import as `bronze.api` etc.), the Airflow DAG loader and callables in `src/orchestration/` (uploaded to the DAGs folder as files, not an importable package, so no `__init__.py`), the Lambda images in `src/images/<image>/` (`Dockerfile` and `requirements.lock`; packaging steps name the `src/` folders they take, never all of `src/`, so neither folder reaches the Glue zip, the wheel or an image), Terraform in `terraform/`, starting points for custom ingestion, silver and DAGs in `templates/` (copied by the client, tested by `tests/silver/test_custom_templates.py`; guide in `docs/custom.md`), the Python and bash helpers the mise tasks call in `.mise/helpers/` (never `.mise/lib/`: `lib/` is git-ignored), tests in `tests/` by component (`api/`, `db/`, `silver/`, `orchestration/`, `repo/` for docs/terraform consistency, `integration/`) with sample configs in `tests/fixtures/configs/{api,db,silver}/` (test data only: nothing deployed reads them). Component names stay the old ones wherever they are a deployed identity or prose: `bronze_api` = package `bronze.api`, `bronze_db` = `bronze.db`, `silver_glue` = `silver` (metric namespaces, logger names, Terraform module names, Lambda function names, `silver_glue.zip`). Container images are the exception: image tags and ECR repositories are `bronze-api` and `bronze-db`. Keep `src/bronze/__init__.py` empty (the Glue zip ships `bronze.common` without dlt). Test subfolders other than `tests/integration/` (whose tests import `.conftest`) have no `__init__.py` (a `tests/silver/__init__.py` would shadow the `silver` package), test file names stay unique, and no test folder is named after an installed package (hence `orchestration/`, not `airflow/`).

Documentation: README.md is the only documentation in the repo root besides this CLAUDE.md (overview, status, quick start, and a pointer to `docs/README.md`, the documentation guide); keep it that way. Everything else lives under `docs/`: `terraform.md` (orientation to `terraform/`, paired with the commented `terraform/examples/api/` and `terraform/examples/db/`; update them together when a module's shape changes), `data-engineering-concepts.md` (the DE patterns implemented and those deliberately not, each linking to its operator and design docs; update it when a change adds or drops one), `bronze-contract.md` (shared layout and what silver relies on), `custom.md` (the escape hatches: custom ingestion, silver and DAG, with the contract each must keep), `handoff.md` (what the IAM and Airflow teams provide, once and per data source or pipeline; each `data_source` has a `handoff` output), `deployment.md`, `testing.md`, `open-items.md`, `api/` (`configuration.md`, `runs.md`, `broken-responses.md`, `design.md`), `db/` (see below), `silver/` (`configuration.md`, `scd2.md` and `maintenance.md` operator docs for `silver_glue`, `design.md`), `orchestration/` (`airflow.md`, the operator doc for the `src/orchestration/` scaffolding and generated DAGs; `design.md`: Airflow orchestration and the lakehouse platform, built in `src/orchestration/` and `terraform/modules/` (public `lakehouse_platform`, `data_source` (one per access path to a source system, `kind = "api" | "db"`: connection, shared function, drain loop, state machines, roles, ingest pool) and `pipeline` (one per table: standard or custom bronze, zero or one standard or custom silver, a schedule plus extra schedules, one main DAG, generated or custom), over the `_internal/` components `bronze_api`, `bronze_db` (a data source's functions) and `dags` (one pipeline's spec, its DAG YAML or custom DAG file, Airflow policy), and the `_internal/` building blocks `lambda_function`, `drain_loop`, `states_role` and `glue_job`); read both design docs before changing silver or orchestration) and `background/` (the earlier feasibility study, background only). Operator docs state only what the code accepts; each package's `design.md` explains every design decision and the evidence behind it. Read `docs/api/design.md` before changing bronze_api behaviour. Put new docs in the topic file they belong to (or a new file under `docs/`, added to `docs/README.md`), not in README.

`bronze_db` is the sibling package for relational sources: typed Parquet with source column names, same bronze layout. Its operator spec is `docs/db/configuration.md`, `modes.md`, `preflight.md`, `errors.md` and `types.md`; its design record is `docs/db/design.md` (decisions D1–D12, spikes S1–S9), its engine research `docs/db/engines.md`, and `docs/db/kerberos.md` (research for the unimplemented Kerberos auth). Read `docs/db/design.md` before changing bronze_db behaviour. `tests/db/test_db_docs.py` fails when a config key, event key, mode, errorType or metric is missing from the four operator docs `configuration.md`, `modes.md`, `preflight.md`, `errors.md` (errors from the `## Errors` section of `errors.md`, server minimums from `preflight.md`'s table), so update them in the same change and keep those headings.

## Commands

Tooling (Python 3.13, uv, Temurin 21 for Spark, Terraform and tflint for `tf:*`, the AWS CLI for `docker:push`) is pinned in `mise.toml`. Tasks are bash scripts in `.mise/tasks/`; the path is the task name (`.mise/tasks/docker/build` → `docker:build`, `test/_default` → `test`). Add new tasks there as executable bash files with `#MISE description=...` headers (and `#USAGE` for flags). Don't add inline `[tasks]` to `mise.toml`.

```sh
mise install                               # tools
mise run setup                             # uv sync; --silver adds pyspark
mise run lint                              # ruff check (--fix). Code is NOT ruff-formatted: don't run `ruff format`
mise run test                              # all tests; Spark tests auto-skip without pyspark
mise run test:unit                         # no Spark/Java
mise run test:spark                        # installs silver group, runs Spark tests
mise run test tests/api/test_api_modes.py::test_name   # extra args go to pytest (also test:unit / test:spark / test:airflow)
mise run check                             # lint + test
mise run lock:check                        # fail on stale uv.lock or src/images/*/requirements.lock (CI runs it)
mise run silver:package                    # build/silver/silver_glue.zip (silver + bronze.common), silver_job.py, maintenance_job.py
mise run silver:args cfg.json --mode full --partition-date 2026-01-02   # print Glue job arguments
mise run bronze:check <bronze_root> <source_id> <table> <date> <mode> --kind api|db   # what silver would read (--json)
mise run docker:lock                       # regenerate src/images/bronze-{api,db}/requirements.lock from uv.lock (--api / --db: just one)
mise run docker:build                      # lock + both images (--api / --db: one, then -t tag, -p linux/arm64|linux/amd64; db is amd64 only)
mise run docker:smoke                      # build + invoke both images via Lambda Runtime Interface Emulator (--api / --db: one)
mise run docker:push --api-repo <url>      # build + push to ECR, print the tag for `terraform apply -var image_tag=` (--db-repo <url> for the db image, both for both; -t, -p)
mise run test:integration                  # bronze_db against docker-compose engines (-m integration; plain `test` skips them)
mise run test:integration --image          # same suite through the emulator in the db image (adds Oracle)
mise run test:integration --inside         # pytest inside the image on the compose network (Oracle ConnectorX spikes, Db2 off x86_64)
mise run test:integration --engines mssql  # limit engines; --keep leaves them up; --no-build reuses the image; -t tag
mise run bench                             # split benchmark
mise run tf                                # Terraform: tf:fmt (--fix), tf:validate, tf:test (mocked AWS), tf:lint, tf:configs; needs network, not in `check`
mise run tf:configs                        # validate every example's rendered bronze/silver configs and load its DAG YAML into a DagBag (airflow group, network)
mise run test:airflow                      # -m airflow: the DagBag tests in tests/orchestration/ (installs the airflow group: Airflow 3, dag-factory); its plain-Python tests run in `test`
mise run dev:cleanup                       # remove dev images, the colima mssql VM and .venv (mise tools stay); dry run unless --yes
mise run deploy:bootstrap --env dev        # first apply of a new environment: platform alone, then images, then everything (--auto-approve)
mise run release:build --env dev           # lock:check (fails on stale locks), silver:package, both images pushed to that env's ECR, digests printed
mise run deploy:plan --env dev             # terraform init against terraform/env/dev.s3.tfbackend, plan with env/dev.tfvars and the image tag
mise run deploy:apply --env dev            # the same, apply (--auto-approve in a pipeline); every delivery task takes -t tag and --dry-run
```

The delivery tasks (`release:build`, `deploy:*`) are what the client's own CI/CD calls; branches, releases and deploy workflows live in the client's repo, not here (docs/orchestration/design.md O20).

`terraform/` is the single root module the client applies (`terraform/*.tf`, one environment per `terraform/env/<env>.tfvars` and `<env>.s3.tfbackend`, O20), over the modules in `terraform/modules/`, with commented examples in `terraform/examples/` (see terraform/README.md). **A source's config is HCL in its `data_source` and `pipeline` module blocks, and nowhere else** (docs/orchestration/design.md O14, O16): the data source's `client` / `connection`, and each pipeline's `bronze`, `silver`, `schedule` and `extra_schedules` inline, one data source and its pipelines per `.tf` file; the modules read no config files, and the examples never `jsondecode(file(...))`. A pipeline's bronze config is rendered by Terraform and sent inline in each event by its DAG (the shared function has no `CONFIG_JSON`); the state machines forward it. Every input rule is a variable validation on the variable it is about (a validation cannot read a local derived from its own variable: spell the expression out over the variable). The drain loop is `_internal/drain_loop/templates/loop.asl.json.tftpl`, run by `tests/orchestration/test_drain_loop.py` through the ASL interpreter `tests/asl.py`. The db snapshot and windowed-backfill state machines are the `bronze_db` module's `templates/*.asl.json.tftpl`; `tests/db/test_db_asl.py` renders and runs them against the handler.

The three `config.py` files are the only config schema. Keep `tests/fixtures/configs/` valid for them (the tests load it); `tf:configs` validates what the examples render.

CI (`.github/workflows/ci.yml`, described in docs/testing.md#ci) only calls mise tasks; add a job by adding a task, listing the job in `CI OK`'s `needs` (the single required check on `main`); pull requests that change only docs or other non-code files skip jobs through the `changes` job's skip list.

`src/images/bronze-api/requirements.lock` and `src/images/bronze-db/requirements.lock` must be regenerated whenever dependencies change; the image installs with `--require-hashes` (`docker:build` does it automatically).

Tests need no network or AWS: `tests/conftest.py` runs an in-process fake REST API (`EventsAPI`, routable bytes overrides, 500s, auth checks) and uses a local directory as the bucket (`file://`). Silver Spark tests (`tests/silver/`, marker `spark`) run `silver.job.main` and `silver.maintenance` against a local Iceberg Hadoop catalog through the session-scoped `spark` fixture in `tests/conftest.py`; it skips without pyspark or without the Iceberg runtime jar, which `mise run test:spark` downloads once into `.cache/jars/` (network needed the first time; `ICEBERG_SPARK_RUNTIME_JAR` points elsewhere).

bronze_db unit tests (`tests/db/test_db_*.py`) run end to end on SQLite (a file in `tmp_path`) on both backends. `tests/integration/` needs Docker; SQL Server needs Rosetta on arm64, Db2 and its tests are x86_64 only (see docs/testing.md).

## Architecture

Request flow: `handler.handler` → `config.SourceConfig` / `RunRequest` → `pipeline.run_pipeline` → `source.make_resource` (one dlt resource per configured endpoint) → `envelope.envelope_records` → `split.split_records_parsed`.

- **`split.py`** — the core trick. Uses `json.JSONDecoder.raw_decode` to find record boundaries and slices the original text, so payload bytes are identical to what the vendor sent. Rejects duplicate records keys (json.loads would take the last, a naive scanner the first).
- **`envelope.py`** — drives `RESTClient.paginate` and turns each page into an Arrow table matching `RECORD_SCHEMA`. Yielding Arrow tables bypasses dlt's normaliser (no flattening/renaming/coercion). Implements the broken-response policy: unusable 2xx page → raw body written to `_quarantine/` via fsspec and `BrokenPageError` (whole run fails, nothing lands, cursor holds); bad individual record → row lands with `error` set and null cursor; invalid UTF-8 → single `payload_raw` row.
- **`source.py`** — builds dlt resources. Run mode (`incremental` / `full` / `backfill`) maps to `initial_value`/`end_value` on `dlt.sources.incremental` over the `updated_at_utc` column. Endpoints without `incremental` are snapshot resources (mode=full only).
- **`pipeline.py`** — portable core (handler is a thin wrapper so the same code could run on ECS). Calls `pipe.drop()` every invocation so state is always restored from the destination (warm container == cold start), through `state.bronze_filesystem`. Bronze path layout (`<name>/year=/month=/day=/mode=`) set via filesystem `layout` + `extra_placeholders={"mode": ...}`; the date comes from the event's `partition_date` (default: UTC today) through dlt's `current_datetime`, on every mode including backfills. Split loading (`add_limit(max_time=...)`) applies only in incremental mode when every resource is `sorted_ascending`.
- **`state.py`** — dlt's filesystem destination with `get_stored_state` overridden: state is restored only from the newest **completed load** (a `status = 0` `_dlt_loads` entry). dlt 1.32.0 writes the state file before the `_dlt_loads` entry and would otherwise restore an orphan state from a killed run, advancing the cursor past rows silver ignores. Orphan state files are ignored, never deleted. bronze_db has its own copy (D1).
- **`handler.py`** — loads config from env `CONFIG_JSON` (a standalone function; Terraform sets none), else inline `config` (what a deployed function gets, in every event), else `${CONFIG_URI}/${source_id}.json`, computes time budget from Lambda remaining time minus `SAFETY_MARGIN_S`, and unwraps `BrokenPageError` from dlt's `PipelineStepFailed` so it becomes the Lambda `errorType`.
- **`config.py`** — strict dataclasses; unknown keys are rejected. **`secrets.py`** resolves `{"env": ...}` / `{"secret_id": ...}` references in `client.auth` and `client.headers` (Secrets Manager values cached per container).

## bronze.common

`src/bronze/common/` holds what bronze_api and bronze_db share and that touches **no dlt internals** (docs/db/design.md D1): `config.strict_builder` (unknown-key-rejecting dataclass builder, raising the package's own `ConfigError`), `config.partition_date`, `layout` (`LAYOUT`, the bronze path template both Lambdas give dlt, and `partition_folder`, which silver_glue reads), `secrets` (`REF_KEYS`, `lookup`, the Secrets Manager cache, `clear_cache`), `handler` (`load_config`, `lambda_budget` with `SAFETY_MARGIN_S`/`MIN_BUDGET_S`, `find_in_chain`), `metrics` (`emit`, the CloudWatch Embedded Metric Format line both packages' metrics go through), `completeness` (stdlib only: the data-file name pattern, the `_dlt_loads`/`_manifests` folders, `needs_manifest`; silver's readers use it), `landing` (the landing writer for custom ingestion, pyarrow and fsspec only, and the manifest format `bronze.db.manifest` imports) and `check` (the reader behind `mise run bronze:check`). `tests/repo/test_bronze_contract.py` fails if any of it imports dlt. Both packages' `handler`/`config`/`secrets` are thin over it, and both Dockerfiles copy it into the image. Keep dlt-facing code out of it: a dlt behaviour one package relies on must never bind the other.

## Invariants and dlt gotchas (don't break these)

- **dlt is pinned at exactly 1.32.0.** The envelope relies on RESTClient internals: passing `hooks` replaces the default `raise_for_status` (the hook calls it itself), and every paginator parses via `response.json()`, which the hook swaps for stdlib `json` so pagination and splitting use one parser (simplejson rejects `NaN`; stdlib accepts it). Upgrading requires the full test suite plus the image smoke test.
- The `dlt.sources.incremental(...)` **must be the resource argument's default value** (hence `# noqa: B008`). Moving it into the function body silently disables state and filtering.
- requests' `JSONDecodeError` is not a `json.JSONDecodeError`; catch both.
- RESTClient turns a missing/`null` records key into an empty page with only a warning; `split.py` is what makes that a hard failure.
- Bronze is **append-only**. Never add `write_disposition="replace"` — it deletes the entire table folder including other `mode=` partitions.
- `pipeline_name`, `dataset_name`, `bucket_url` form the state identity; changing any silently restarts from `initial_value`.
- Both packages build their destination with their own `state.bronze_filesystem`, never dlt's `filesystem` directly: it is what restores state from completed loads only. `tests/api/test_api_state.py` pins the dlt write order and `get_stored_state` signature it relies on.
- Parquet compression is set via env `DATA_WRITER__COMPRESSION` (dlt default is snappy; we default to zstd).
- Silver completeness: a data file counts only if its `load_id` has a `status = 0` entry in `_dlt_loads`.

## bronze_db architecture

Request flow: `handler.handler` → `config.SourceConfig` / `RunRequest` → `pipeline.run_pipeline` → `preflight.preflight` → `source.make_resource` (one dlt resource per table) → `extract.read_connectorx` / `read_pyarrow` → Arrow batches with `_extracted_at` appended. `validate`, `plan` and `finalize` modes return before any extraction.

- **`config.py`** — strict dataclasses; `EVENT_KEYS` lists every event key, anything else is rejected. Default backend comes from the dialect alone (`default_backend`), never from runtime. `backend: sqlalchemy` is designed but not built, so it is rejected with `ConfigError`.
- **`dialects.py`** — the one per-engine table. Maps the config name (`postgres`, `db2`) to SQLAlchemy's (`postgresql`, `ibm_db_sa`), the URL driver, the address keys, the ConnectorX scheme/isolation/Kerberos support, and each quirk (text timestamps, cast inlined timestamps, text server version...). Ask the entry (`ConnectionConfig.engine`, `dialects.of(sa_dialect)`) for a property; never compare dialect names in other modules. Per-engine hooks are dispatch dicts keyed by the entry's name.
- **`query.py`** — SQLAlchemy Core statements: cursor window, keyset page, offset page, snapshot, count. **`urls.py`** builds both the SQLAlchemy and ConnectorX URLs from the discrete connection fields.
- **`extract.py`** — the two backends. pyarrow converts rows to Arrow from reflected types; ConnectorX batches are yielded as they come, and `RuntimeError`/`PanicException` (a `BaseException`) around the ConnectorX call become `ConnectorXFailed`.
- **`preflight.py`** — rule tables over reflected types (decimal limits, per-dialect deny list, `MIN_SERVER_VERSION`) and the `partition` column checks; `validate` and every run apply the same checks. Its NULL-cursor count is the run's `NullCursorRows` when `include_null_cursor` is false. **`source.py`** holds the schema contract and the backend-change guard (`BackendChanged`).
- **`plan.py`, `manifest.py`** — `plan` and `finalize` events for Step Function orchestration; manifests list the loads of a full snapshot.
- **`errors.py`** — every handler-visible error derives from `BronzeDbError` (including the one `PreflightError`); the handler finds it in dlt's `PipelineStepFailed` chain and its class name becomes the Lambda `errorType`. Add new types there, with a `metric`; never define an error class elsewhere. The exceptions: `ConfigError` lives in `config.py` (no metric), and Kerberos surfaces a bare `NotImplementedError` (placeholder).

## bronze_db invariants (don't break these)

- `dlt.sources.incremental(...)` **must be the resource argument's default value** in `source.make_resource` (hence `# noqa: B008`), as in bronze_api.
- Bronze is **append only**: `write_disposition="append"`, never `replace`.
- **Freeze contract**: `SCHEMA_CONTRACT` is `data_type: freeze`, so a type change on an existing column fails the run. This is why the backend is stored in resource state and a change fails first with `BackendChanged`: the backends produce different Arrow types. Switching backend means a new table `name`.
- Every naive timestamp column gets the resource hint `{"timezone": False}`. Without it dlt labels naive values UTC without shifting them. `naive_timezone` converts cursor bounds only, never data.
- **Never cut a ConnectorX stream short** (nor a MySQL traditional stream): the query keeps running on the server with the connection open. Split loading is keyset only for those; `time_budget` skips them and validation rejects `max_time_s` beside them.
- `lag` re-lands its whole window every run (dlt deduplicates nothing under `lag`); silver deduplicates on its config's `key` and `cursor` (normally the primary key and cursor column), ties to the latest `_extracted_at`.
- A `full` load counts only if a manifest lists it; the manifest is written after every load succeeded.
- Paged snapshots and parallel backfills use their own `pipeline_name`, never the incremental's.
- Rules that depend on a type or engine need integration evidence: docs/db/design.md and docs/db/engines.md label each finding *researched*, *prototyped* or *integration*. Keep the label honest.

## Status

Unit/integration tested locally and image smoke-tested via the emulator. Not yet validated: real S3, real Lambda, Glue 6.0, Step Functions, a real Terraform apply, and Airflow (DAGs only loaded into a local `DagBag`). bronze_db additionally passed its integration suite on Postgres, MySQL, SQL Server, Oracle and Db2, with the unverified items listed in docs/open-items.md. `silver_glue` is tested only against a local Iceberg catalog, never on Glue. See docs/open-items.md.
