# Testing

Tests need no network or AWS: the API tests run an in-process fake REST API and use a
local directory as the bucket; the db unit tests run end to end on SQLite on both
backends.

| Layer | Command |
|---|---|
| Lint + every test but integration (Spark and `DagBag` tests skip without their dependency groups) | `mise run check` (`mise run test` for the tests alone) |
| Unit tests without Spark/Java | `mise run test:unit` |
| Spark (silver) tests: pyspark 4.1.1 with a local Iceberg Hadoop catalog (installs the silver group; fetches the Iceberg 1.11.0 runtime jar into `.cache/jars/`, checksum-verified, or set `ICEBERG_SPARK_RUNTIME_JAR`) | `mise run test:spark` |
| One test | `mise run test tests/api/test_api_modes.py::test_name` |
| Stale lock files (`uv.lock`, `deploy/docker/*.lock`) | `mise run lock:check` |
| db integration in docker-compose: Postgres, MySQL and SQL Server by default (Oracle with `--image`/`--inside`, Db2 with `--inside` or on x86_64 Linux; `--engines` picks) | `mise run test:integration [--engines a,b] [--keep] [-- pytest args]` |
| The same suite through the Lambda emulator in the db image | `mise run test:integration --image` |
| pytest inside the db image (Oracle ConnectorX spikes, Db2 off x86_64) | `mise run test:integration --inside` |
| Image smoke tests | `mise run docker:smoke`, `mise run docker:smoke --db` |
| Split benchmark | `mise run bench` |
| Config files against the JSON Schemas | `mise run config:validate config/examples/*/*.json` |
| Terraform (modules, `modules/_internal/*` and examples): format, validate, `terraform test` against a mocked AWS provider, tflint, and `tf:configs` (needs the registry, no AWS credentials) | `mise run tf`, or one of `tf:fmt` (`--fix` rewrites), `tf:validate`, `tf:test`, `tf:lint` |
| The examples' rendered configs through `config.py`, their DAG YAML into an Airflow `DagBag` (installs the airflow group; part of `tf`) | `mise run tf:configs` |
| Airflow scaffolding: the `airflow`-marked `DagBag` tests (installs the airflow group). The plain-Python tests in the same file (`ingest_needed`, `ingest_route`, `scripts/tf_configs.py`) run in `test` and `test:unit` | `mise run test:airflow` |


SQL Server needs Rosetta on arm64; Db2 runs on x86_64 only (see [db integration harness](#db-integration-harness)).

## CI

`.github/workflows/ci.yml` runs on every pull request, on pushes to `main` and on demand
(`workflow_dispatch`). Each step is a mise task, so a failure reproduces locally with the
same command:

| Job | Tasks |
|---|---|
| Lint, locks, config schemas | `mise run lint`, `mise run lock:check` (stale `uv.lock` or `deploy/docker/*.lock`), `mise run config:validate config/examples/*/*.json` |
| Unit tests | `mise run test:unit` |
| Spark (silver) tests | `mise run test:spark` |
| Airflow scaffolding tests | `mise run test:airflow` |
| Terraform | `mise run tf` |
| bronze_api image | `mise run docker:build` on an arm64 runner (no smoke test: `scripts/smoke_image.py` serves the fake API on 127.0.0.1, which a container on a Linux host can't reach; run `mise run docker:smoke` locally) |
| bronze_db image | `mise run docker:smoke --db` |

`UV_LOCKED=1` makes every `uv run`/`uv sync` fail on a stale `uv.lock`. The integration suite
(`test:integration`) does not run in CI.

On a pull request the `Detect changes` job (`dorny/paths-filter`) skips jobs when the pull
request touches only files no job builds or tests from: `docs/**` (runs only the unit tests,
which check the docs against the code), root `*.md`, `LICENSE`, `.gitignore` and
`.github/dependabot.yml` (no job). Any other path runs every job, so a new folder needs no CI
change. Pushes to `main` and manual runs run every job.

The `CI OK` job is the only required status check: it fails if any other job failed or was
cancelled, and counts a skipped job as passing. Add jobs to its `needs` list, not to the
ruleset. A new job uses `if: needs.changes.outputs.all == 'true'` (or no `if`).

Repository rules (set with `gh`, not stored in the repo): pull requests merge by squash only
(PR title becomes the commit title, PR body the message), merged branches are deleted, and
auto-merge is allowed. The `main` ruleset blocks deletion and force pushes, requires linear
history, a pull request (no approval needed, review threads resolved) and `CI OK`.
Repository admins can bypass it on a pull request, never by pushing straight to `main`.
Actions are pinned to full commit SHAs, with the release tag in a trailing comment
(`uses: owner/action@<sha> # vX.Y.Z`); pin new ones the same way. Dependabot
(`.github/dependabot.yml`) bumps them monthly, SHA and comment together; Python dependencies stay
manual because every bump must regenerate the image lock files.

## Config schemas

`config/schemas/bronze_api.config.schema.json`, `config/schemas/bronze_db.config.schema.json` and
`config/schemas/silver.config.schema.json` (JSON Schema draft 2020-12) describe the config
documents for editors and CI. `mise run config:validate <file>...` checks files against
them, picking the schema by the document's `client` (API), `connection` (database) or
`kind` (silver) key. `config.py` stays
authoritative: the Lambda never reads the schemas. A config must not carry a
`"$schema"` key (unknown keys are rejected); map the schema to config files in the
editor instead (VS Code: `json.schemas` with `fileMatch`).

The db schema includes the rules that tie a table to its dialect and resolved backend
(ConnectorX support, isolation levels, Kerberos, `partition`, `max_time_s`). What JSON
Schema cannot express is checked only by `config.py` (and `validate` mode): unique
table/resource names, keyset `order_by` starting with the cursor and lying inside
`columns`, a real IANA `naive_timezone`, and calendar ranges inside timestamps; for
silver, unique column names and `key`, `cursor` and `hash_exclude` naming configured
columns.
`tests/repo/test_config_schema.py` fails when a schema misses a dataclass field or enum
value, or when the schema and `config.py` disagree on a config (including every
combination of dialect, backend, isolation level, auth, `partition`, `max_time_s` and
chunking), so change the schema in the same change as `config.py`.
`tests/db/test_db_docs.py` fails when a db config key, event key, mode, `errorType` or
metric is missing from the db operator docs (`docs/db/configuration.md`, `modes.md`,
`preflight.md`, `errors.md`), so update them in the same change.

## What the tests cover

- api: the per-file table in [api/design.md](api/design.md#9-what-the-tests-prove).
- silver: `tests/silver/test_silver_glue.py` (`scd1`, `append`, reader) and
  `tests/silver/test_silver_expressions.py` (`derived`/`filter` under ANSI, quarantine, schema evolution),
  `tests/silver/test_silver_scd2.py` (`scd2` history, late records, re-runs, partitioning) and
  `tests/silver/test_silver_deletes.py` (tombstones on api and db snapshots, snapshot guard, `soft_delete`) run
  bronze written by the api handler through `silver.job.main` into a local Iceberg
  Hadoop catalog and assert on table contents and snapshots. The `_current` view test runs
  in a second Spark session whose `glue_catalog` is Iceberg's in-memory catalog (the Hadoop
  catalog has no views). `tests/silver/test_silver_glue_db.py` does the same for bronze written by
  the db handler on SQLite (both backends): column selection, manifest completeness, paged
  snapshots. `tests/silver/test_silver_maintenance.py` runs the maintenance job (snapshot
  expiry, compaction, quarantine retention) on the same catalog. Without a Spark session:
  `test_silver_config.py` (config rules), `test_silver_docs.py` (every config key, write
  mode and maintenance argument is in `docs/silver/`; the maintenance check skips without
  pyspark) and `test_silver_tasks.py` (`silver:package` builds an importable zip,
  `silver:args`; runs `mise`).
  `tests/repo/test_config_schema.py` covers the silver schema.
- orchestration: `tests/orchestration/test_airflow.py`: `ingest_needed` and `ingest_route`
  from `deploy/airflow/`, the checks `scripts/tf_configs.py` runs on rendered configs, and
  (airflow group) a pipeline DAG loaded into a `DagBag`.
- repo: `tests/repo/`: the config schemas against `config.py`
  (`test_config_schema.py`), the Terraform state machine templates against
  `config/examples/stepfunctions/` (`test_terraform_examples.py`), and the docs index and
  Terraform variable names in the docs (`test_docs_sweep.py`).
- db: the layers below. The landed type matrix the integration suite pins is in
  [db/types.md](db/types.md).

| Layer | What | Where it runs |
|---|---|---|
| Unit | Config validation, default-backend resolution, URL building (SQLAlchemy and ConnectorX), query compilation for every dialect (offline `compile()`), keyset and paging SQL, the preflight rules against fake reflected metadata, `naive_timezone` conversion, error wrapping (including a synthetic `PanicException`), the backend-change guard. An end-to-end run against **SQLite** on both the `connectorx` and `pyarrow` backends: modes, state restore, lag, keyset, plan/page/finalize, manifests, and the example Step Function (`config/examples/stepfunctions/db_snapshot.asl.json`) driving the handler (`test_db_asl.py`). | Anywhere. No network, no Docker. |
| Integration (`-m integration`) | The same scenarios against docker-compose: Postgres 17, MySQL 8.4, SQL Server 2022, Oracle Free 23.26, Db2 Community 12.1.5 (x86 only). Type matrices per engine, including the deny-listed and high-scale decimal columns. Server-version floors. Spike measurements ([db/design.md](db/design.md#spikes)). | Dev machine with Docker; not in CI |
| Image | The integration scenarios invoked through the Lambda Runtime Interface Emulator inside the built `bronze-db` image (`mise run test:integration --image`; `docker:smoke --db` runs a SQLite smoke test), proving drivers, Instant Client and ODBC registration. | Dev machine with Docker; CI runs only `docker:smoke --db` |

Kerberos is not tested ([db/design.md](db/design.md#decisions) D11). The db layers run through `test:integration`, plus `--db` flags on `docker:lock`, `docker:build` and `docker:smoke`.

## db integration harness

The integration harness lives in `tests/integration/`: `compose.yaml` (project
`bronze-db-it`; host ports and images overridable through `BRONZE_DB_IT_*`
variables, e.g. `BRONZE_DB_IT_PG_IMAGE=postgres:11` for a version floor run) and
a `conftest.py` that gives every test a fresh database per engine and runs the
handler into a `file://` bucket. The tests carry the `integration` marker, which
the default pytest run deselects, so `mise run test` never needs Docker.
`mise run test:integration` brings the engines up, runs the suite and takes them
down (`--keep` leaves them running). `--image` and `--inside` build the image first;
`--no-build` reuses the one already tagged (`-t`, default `bronze-db:test`). Arguments
after `--` go to pytest. Later engines join by adding a service and
an `Engine` entry, plus their entry in the per-engine tables of the scenario
modules (the type matrix, `UNREADABLE`, `TRADITIONAL_STREAM_STOPS_EARLY`).
`COMPOSE_PROJECT_NAME` and the port variables run a second stack beside the first.
`BRONZE_DB_IT_ENGINES` (e.g. `mssql`) limits a run, and the services it brings up,
to some engines.

SQL Server (`mssql`, 2022 by default, `BRONZE_DB_IT_MSSQL_IMAGE` to change it) is
amd64 only. On an arm64 host it needs Rosetta (Docker Desktop, or colima with
`--vz-rosetta`): under QEMU user-mode emulation `sqlservr` refuses to start
("Invalid mapping of address ... in reserved address space") or segfaults. The
host side reaches it through pyodbc and ODBC Driver 18 (`msodbcsql18`, from
Microsoft's Homebrew tap on macOS), which loads OpenSSL 1.1 or 3 from Homebrew's
`openssl` prefix; where that now links OpenSSL 4, run pytest with
`DYLD_LIBRARY_PATH=$(brew --prefix openssl@3)/lib`. macOS strips `DYLD_*` variables
when it starts `/usr/bin/env` or `/bin/bash`, so they do not reach pytest through
`mise run test:integration`: bring the service up with `docker compose`, then run
`BRONZE_DB_IT_ENGINES=mssql DYLD_LIBRARY_PATH=... .venv/bin/python -m pytest -m integration`.

The handler-level scenarios of the SQLite suite run against every engine on both
backends (`test_it_incremental.py`, `test_it_modes.py`, `test_it_keyset.py`,
`test_it_paged.py`, `test_it_preflight.py`, `test_it_partition.py`): incremental
runs, modes, `lag`, keyset and the time budget, preflight and `validate`, the error
types, paged snapshots and partitioned reads (ConnectorX only). `test_it_types.py` pins the landed type
matrix and `test_it_spikes.py` the spike measurements. `mise run test:integration --image` builds the image and runs
the same suite inside it: the `run` fixture then invokes the handler through the
Runtime Interface Emulator on the compose network, with the buckets in a folder
mounted at the same path, and a failed invocation raises an exception named after
the Lambda `errorType`. Tests that only exercise the host (the spikes, the
ConnectorX ground truth of the type matrix) run unchanged. The session prints the
peak memory of the run. On an arm64 host the amd64 image runs under QEMU, where the
emulator (a Go binary) crashes every 20 to 30 invocations; the harness mounts the
arm64 emulator from the arm64 variant of the same AWS base image instead, which
runs natively, so only the handler itself is emulated.

**Oracle** is the compose service `oracle` (Oracle AI Database Free
23.26, the full image: `-lite` has no XDB for XMLTYPE and no USERS tablespace),
in the compose profile `oracle`, so host runs do not start it. Each test gets a
fresh user, i.e. a schema, on `FREEPDB1`. Its handler needs thick-mode oracledb
and Instant Client ([db/design.md](db/design.md#decisions) D10), so on the host its tests skip; seeding works from the
host in thin mode. `mise run test:integration --image` runs the Oracle scenarios
through the emulator. `mise run test:integration --inside` runs pytest itself
inside the image on the compose network (`BRONZE_DB_IT_NETWORK=compose`), so the
handler and ConnectorX run in-process with Instant Client: that is what the
spike tests calling ConnectorX directly need on Oracle. `--engines oracle` sets
`BRONZE_DB_IT_ENGINES`.

**Db2** is the compose service `db2` (Db2 Community 12.1.5,
`BRONZE_DB_IT_DB2_IMAGE` to change it), in the compose profile `db2`, privileged,
x86_64 only. It creates database `BRONZE` on first start (about two minutes under
Rosetta), and each test gets a fresh schema in it, made current with the
`CurrentSchema` driver option. Everything a Db2 test does, seeding included, goes
through ibm_db, which has x86_64 Linux wheels only, so on any other host the Db2
tests skip with that reason, in image mode too. `mise run test:integration --inside
--engines db2` runs them inside the image; on an x86_64 Linux host they run with
every run. ConnectorX does not read Db2 (the config rejects the combination), so
every test that drives ConnectorX skips on Db2 (the `connectorx` marker, or the
`backend` parameter), and Db2 runs the rest on pyarrow. Under colima's Rosetta the
image's setup fails to create the database: binfmt is registered there without
preserve-argv0, so `su - db2inst1` is not a login shell and never reads the
instance profile (`db2start: command not found`). The compose file mounts an
`/etc/environment` with `BASH_ENV` pointing at the profile, which su applies; on an
x86_64 host it changes nothing. The image's fenced user cannot read the instance
directory there either (SQL1646N), so the harness drops a test's schema object by
object rather than through `SYSPROC.ADMIN_DROP_SCHEMA`. The 12.1.5 setup's own `CREATE DATABASE` can
also segfault under Rosetta (seen once at review, 25 Nov 2026) while the log still says
"Setup has completed"; the healthcheck then never passes. Running
`su - db2inst1 -c '. ~/sqllib/db2profile; db2 create db BRONZE'` in the container
creates it, and the waiting run carries on.
