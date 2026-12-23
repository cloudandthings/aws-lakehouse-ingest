# Documentation guide

Start here to find the right document. The [project README](../README.md) gives the
overview, status and quick start; everything else is in this folder.

## How the docs are organised

There are three kinds of document:

- **Operator docs** say what the code accepts and does: config keys, events, modes,
  errors. A key that is not documented here is rejected by the code. `tests/db/test_db_docs.py`
  fails if the db operator docs miss a key, mode, error or metric; `tests/silver/test_silver_docs.py`
  does the same for silver config keys.
- **Design docs** (`api/design.md`, `db/design.md`, `db/engines.md`) explain why it is
  built this way, what else was considered, and the evidence. Read them before changing
  behaviour. `silver/design.md` explains the built `silver_glue`; `orchestration/design.md` explains the built
  Airflow orchestration, Step Functions and lakehouse platform.
- **Background** (`background/`) is the earlier feasibility study. It is kept for
  history and is not maintained.

```
docs/
  README.md               this guide
  data-engineering-concepts.md   the data engineering patterns implemented here, and those deliberately not
  glossary.md             the terms this project uses, and the words to avoid
  bronze-contract.md      what bronze looks like; what silver can rely on (both packages)
  handoff.md              what the IAM and Airflow repos provide, once and per data source
  deployment.md           running on Lambda (both packages)
  terraform.md            how the Terraform fits together (start here for deployment)
  silver/                 config-driven silver on Glue: configuration.md, scd2.md, maintenance.md, design.md
  orchestration/          Airflow (airflow.md: scaffolding, params, re-runs), run dates, Step Functions, lakehouse platform (design.md)
  custom.md               the escape hatches: custom ingestion, custom silver, custom DAG, with templates
  testing.md              tests, test configs, the db integration harness
  open-items.md           what has not been validated yet, and the readiness review's open findings
  api/                    REST API sources (bronze_api)
  db/                     relational database sources (bronze_db)
  background/             feasibility study (history only)
```

## Start from what you want to do

| I want to... | Read |
|---|---|
| Understand what this project is | [../README.md](../README.md), then [data-engineering-concepts.md](data-engineering-concepts.md) and [bronze-contract.md](bronze-contract.md) |
| Know which data engineering patterns are used (SCD2, at-least-once, completeness markers, re-runs...) and which are not | [data-engineering-concepts.md](data-engineering-concepts.md) |
| Onboard a new **REST API** source | [api/configuration.md](api/configuration.md) → [api/runs.md](api/runs.md) → [deployment.md](deployment.md) |
| Onboard a new **database** source | [db/configuration.md](db/configuration.md) → [db/modes.md](db/modes.md) → run `{"mode": "validate"}` ([db/preflight.md](db/preflight.md)) → [deployment.md](deployment.md) |
| Load a big table or a historical period | [db/modes.md](db/modes.md) (keyset, paged snapshots, backfills), [deployment.md](deployment.md#orchestration) |
| Deal with a failed run or an alarm | API: [api/broken-responses.md](api/broken-responses.md). Database: [db/errors.md](db/errors.md). Both: [deployment.md](deployment.md#alarms) |
| Re-run a period or reset a cursor | [deployment.md](deployment.md#operations) |
| Write or run a silver job | [bronze-contract.md](bronze-contract.md), then [silver/configuration.md](silver/configuration.md) and [silver/scd2.md](silver/scd2.md) |
| Know what type a database column lands as | [db/types.md](db/types.md) |
| Size a function's memory or timeout | [deployment.md](deployment.md#function-settings), [deployment.md](deployment.md#memory-sizing) |
| Onboard a source end to end (bronze, silver, DAGs) | a `data_source` and a `pipeline` per table in [../terraform/README.md](../terraform/README.md#data-sources-and-pipelines-data_source-pipeline), render with `mise run tf:configs`, then [orchestration/airflow.md](orchestration/airflow.md) |
| Replace the bronze function, the silver job or the DAG for one table (migrated code, long runs, a sensor) | [custom.md](custom.md), then [bronze-contract.md](bronze-contract.md#custom-ingestion) |
| Understand the Terraform, or walk through an example | [terraform.md](terraform.md), then [../terraform/examples/api/](../terraform/examples/api/platform.tf) or [../terraform/examples/db/](../terraform/examples/db/platform.tf) |
| Hand over to the IAM and Airflow teams (roles, policies, pools, order of work) | [handoff.md](handoff.md) |
| Deploy with Terraform | [../terraform/README.md](../terraform/README.md), with [deployment.md](deployment.md) |
| Deploy the Airflow scaffolding, re-run a date | [orchestration/airflow.md](orchestration/airflow.md) |
| Run or add tests | [testing.md](testing.md) |
| Change bronze_api behaviour | [api/design.md](api/design.md) first |
| Change bronze_db behaviour | [db/design.md](db/design.md) and [db/engines.md](db/engines.md) first |
| Add Kerberos database auth | [db/kerberos.md](db/kerberos.md) |
| See what is still unproven or known missing | [open-items.md](open-items.md) |

## Every document

**Both packages**

| Document | Contents |
|---|---|
| [data-engineering-concepts.md](data-engineering-concepts.md) | The data engineering patterns this repo implements (medallion layers, ELT, raw fidelity, cursors, load modes, at-least-once, completeness markers, SCD2, deletes, idempotency, Iceberg maintenance, run dates, re-runs), the choice made for each, and the patterns deliberately not used. A map into the other docs |
| [glossary.md](glossary.md) | The project's terms (data source, pipeline, cleaning, sentinel, rescued data, conforming...) and the synonyms to avoid |
| [bronze-contract.md](bronze-contract.md) | S3 paths, completeness (`_dlt_loads`, manifests), append-only and at-least-once delivery, deduplication, state identity, API row schema, database row rules |
| [terraform.md](terraform.md) | Orientation to `terraform/`: the module layers, what a data source and a pipeline become, rendered documents, names, environments, deploying, day-to-day changes. Worked examples: `terraform/examples/api/`, `terraform/examples/db/` |
| [handoff.md](handoff.md) | What the IAM and Airflow repos provide, once and for each new data source and pipeline: the `handoff` output, the order of work, the deployer's permissions |
| [deployment.md](deployment.md) | Function settings, environment variables, the two images, memory sizing, orchestration, alarms, Terraform, the lakehouse platform (components, bucket lifecycle rules, permissions of existing roles), day-to-day operations |
| [silver/configuration.md](silver/configuration.md) | The silver Glue job `silver_glue`: job arguments, every config key, expressions, quarantine, schema evolution |
| [silver/scd2.md](silver/scd2.md) | What a run writes: write modes, `scd2` columns and history, deletes and tombstones |
| [testing.md](testing.md) | Test commands, the test configs, what the tests cover, the docker-compose integration harness |
| [open-items.md](open-items.md) | Not yet validated: real S3 and Lambda, Glue, memory on real data, older database versions; the readiness review's remaining findings (high items, operations, security, feature gaps) with evidence labels |

**Silver and orchestration**

| Document | Contents |
|---|---|
| [orchestration/airflow.md](orchestration/airflow.md) | The `src/orchestration/` scaffolding `lakehouse_platform` uploads (loader, `defaults.yml`, `ingest_needed`), DAG params, re-runs, pools, Assets, `mise run tf:configs` |
| [silver/maintenance.md](silver/maintenance.md) | The `iceberg_maintenance` Glue job: arguments, per-table steps, retention overrides |
| [silver/design.md](silver/design.md) | Shared config-driven Glue job and custom jobs, config keys, SCD2 (`_valid_from`/`_valid_to`, tombstones, late arrivals), Iceberg layout, quarantine, maintenance job, column cleaning (S12), spike SP1 |
| [orchestration/design.md](orchestration/design.md) | Terraform as source of truth, the config in the event, one pipeline per table, bronze `year/month/day/mode` layout and `partition_date`, re-runs, Step Functions for multi-invocation ingestion, generated dag-factory DAGs, `lakehouse_platform` with optional components, bucket lifecycle rules per prefix, alarms, build order |

**REST API sources (`bronze_api`)**

| Document | Contents |
|---|---|
| [api/configuration.md](api/configuration.md) | Config reference: client, paginators, auth, secret references, resources, incremental cursors |
| [api/runs.md](api/runs.md) | Events and run modes (incremental, full, backfill), split loading, handler result |
| [api/broken-responses.md](api/broken-responses.md) | What happens to bad pages and bad records; quarantine; operating the `BrokenPageError` alarm |
| [api/design.md](api/design.md) | Why records are kept verbatim, options considered, design, cost, dlt gotchas, limitations, test coverage |

**Database sources (`bronze_db`)**

| Document | Contents |
|---|---|
| [db/configuration.md](db/configuration.md) | Config reference: connection, defaults, tables, cursors, chunking, partitions; default backend; static validation rules |
| [db/modes.md](db/modes.md) | Events and modes (incremental, full, backfill, validate, plan, finalize), time budget, stream / keyset / offset paging, partitioned reads, `lag` duplicates, NULL cursors |
| [db/preflight.md](db/preflight.md) | Checks run before every extraction and by `validate`; minimum server versions |
| [db/errors.md](db/errors.md) | Every Lambda `errorType` with its fix; EMF metrics; logs |
| [db/types.md](db/types.md) | The Parquet type each source type lands as, per engine and backend |
| [db/engines.md](db/engines.md) | ConnectorX, dlt and driver behaviour per engine: the research behind the rules |
| [db/design.md](db/design.md) | Requirement, scope, decisions D1–D12, runtime design, packaging, spikes S1–S9 |
| [db/kerberos.md](db/kerberos.md) | What Kerberos support would take (not implemented) |

**Background**

| Document | Contents |
|---|---|
| [background/dlt-lambda-ingestion-assessment.md](background/dlt-lambda-ingestion-assessment.md) | The original feasibility study of dlt on Lambda (history only) |

## Keeping the docs current

- Change the operator doc in the same change as the code. For bronze_db,
  `tests/db/test_db_docs.py` enforces this for `db/configuration.md`, `db/modes.md`,
  `db/preflight.md` and `db/errors.md`.
- Record a new design decision or finding in the package's `design.md` (or
  `db/engines.md`), labelled with its evidence: *researched*, *prototyped* or
  *integration*.
- Put a new document in this folder and add it to this guide. Keep the repo root to the
  project README.
