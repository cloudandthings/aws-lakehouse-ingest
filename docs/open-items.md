# Open items

What has not been validated yet, across both packages, and what the [readiness review](#from-the-production-readiness-review) left open.

1. Run against **real S3** and a **real Lambda** (db: in a VPC against production
   databases): IAM minimal set, s3fs credentials from the function role, timing,
   cold-start import time. The Terraform has not been applied to a real account, so no
   state machine has run on Step Functions: the db snapshot and backfill definitions and the
   drain loop run only through the small ASL interpreter in `tests/asl.py`
   (`tests/db/test_db_asl.py`, `tests/orchestration/test_drain_loop.py`; Retry and Catch not
   simulated).
2. **Lambda memory**: api with the largest realistic page, db with peak RSS on the
   largest real table; set the function memory from the measurement.
3. **Glue 6.0** run of `silver_glue` (tested locally on pyspark 4.1.1 with an Iceberg
   1.11.0 Hadoop catalog only, not the Glue Data Catalog or S3), and Glue reading typed db
   bronze. To run: [SP1](#sp1-glue-60-in-af-south-1).
4. **Audit requirement (api):** bronze is verbatim per *record*, not per *response*.
   Top-level response fields (`pagination`, totals) and the whitespace between records
   are not kept. If exact response bytes are ever needed for a dispute, add a separate
   raw zone for those vendors only (see [api/design.md](api/design.md#8-limitations-and-risks)).
5. Silver: the `scd2` view `<table>_current` (S5) needs a catalog with
   Iceberg views: Iceberg 1.11.0's `GlueCatalog` implements none, so on Glue the job skips
   it. Options (Glue Data Catalog multi-dialect views, an Athena view, the Glue Iceberg REST
   endpoint) are to be settled with [SP1](#sp1-glue-60-in-af-south-1).
6. Bronze is never expired ([deployment.md](deployment.md#lake-bucket-lifecycle)), so
   `_dlt_loads`/`_dlt_pipeline_state` grow by one small object each per run, and
   Intelligent-Tiering leaves objects under 128 KB in the frequent tier. Revisit if their
   count becomes a cost.
7. Database versions accepted but not run: **Oracle 19c/21c** (images do not start on
   arm64; run the suite on x86_64, see [db/design.md](db/design.md#spikes) S9). **Db2
   11.1/10.5** have no Community image, so they were never run and stay below the Db2
   preflight minimum (11.5): they fail preflight.
8. **Kerberos** database auth is a placeholder ([db/kerberos.md](db/kerberos.md)).
9. **Airflow**: the generated DAGs have only been loaded into a local `DagBag`
   (`mise run tf:configs`), not run. Airflow is the only scheduler
   ([orchestration O7](orchestration/design.md#o7-who-triggers-runs-airflow-only)), so no
   source has run on a schedule yet. To run: [SP2](#sp2-airflow-3).
10. **Handler config fallbacks:** a deployed function gets its config inline in every event
   (`config`, sent by the pipeline's DAG,
   [orchestration O16](orchestration/design.md#config-delivery-inline-in-the-event)), but both
   bronze handlers still also accept `CONFIG_JSON` (which wins over the event's `config`) and
   `${CONFIG_URI}/${source_id}.json`. Terraform sets neither on the function, and the tests rely
   on both. Decide whether to remove them (keeping a test-only path) so a deployed function cannot
   be configured outside Terraform: a `CONFIG_JSON` set by hand on a shared function would
   override every pipeline's event.

## From the production readiness review

The readiness review of 2026-12-07 (at commit `4a84946`) found six blockers and several high
items. The blockers (B1–B6), `smallint`/`tinyint` in silver, the midnight `ingest_needed` skip,
API cursor sentinels, false deletes on an old-date `full` re-run and the KMS passthrough are
fixed; each fix is recorded in its area's design doc. Everything else it found is listed here,
with the review's evidence label:

- *confirmed*: read in the code (or in dlt's source);
- *reproduced*: shown in a local Spark run;
- *researched*: inferred from AWS or library behaviour, not tested.

These are not the integration labels of [db/design.md](db/design.md): none of them has run on
AWS.

### High

- **Integer cursors under `scd2` give `_valid_from` dates in 1970** (`src/silver/scd2.py`). The
  cursor is cast to a timestamp, so a later update can sort before a tombstone and leave the key
  deleted. Reject non-temporal cursors for `scd2`, or order by the raw cursor. *Reproduced.*
- **More than 20 silver runs at once fail instead of queuing.** The shared job allows
  `silver_job_max_concurrent_runs` (20) concurrent runs, each silver table has a
  one-slot pool (`silver__<source_id>__<name>`) but tables run in parallel, and Glue job-run queuing is off. *Researched.*
- **Synchronous Lambda invokes of up to 15 minutes** from Airflow (`_internal/dags`). Behind a
  NAT gateway its 350-second idle timeout drops the connection: the task fails while the Lambda
  keeps running. *Researched.*
- **Reserved concurrency can fail the apply** (`_internal/lambda_function`) on a new account, or
  in af-south-1, where the account's concurrency quota is often 10. *Researched.*
- **The paged-snapshot state machine can hit Step Functions limits** (256 KB payload, 25,000
  history events) with its inline Map. It fails after every page has loaded, so the manifest is
  never written. *Researched.*
- **bronze_db cursor sentinels.** A `9999-12-31` or far-future cursor value becomes the
  incremental's `last_value`, and every later run reads nothing. bronze_api lands such a record as
  a bad record (`incremental.max_future_s`, [api/broken-responses.md](api/broken-responses.md));
  bronze_db has no equivalent. *Confirmed* for bronze_api by the review; bronze_db uses the same
  dlt `incremental` mechanism and was not checked separately.

### Follow-ups from the fixes

- **dlt restores the newest stored schema without checking `_dlt_loads`.** State restore skips
  loads that never completed ([api/design.md §5.9](api/design.md#59-state-on-lambda)), but a killed
  run's schema change can still be picked up. Cursors are unaffected. *Confirmed* (dlt 1.32.0
  source).
- **dlt's `max_state_files` pruning** (default 100) is unchanged: it prunes old state files without
  regard to completed loads, so it matters only past 100 orphan state files. *Confirmed* (dlt 1.32.0
  source).
- **A secret in static `resources[].params` is stored in bronze `url` as sent.** Only the
  configured `api_key` query parameter is redacted ([api/configuration.md](api/configuration.md));
  put secrets in `client.auth`. *Confirmed.*
- **`smallint`/`tinyint` nested in a struct, array or map are not widened** to `int`; silver
  widens top-level columns only ([silver/design.md](silver/design.md)). *Confirmed.*
- **Custom ingestion must return `cut_short`** (contract change). The drain loop reads it
  ([bronze-contract.md](bronze-contract.md#custom-ingestion)); a function written to the earlier
  contract fails the loop ([orchestration O6](orchestration/design.md#o6-step-functions-only-for-multi-invocation-ingestion)).
  `tests/db/test_db_docs.py` checks the documented event keys only, not the result keys, so
  `cut_short` is documented but not enforced by that test. *Confirmed.*
- **bronze_api: a page that arrives after the deadline counts as cut short** even when it was the
  last one, costing one extra quick run ([api/runs.md](api/runs.md#split-loading)). *Confirmed.*
- **No alarm on `FutureCursorRows`** (nor on `NullCursorRows`): the metrics are emitted, nothing
  alerts on them ([deployment.md](deployment.md#alarms)). *Confirmed.*
- **Behaviour change in api `full` and `backfill`:** a record whose cursor is more than
  `max_future_s` past the run start now lands with `error` set, where `end_value` used to drop it
  silently ([api/broken-responses.md](api/broken-responses.md)). *Confirmed.*
- **A custom silver job with Glue `max_retries > 0` can outlast the Airflow wait**, which covers
  one Glue timeout ([orchestration O17](orchestration/design.md#o17-a-glue-task-waits-out-its-run-and-never-starts-a-second-one)). *Confirmed.*
- **Drop `resume_glue_job_on_retry` when Airflow moves to 3.3**: on 3.2 it is what makes
  `durable` take effect, and loading the DAGs logs two deprecation warnings
  ([orchestration O17](orchestration/design.md#o17-a-glue-task-waits-out-its-run-and-never-starts-a-second-one)). *Confirmed* (provider amazon 9.41.0 source and
  the DagBag tests).
- **`mise run test:spark <single file>`** fails collection with `No module named
  test_db_incremental`; select tests with `-k` instead. *Confirmed* (local run).

### Operations gaps

- **No alerting beyond failures.** No Airflow `on_failure_callback`, `execution_timeout` or
  `dagrun_timeout`, no Glue failure alarm, no Lambda throttle or duration alarm, and no freshness
  ("no new data in N hours") alarm. Every alarm uses `treat_missing_data = notBreaching`.
  *Confirmed.*
- **No Step Functions logging or tracing**, and Glue continuous-log groups have no retention.
  *Confirmed.*
- **No delivery pipeline.** CI tests only: nothing pushes images to ECR or runs plan or apply per
  environment. *Confirmed.*
- **Dev and prod cannot share one account.** The Glue database `silver`, the function names
  `bronze-{api,db}-<source_id>` and custom job names are fixed. Use one account per environment,
  or add a prefix. *Confirmed.*
- **No `lag` for API sources.** Records committed late, behind the stored maximum, are never
  fetched. *Confirmed.*
- **Secrets are cached for the container's lifetime.** After a rotation, warm containers fail
  until a cold start. *Confirmed.*
- **No connect or statement timeouts on database sources.** *Confirmed.*
- **The ECR lifecycle policy can expire an image a function still points to.** *Researched.*
- **Silver cost grows with table size.** The MERGE has no partition predicate, and the
  completeness check re-reads every `_dlt_loads` file on every run. *Confirmed* (cost growth
  *researched*).
- **Weekly maintenance can conflict with a silver MERGE.** A `rewrite_data_files` commit can fail a
  concurrent MERGE with a non-retried `ValidationException`. Schedule maintenance away from silver
  runs. *Researched.*

### What a client security review will flag

- No bucket policy denying non-TLS access (`aws:SecureTransport`); no S3 server access logging or
  CloudTrail data events. *Confirmed.*
- The database Lambdas' security group allows HTTPS egress to `0.0.0.0/0` by default.
  *Confirmed.*
- Glue CloudWatch encryption is disabled; Lambda log groups have no KMS key. *Confirmed.*
- Literal credentials in `client.headers` or `auth` end up in plain text in the DAG YAML in S3 and
  in Terraform state: use Secrets Manager references only. `{"env": ...}` references do not work
  on deployed functions, because no environment variables are passed. *Confirmed.*
- Lake Formation, if enabled in the client account, needs grants that nothing here creates.
  *Researched.*
- Tags come only from provider `default_tags`; the examples set no owner, cost centre or
  environment. *Confirmed.*
- **No LICENSE file.** Settle IP ownership and licensing with the client before handover.
  *Confirmed.*

### Feature gaps to check against the client's sources

- **API requests:** GET only (no POST search endpoints), no parent/child endpoints, no
  per-resource headers, no XML or CSV responses. *Confirmed.*
- **API auth:** bearer, API key, basic and OAuth2 client credentials only. No OAuth2
  refresh-token or authorization-code flows, no session-token login endpoints, no request signing
  (HMAC, SigV4), no mTLS. *Confirmed.*
- **Rate limiting:** reactive only (429 and `Retry-After`); no proactive limit, and retry settings
  cannot be set per source. *Confirmed.*
- **E5, the auth and paginator extension point (deferred):** a hook to give the shared bronze_api
  function its own authentication scheme or paginator (request signing, a session-token login, an
  unusual pagination) without replacing the whole function. Not built: such a table uses
  [custom ingestion](custom.md) today, which replaces the function and lands through the landing
  writer. Revisit if several tables repeat the same custom auth. *Deferred.*
- **Databases:** Kerberos (item 8), Oracle 19c/21c and Db2 below 11.5 (item 7).
- **Platform:** if the client runs MWAA, confirm it offers Airflow 3.2 and can install
  `dag-factory==1.1.0`. Confirm Glue 6.0 exists in the target region ([SP1](#sp1-glue-60-in-af-south-1)).
  The documented Glue 5.1 fallback also breaks `bronze.common` (PEP 695 syntax needs Python
  3.12+). *Researched* (MWAA, Glue regions); *confirmed* (PEP 695).

## Spikes to run

Two questions only a real environment answers. Both were researched and the code is built on the
researched answer; each spike confirms it or triggers the fallback named below. Run them once the
Terraform applies (item 1). Record each result in the design doc named, labelled *integration*
(the evidence labels of [db/design.md](db/design.md)), and remove the spike from this file.

### SP1: Glue 6.0 in af-south-1

**Why it matters.** Silver is built for Glue 6.0 (Spark 4.1.1, Python 3.13, Iceberg 1.11.0)
because the api reader uses Spark 4 VARIANT functions ([silver S2](silver/design.md#s2-glue-60-python-313)).
SCD2 tables keep no `_is_current` flag; they rely on `WHERE _valid_to IS NULL` pruning to the null
partition of `years(_valid_to)` ([S5](silver/design.md#s5-scd2-by-default-idempotent-by-construction),
[S6](silver/design.md#s6-iceberg-v2-one-database-one-bucket)). Neither is proven on AWS.

**Needs.** An AWS account with af-south-1 enabled; permission to apply `lakehouse_platform` and one
pipeline module; Athena in af-south-1.

**Steps.**

1. `mise run silver:package` (builds `build/silver/`), then apply
   [terraform/examples/api](../terraform/examples/api) (or `terraform/examples/db`) in
   af-south-1 with `glue_artifacts_dir` pointing at `build/silver`. This creates the `silver`
   database, the Glue role and the shared silver job with `GlueVersion 6.0`.
   **If the job cannot be created with Glue 6.0**, stop: that is the result (see outcomes).
2. Land a small bronze table: invoke the pipeline's ingest Lambda once, or `aws s3 sync` the
   output of a local run into `<bronze_root>/<source_id>/`, `_dlt_loads` included. Two runs with
   at least one changed record give the SCD2 path something to close.
3. Start the shared job with the arguments from
   `mise run silver:args <silver config> --partition-date <date> --bronze-root ... --warehouse ...`
   (the pipeline module outputs the rendered silver config). Run it once per bronze run date.
4. Check, and keep the evidence (job run id, log lines, query ids):
   - the job imports `silver` from `silver_glue.zip` under Python 3.13 and finishes;
   - the table is Iceberg format v2 and the `MERGE INTO` committed (the job's summary `rows`);
   - SCD2: a changed key has a closed version (`_valid_to` set) and one open one;
   - the summary's `current_view` (null means the view was skipped, item 5);
   - **pruning in Spark**: `EXPLAIN` / the scan metrics of
     `SELECT * FROM glue_catalog.silver.<t> WHERE _valid_to IS NULL` read only the null partition's files;
   - **pruning in Athena**: the same query's "Data scanned" against a query without the filter,
     with enough closed versions that the difference is visible.
   - Re-run step 3 for the same date: `rows` is 0 (idempotent).
   - A typed db bronze table, if a db source is at hand.

**Outcomes.**

| Result | Then |
|---|---|
| All pass | Mark the SP1 rows in [silver/design.md](silver/design.md) facts *integration*; settle item 5's view option |
| Glue 6.0 missing in af-south-1 | S2's fallback: Glue 5.1 (Spark 3.5); the api reader parses with `from_json` against a schema built from the config instead of VARIANT. New work, plus the repo's Python/pyspark pins |
| `IS NULL` does not prune (Spark or Athena) | Add a stored `_is_current` and partition by it (S5, "Alternatives kept for later") |
| `MERGE INTO` fails on v2 | Check the job's `--conf` (Iceberg extensions, `glue_catalog`) from `lakehouse_platform`; a real failure reopens S6 |

### SP2: Airflow 3

**Why it matters.** The generated DAGs date every run by
`params.run_date or dag_run.run_after.strftime('%Y-%m-%d')`
([orchestration O4](orchestration/design.md#o4-the-run-date-partition_date-on-every-mode)), because a manual Airflow 3
run may have no `logical_date`. Re-runs of past dates skip ingestion through a short-circuit and
still run silver under `trigger_rule: none_failed` (O5). Gold DAGs schedule on the Assets the
silver tasks emit ([airflow.md](orchestration/airflow.md#assets)). All of it has only been
checked in a local `DagBag`.

**Needs.** Airflow 3.2 with `apache-airflow-providers-amazon` 9.41.0 or later and
`dag-factory==1.1.0`, an AWS connection allowed to invoke the ingest Lambda and start the Glue job.
The Glue checks need SP1's environment.

**Steps.**

1. Deploy the scaffolding and one pipeline's DAG YAML as in
   [airflow.md](orchestration/airflow.md#deploying-the-scaffolding), and create the data
   source's pool `ingest__<source_id>` with the slots its `pool` output gives.
2. **Scheduled run**: let one run fire, or trigger the scheduled DAG. Check the rendered
   template fields (Rendered Template tab) of `ingest` (`partition_date`) and a silver task
   (`--partition_date`): today's UTC date.
3. **Manual run without `run_date`**: same check on a manual run of the main DAG `<source_id>__<name>`. The param itself
   stays empty; only the templated fields fall back to `run_after`. `ingest_needed`'s
   `run_after` renders as the run's ISO 8601 timestamp, and `ingest` runs.
4. **Manual run with a past `run_date`**: `ingest_needed` returns false, `ingest` is skipped, the
   silver tasks run (`none_failed`) and render that date.
5. **Assets**: after a silver task succeeds, the Asset `silver.<source_id>__<name>` shows an
   event; a DAG scheduled on it starts.

**Outcomes.** All pass: mark the SP2 facts in
[orchestration/design.md](orchestration/design.md) *integration*. If the date renders wrong, fix
`run_date_expr` in `terraform/modules/_internal/dags/main.tf` and the expected strings in the
`_internal/dags` and `pipeline` `.tftest.hcl` files, then `mise run tf`. If silver is skipped behind
the short-circuit, check that `ignore_downstream_trigger_rules = false` (set in
`_internal/dags/main.tf`) reached the `ShortCircuitOperator`; if it did, O5's trigger rule changes. If no Asset is
emitted, `outlets` in `_internal/dags/main.tf` is not reaching the operator through dag-factory.
