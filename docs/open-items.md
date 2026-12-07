# Open items

What has not been validated yet, across both packages.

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

**Needs.** An AWS account with af-south-1 enabled; permission to apply `lake_platform` and one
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
| `MERGE INTO` fails on v2 | Check the job's `--conf` (Iceberg extensions, `glue_catalog`) from `lake_platform`; a real failure reopens S6 |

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
