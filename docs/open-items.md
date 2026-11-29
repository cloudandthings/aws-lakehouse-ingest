# Open items

What has not been validated yet, across both packages.

1. Run against **real S3** and a **real Lambda** (db: in a VPC against production
   databases): IAM minimal set, s3fs credentials from the function role, timing,
   cold-start import time. The Terraform has not been applied to a real account.
2. **Lambda memory**: api with the largest realistic page, db with peak RSS on the
   largest real table; set the function memory from the measurement.
3. **Glue 6.0** run of `silver_glue` (tested locally on pyspark 4.1.1 with an Iceberg
   1.11.0 Hadoop catalog only, not the Glue Data Catalog or S3), and Glue reading typed db
   bronze (SP1 in [silver/design.md](silver/design.md#spikes)).
4. **Audit requirement (api):** bronze is verbatim per *record*, not per *response*.
   Top-level response fields (`pagination`, totals) and the whitespace between records
   are not kept. If exact response bytes are ever needed for a dispute, add a separate
   raw zone for those vendors only (see [api/design.md](api/design.md#8-limitations-and-risks)).
5. Silver: the db reader, tombstones and `soft_delete`, quarantine, `derived`/`filter` and
   schema evolution are decided in [silver/design.md](silver/design.md) but not built yet
   ([silver.md](silver.md)). The `scd2` view `<table>_current` (S5) needs a catalog with
   Iceberg views: Iceberg 1.11.0's `GlueCatalog` implements none, so on Glue the job skips
   it. Options (Glue Data Catalog multi-dialect views, an Athena view, the Glue Iceberg REST
   endpoint) are to be settled with SP1.
6. S3 lifecycle rules for `_dlt_loads`/`_dlt_pipeline_state`: one small object each per
   run.
7. Database versions accepted but not run: **Oracle 19c/21c** (images do not start on
   arm64; run the suite on x86_64, see [db/design.md](db/design.md#spikes) S9) and **Db2 11.1/10.5**.
8. **Kerberos** database auth is a placeholder ([db/kerberos.md](db/kerberos.md)).
