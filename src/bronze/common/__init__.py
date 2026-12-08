"""Code `bronze_api` and `bronze_db` share (docs/db/design.md D1).

Only what is the same in both and touches no dlt internals: strict config
building, the bronze path layout and completeness rules (also read by
silver_glue), secret lookup, and the Lambda handler's config loading, error
unwrapping and time budget. Plus what custom ingestion uses without dlt: the
landing writer (`landing`) and the `bronze:check` reader (`check`).
Each package keeps its own dlt-facing code, so a dlt behaviour one of them
relies on never binds the other.
"""
