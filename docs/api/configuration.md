# API config reference (`bronze_api`)

One JSON document per pipeline (one table) = one dlt pipeline. In a deployment the config is
rendered by Terraform from the `data_source` module's `client` and the `pipeline` module's
`bronze.standard` (one resource), written in HCL
([terraform/examples/api/shopfront.tf](../../terraform/examples/api/shopfront.tf)), and each run's
DAG sends it inline in the event's `config` to the data source's shared function
([runs.md](runs.md)). Unknown keys are rejected, so typos fail loudly. A function run outside the
Terraform modules may instead take it from its env `CONFIG_JSON` (which wins over the event's
`config`) or from `${CONFIG_URI}/${source_id}.json` (any fsspec URL, read when neither is given;
[../deployment.md](../deployment.md#environment)); the modules set neither. Test samples
(test data, not deployment config): `tests/fixtures/configs/api/vendor_orders.json`,
`vendor_countries.json` and `vendor.json` ([../testing.md](../testing.md#test-configs)).

```jsonc
{
  "pipeline_name": "vendor_orders",   // STABLE: part of the state identity
  "dataset_name": "vendor",           // STABLE: part of the state identity; folder under bucket_url
  "bucket_url": "s3://bronze/bronze", // STABLE: changing any of these three silently starts from scratch
  "quarantine_url": null,             // default: bucket_url
  "parquet_compression": "zstd",      // zstd | snappy | gzip | none
  "max_time_s": null,                 // optional cap per run for split loading (see runs.md)
  "client": {
    "base_url": "https://api.vendor.example/v2/",
    "paginator": {"type": "json_link", "next_url_path": "pagination.next"},
    "auth": {"type": "bearer", "token": {"secret_id": "ingest/vendor", "key": "api_token"}},
    "headers": {"Accept": "application/json"}
  },
  "resources": [{
    "name": "orders_raw",             // bronze table name: [a-z][a-z0-9_]*, unique in the config
    "path": "orders",                 // relative to base_url
    "params": {"limit": 500},         // static query params
    "records_path": "data",           // dotted path (object keys only) to the records array; "$" if the body is the array
    "id_path": "orderId",             // dotted path to the record id (optional)
    "paginator": null,                // optional per-endpoint override of client.paginator
    "incremental": {                  // optional; without it the endpoint is a snapshot (mode=full only)
      "cursor_path": "updatedAt",     // dotted path to the cursor in each record
      "cursor_type": "iso8601",       // iso8601 | epoch_s | epoch_ms  (ISO without offset = UTC)
      "initial_value": "2020-01-01T00:00:00Z", // ISO-8601 whatever cursor_type is; where the first run and mode=full start
      "start_param": "updated_since", // query param that gets the lower bound
      "end_param": "updated_before",  // query param for the upper bound, if the API has one
      "param_format": "iso8601",      // iso8601 (+00:00) | iso8601_z (Z) | epoch_s | epoch_ms
      "sorted_ascending": false,      // true only if the API returns records in ascending cursor order
      "max_future_s": 86400           // a cursor more than this many seconds past the run start is a bad record
    }
  }]
}
```

- **State identity.** `pipeline_name`, `dataset_name` and `bucket_url` must stay stable
  ([../bronze-contract.md](../bronze-contract.md#state-identity)). `pipeline_name` and
  `dataset_name` match `[a-z][a-z0-9_]*`, like resource names.
- **Paginators and auth** use dlt's `rest_api` config vocabulary unchanged
  (`json_link`, `header_link`, `offset`, `page_number`, `cursor`, `header_cursor`,
  `single_page`, and `json_response`, dlt's alias of `json_link`; auth `bearer`,
  `api_key`, `http_basic`, `oauth2_client_credentials`).
  See the dlt 1.32 REST API source docs for each type's options. `auto` detection is
  rejected: it can guess wrong silently.
- **An `api_key` sent in the query** (`"location": "query"`) is redacted from what is
  stored: the value of the parameter called `name` becomes `REDACTED` in the bronze `url`
  column and the quarantine `.meta.json`, and the rest of the query string is kept. Any
  other secret placed in `resources[].params` is stored as sent; put it in `client.auth`
  or `client.headers` instead.
- **Secret references.** Any value under `client.auth` or `client.headers` may be
  `{"env": "VAR"}`, `{"secret_id": "id"}`, `{"secret_id": "id", "key": "json_key"}`,
  optionally with `"format": "Bearer {}"`. Secrets Manager values are cached per
  container; rotation applies from the next cold start.
- **Several resources in one config** share one client and one run. A broken page in
  any of them fails the whole run, so nothing lands for any of them. Give endpoints that
  should fail independently their own config. A config that mixes incremental and
  snapshot endpoints (like `vendor.json`) picks them per run with the event's `tables`:
  `incremental` and `backfill` fail on a snapshot endpoint ([runs.md](runs.md)).
- **`sorted_ascending`** enables split loading; set it only when the API really returns
  records in ascending cursor order ([runs.md](runs.md#split-loading)).
- **`max_future_s`** (whole seconds, `>= 0`, default `86400`): a record whose cursor is
  later than the run start plus this many seconds lands with `error` set and a null
  cursor, so a sentinel such as `9999-12-31` cannot become the cursor and stop every
  later run. Each run counts them in `future_cursor_rows` and the `FutureCursorRows`
  metric ([broken-responses.md](broken-responses.md)). Raise it only for an API whose
  clock runs ahead.
