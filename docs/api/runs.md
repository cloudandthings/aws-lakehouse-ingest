# API run modes and events (`bronze_api`)

The Lambda event selects the run mode and, unless the function has `CONFIG_JSON`, the
config. Config keys are in
[configuration.md](configuration.md); where each mode's files land is in
[../bronze-contract.md](../bronze-contract.md#paths).

| Event | Mode | Window | Cursor state | Path |
|---|---|---|---|---|
| `{"source_id": "x"}` | incremental | `[last cursor, ...)`; `initial_value` on the very first run | Read and advanced | `<partition_date>/mode=incremental` |
| `{"source_id": "x", "mode": "full"}` | full | `[initial_value, run start)` | Untouched | `<partition_date>/mode=full` |
| `{"source_id": "x", "mode": "backfill", "window_start": "...", "window_end": "..."}` | backfill | `[window_start, window_end)` | Untouched | `<partition_date>/mode=backfill` (the run date, not the window start) |
| `{"config": {...}, ...}` | any | | | Inline config instead of `source_id`, for tests and ad hoc runs |

`source_id` must be a plain name (no `/`, not starting with `.`). A function with env
`CONFIG_JSON` (not set by Terraform: a deployed function gets `config` in every event) runs that config: `source_id` is then optional and the
event's `config` is ignored ([../deployment.md](../deployment.md#environment)). Other event
keys are ignored.

**`window_start`** and **`window_end`** (ISO-8601; no offset = UTC) are required with
`mode: backfill` and rejected with any other mode, and `window_end` must be after
`window_start`. Breaking any of these fails with `ConfigError`.

Every event may also carry **`partition_date`** (`YYYY-MM-DD`): the run date, written
as `year=YYYY/month=MM/day=DD` in the path, in every mode. Absent, it is the UTC date when
the invocation starts. A future date fails with `ConfigError`; a past date is allowed. The
whole run lands under that one date, even if it crosses midnight.

Every event may also carry **`tables`**: a non-empty list of resource `name`s. Only those
resources run (in every mode); the other resources are not read and their cursors are left
untouched. An empty list, a non-list or an unknown name fails with `ConfigError`.

Sample events (test data): `tests/fixtures/configs/api/events.json`.

- Endpoints without `incremental` (snapshots) can only run as `mode=full`, and fetch the
  whole endpoint with no window. `incremental` or `backfill` with a snapshot endpoint among
  its resources fails with `ConfigError`; leave it out with `tables`.
- **Upper bounds.** When the API has an `end_param`, the window is sent to it. Without
  one, the API returns everything after the start and records at or past the end are
  dropped client-side. That is correct (filtering is per record) but fetches more.
- **Cursor ties.** If the API's `since` is **exclusive**, a record with exactly the last
  landed timestamp that arrives later (or sits on the next page when a split-loading run
  is cut) is missed. Prefer inclusive `since`; the re-landed duplicate is removed by
  silver.

## Split loading

If every resource in the run is `sorted_ascending`, an incremental run stops extracting
when the time budget runs out (the Lambda's remaining time minus `SAFETY_MARGIN_S`,
default 120, but at least 60 s; or `max_time_s` if smaller). It stops between pages, and
the cursor advances to what landed, and the result says `cut_short`. The drain-loop state
machine re-invokes while `cut_short` is true; a run that was not cut short is **drained**,
whatever rows it landed (an API whose `since` filter is inclusive re-lands its boundary
records on every run, so row counts never decide). The Airflow DAG of a pipeline whose schedule has `loop = true` starts it
([../deployment.md](../deployment.md#orchestration)). For unsorted APIs there is no
limit: a run must finish inside the Lambda timeout, because stopping early would skip
older records on later pages.

## Result and failures

The handler returns:

```json
{"pipeline_name": "vendor_orders", "mode": "incremental", "partition_date": "2026-11-23",
 "window_start": null, "window_end": null,
 "load_ids": ["1795437864.2080688"], "rows": {"orders_raw": 4}, "is_empty": false,
 "time_limited": false, "cut_short": false, "future_cursor_rows": {"orders_raw": 0},
 "started_at": "2026-11-23T12:44:24.174512+00:00"}
```

`rows` counts the rows landed per resource; `is_empty` is true when none landed (a quiet
run also has no `load_ids`). `time_limited` is true when split loading applied to the
run, whether or not the budget ran out; `cut_short` is true only when the budget stopped
extraction (a page arrived after the deadline, so a cut-short run can be followed by one
that has nothing left to fetch). `future_cursor_rows` counts, per incremental
resource, the rows whose cursor was more than `max_future_s` past `started_at`: they
landed with `error` set and a null cursor
([broken-responses.md](broken-responses.md#policy)); the handler also prints it as the
EMF metric `FutureCursorRows` (namespace `bronze_api`, dimensions `pipeline`, `table`).
The handler logs a `run start` line (pipeline,
mode, `partition_date`, window) and a `run done` line (the result) as JSON, from logger
`bronze_api`.

Failures raise, so the invocation is marked failed and the Lambda `Errors` metric fires.
A broken page surfaces as `errorType: "BrokenPageError"` with the quarantine path in the
message ([broken-responses.md](broken-responses.md)). A config or event that fails
validation raises `ConfigError` (an unsafe `source_id` raises `ValueError`). Other
failures during the run, such as an HTTP error after dlt's retries, surface as dlt's
`PipelineStepFailed`.
