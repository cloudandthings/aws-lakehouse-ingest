# Broken responses and API operations (`bronze_api`)

The rule: **stop when the page is not data; continue when one record is bad.** Why, and
the evidence, is in [design.md](design.md#54-broken-response-policy).

## Policy

| What the API returned | What happens |
|---|---|
| 2xx, but not JSON, empty, truncated, records key missing / `null` / not an array, or the records key duplicated | Raw body + metadata written to `_quarantine/`. The run **fails** with `BrokenPageError`, **nothing** from the run lands (not even earlier good pages), and the cursor does not move, so the next run retries. A page that stays broken fails every run: alarm on it. |
| A record that isn't an object, whose id is missing or not a scalar, or whose cursor is missing / unparseable | Lands verbatim with `error` set. Its cursor is null unless it parsed. The run continues. Parseable cursors advance the cursor, even on a row whose id is bad. |
| A record whose cursor is more than `incremental.max_future_s` (default 86400) past the run start, such as a `9999-12-31` sentinel | Lands verbatim with `error` set (`<cursor_path> '<value>' is more than <N>s past the run start <started_at>`) and a null cursor, so it cannot become the cursor and make every later run ask for records after it. The run continues, and later records are still ingested. Counted in the run's `future_cursor_rows` and the `FutureCursorRows` metric. |
| `NaN` / `Infinity` inside a record | Lands verbatim like any record (`error` null). Spark cannot parse it, so silver quarantines it. |
| Body is valid JSON but not valid UTF-8 | One row for the whole page: bytes in `payload_raw`, `error` set. The run continues. |
| `"data": []` | Normal: no rows. A quiet run writes no files and no load marker. |
| HTTP 4xx / 5xx | dlt retries 429, 5xx and connection errors per its runtime config (`RUNTIME__REQUEST_MAX_ATTEMPTS`), then the run fails; other 4xx fail at once. Nothing is quarantined, and the cursor does not move. |

Quarantined pages land at
`<quarantine_url>/_quarantine/<pipeline_name>/<endpoint>/year=/month=/day=/<ts>_page<N>.body`
plus `.meta.json` (`pipeline`, `url`, `status`, `content_type`, `fetched_at`, `page_seq`, `error`;
`url` has a query `api_key` redacted, as in bronze)
([../bronze-contract.md](../bronze-contract.md#paths)). `<endpoint>` is the resource `path`
with `/` replaced by `_`, and the date is when the page was quarantined (UTC), not
`partition_date`.

## Operations

- **`BrokenPageError` alarm:** open the quarantined `.body` and `.meta.json`. Common
  causes are an HTML maintenance page, a 200 carrying an error object, or a truncated
  body. The function fails every run until the API recovers; nothing is lost, because
  the cursor has not moved. If the vendor changed the response shape, fix `records_path`
  in the config.
- **Rows with `error`** are expected occasionally. Silver routes them to its quarantine
  table. A sudden rise usually means the vendor changed a field name (`missing <id_path>`,
  `bad <cursor_path>: ...`).
- **`FutureCursorRows`** (CloudWatch EMF, namespace `bronze_api`, dimensions `pipeline`
  and `table`): printed after every successful run, one record per incremental
  resource, counting the rows whose cursor was too far in the future. Alarm on any
  non-zero value: the vendor is sending a sentinel or its clock is wrong. Those records
  are in bronze but not in the cursor, so silver sees them with `error` set; once the
  vendor corrects the value, the record lands normally on a later run if its corrected
  cursor is after the current one (otherwise a `full` run or a backfill picks it up).
- **A quiet run leaves no trace in bronze** (no rows, no load marker). Monitor runs
  through Lambda metrics, not bronze.
- **Adding a source** needs no code change, unless the API needs a paginator or auth
  that dlt does not have.
