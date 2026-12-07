"""Lambda handler wiring and config validation."""

import json
from datetime import UTC, datetime, timedelta

import pytest
from conftest import bronze_rows, data_files, event, make_config

from bronze.api import BrokenPageError, ConfigError, RunRequest, SourceConfig
from bronze.api.handler import handler

TOMORROW = f"{datetime.now(UTC).date() + timedelta(days=1)}"


class FakeContext:
    def __init__(self, remaining_ms: int = 900_000) -> None:
        self.remaining_ms = remaining_ms

    def get_remaining_time_in_millis(self) -> int:
        return self.remaining_ms


def test_handler_loads_config_from_config_uri(bucket, api, tmp_path, monkeypatch):
    configs = tmp_path / "configs"
    configs.mkdir()
    (configs / "vendor_events.json").write_text(json.dumps(make_config(bucket, api.base_url)))
    monkeypatch.setenv("CONFIG_URI", configs.as_uri())
    monkeypatch.setenv("DLT_DATA_DIR", str(tmp_path / "dlt"))
    api.upsert(event(1, "2026-11-20T08:00:00Z"))

    result = handler({"source_id": "vendor_events"}, FakeContext())
    assert result["rows"] == {"events_raw": 1} and result["mode"] == "incremental"
    assert result["load_ids"] and not result["is_empty"]
    assert handler({"source_id": "vendor_events"}, FakeContext())["is_empty"]
    assert [r["record_id"] for r in bronze_rows(bucket)] == ["EV-001"]


def test_handler_inline_config_backfill(bucket, api, tmp_path, monkeypatch):
    monkeypatch.setenv("DLT_DATA_DIR", str(tmp_path / "dlt"))
    api.upsert(event(1, "2025-03-02T00:00:00Z"))
    result = handler(
        {
            "config": make_config(bucket, api.base_url),
            "mode": "backfill",
            "window_start": "2025-03-01T00:00:00Z",
            "window_end": "2025-04-01T00:00:00Z",
        },
        None,
    )
    assert result["window_start"] == "2025-03-01T00:00:00+00:00" and result["rows"] == {"events_raw": 1}


def test_handler_lands_under_the_given_partition_date(bucket, api, tmp_path, monkeypatch):
    monkeypatch.setenv("DLT_DATA_DIR", str(tmp_path / "dlt"))
    api.upsert(event(1, "2026-11-20T08:00:00Z"))
    result = handler({"config": make_config(bucket, api.base_url), "partition_date": "2026-03-07"}, FakeContext())
    assert result["partition_date"] == "2026-03-07"
    [f] = data_files(bucket)
    assert f.parent.relative_to(bucket).as_posix() == "vendor/events_raw/year=2026/month=03/day=07/mode=incremental"


def test_handler_raises_broken_page_error_itself(bucket, api, tmp_path, monkeypatch):
    monkeypatch.setenv("DLT_DATA_DIR", str(tmp_path / "dlt"))
    api.override[1] = b"<html>maintenance</html>"
    with pytest.raises(BrokenPageError, match="quarantined"):
        handler({"config": make_config(bucket, api.base_url)}, FakeContext())


def emf_records(out: str) -> list[dict]:
    return [d for line in out.splitlines() if line.startswith("{") and "_aws" in (d := json.loads(line))]


def test_handler_counts_cursors_past_max_future_s_in_an_emf_metric(bucket, api, tmp_path, monkeypatch, capsys):
    monkeypatch.setenv("DLT_DATA_DIR", str(tmp_path / "dlt"))
    in_two_hours = (datetime.now(UTC) + timedelta(hours=2)).isoformat()
    api.upsert(event(1, "2026-11-20T08:00:00Z"), event(2, in_two_hours))
    cfg = make_config(bucket, api.base_url)
    cfg["resources"][0]["incremental"]["max_future_s"] = 3600
    result = handler({"config": cfg}, FakeContext())
    assert result["future_cursor_rows"] == {"events_raw": 1}
    rows = {r["record_id"]: r for r in bronze_rows(bucket)}
    assert rows["EV-002"]["updated_at_utc"] is None and "more than 3600s past the run start" in rows["EV-002"]["error"]
    [emf] = emf_records(capsys.readouterr().out)
    assert emf["_aws"]["CloudWatchMetrics"][0]["Namespace"] == "bronze_api"
    assert emf["_aws"]["CloudWatchMetrics"][0]["Dimensions"] == [["pipeline", "table"]]
    assert (emf["pipeline"], emf["table"], emf["FutureCursorRows"]) == ("test_events", "events_raw", 1)


def test_a_cursor_within_max_future_s_is_a_cursor(bucket, api, tmp_path, monkeypatch, capsys):
    monkeypatch.setenv("DLT_DATA_DIR", str(tmp_path / "dlt"))
    api.upsert(event(1, (datetime.now(UTC) + timedelta(hours=2)).isoformat()))
    result = handler({"config": make_config(bucket, api.base_url)}, FakeContext())  # default 86400
    assert result["future_cursor_rows"] == {"events_raw": 0}
    [row] = bronze_rows(bucket)
    assert row["error"] is None and row["updated_at_utc"] is not None
    [emf] = emf_records(capsys.readouterr().out)
    assert emf["FutureCursorRows"] == 0


@pytest.mark.parametrize("source_id", ["../etc/passwd", "a/b", "", None])
def test_handler_rejects_unsafe_source_ids(source_id, monkeypatch):
    monkeypatch.setenv("CONFIG_URI", "file:///nonexistent")
    with pytest.raises(ValueError, match="source_id"):
        handler({"source_id": source_id}, None)


def test_config_json_env_needs_no_source_id(bucket, api, tmp_path, monkeypatch):
    monkeypatch.setenv("CONFIG_JSON", json.dumps(make_config(bucket, api.base_url)))
    monkeypatch.setenv("DLT_DATA_DIR", str(tmp_path / "dlt"))
    api.upsert(event(1, "2026-11-20T08:00:00Z"))
    assert handler({}, FakeContext())["rows"] == {"events_raw": 1}


def test_config_json_wins_over_event_config_and_uri(bucket, api, tmp_path, monkeypatch):
    from bronze.common.handler import load_config

    good = make_config(bucket, api.base_url)
    other = dict(good, pipeline_name="from_event")
    configs = tmp_path / "configs"
    configs.mkdir()
    (configs / "s.json").write_text(json.dumps(dict(good, pipeline_name="from_uri")))
    monkeypatch.setenv("CONFIG_URI", configs.as_uri())
    monkeypatch.setenv("CONFIG_JSON", json.dumps(dict(good, pipeline_name="from_env")))
    cfg = load_config({"config": other, "source_id": "s"}, SourceConfig, ConfigError)
    assert cfg.pipeline_name == "from_env"
    monkeypatch.delenv("CONFIG_JSON")
    assert load_config({"config": other, "source_id": "s"}, SourceConfig, ConfigError).pipeline_name == "from_event"
    assert load_config({"source_id": "s"}, SourceConfig, ConfigError).pipeline_name == "from_uri"


def test_malformed_config_json_is_config_error(monkeypatch):
    monkeypatch.setenv("CONFIG_JSON", "{nope")
    with pytest.raises(ConfigError, match="CONFIG_JSON"):
        handler({}, None)


def test_load_config_raises_the_error_class_it_is_given(monkeypatch):
    from bronze.common.handler import load_config

    class PackageConfigError(ValueError):
        pass

    monkeypatch.setenv("CONFIG_JSON", "{nope")
    with pytest.raises(PackageConfigError, match="CONFIG_JSON"):
        load_config({}, SourceConfig, PackageConfigError)


def test_db_handler_malformed_config_json(monkeypatch):
    from bronze.db import ConfigError as DbConfigError
    from bronze.db.handler import handler as db_handler

    monkeypatch.setenv("CONFIG_JSON", "{nope")
    with pytest.raises(DbConfigError, match="CONFIG_JSON"):
        db_handler({}, None)


def base_cfg() -> dict:
    return make_config(__import__("pathlib").Path("/tmp/x"), "http://api")


@pytest.mark.parametrize(
    "mutate,match",
    [
        (lambda c: c.update(pipline_name="typo"), "unknown keys"),
        (lambda c: c["resources"][0].update(recordsPath="data"), "unknown keys"),
        (lambda c: c["resources"][0]["incremental"].update(cursor_type="unix"), "cursor_type"),
        (lambda c: c["resources"][0]["incremental"].update(initial_value="yesterday"), "initial_value"),
        (lambda c: c["resources"][0].update(records_path="data[0]"), "dotted"),
        (lambda c: c["resources"][0].update(name="Events-Raw"), "must match"),
        (lambda c: c["client"].update(paginator={"type": "auto"}), "auto-detection"),
        (lambda c: c["resources"][0].update(paginator={"type": "auto"}), "auto-detection"),
        (lambda c: c["resources"][0].update(paginator={}), "auto-detection"),
        (lambda c: c.update(resources=[]), "at least one"),
        (lambda c: c.update(parquet_compression="lz4"), "parquet_compression"),
        (lambda c: c["resources"].append(dict(c["resources"][0])), "unique"),
        (lambda c: c["resources"][0]["incremental"].update(max_future_s=-1), "max_future_s"),
        (lambda c: c["resources"][0]["incremental"].update(max_future_s="1d"), "max_future_s"),
        (lambda c: c["resources"][0]["incremental"].update(max_future_s=True), "max_future_s"),
    ],
)
def test_config_validation(mutate, match):
    cfg = base_cfg()
    mutate(cfg)
    with pytest.raises(ConfigError, match=match):
        SourceConfig.from_dict(cfg)


@pytest.mark.parametrize(
    "ev,match",
    [
        ({"mode": "replace"}, "mode"),
        ({"mode": "backfill", "window_start": "2025-03-01T00:00:00Z"}, "window_end"),
        ({"mode": "backfill", "window_start": "2025-03-02", "window_end": "2025-03-01"}, "after"),
        ({"mode": "incremental", "window_start": "2025-03-01"}, "only valid"),
        ({"partition_date": TOMORROW}, "future"),
        ({"mode": "full", "partition_date": TOMORROW}, "future"),
        ({"partition_date": "07/03/2026"}, "YYYY-MM-DD"),
        ({"partition_date": "20260307"}, "YYYY-MM-DD"),
        ({"partition_date": 20260307}, "YYYY-MM-DD"),
    ],
)
def test_run_request_validation(ev, match):
    with pytest.raises(ConfigError, match=match):
        RunRequest.from_event(ev)


def test_handler_inline_config_one_resource_incremental_without_config_json(bucket, api, tmp_path, monkeypatch):
    monkeypatch.setenv("DLT_DATA_DIR", str(tmp_path / "dlt"))
    monkeypatch.delenv("CONFIG_JSON", raising=False)
    monkeypatch.delenv("CONFIG_URI", raising=False)
    api.upsert(event(1, "2026-11-20T08:00:00Z"))
    cfg = make_config(bucket, api.base_url, pipeline_name="vendor__events_raw")
    assert len(cfg["resources"]) == 1
    result = handler({"config": cfg, "source_id": "vendor"}, FakeContext())
    assert result["mode"] == "incremental" and result["rows"] == {"events_raw": 1}
    assert handler({"config": cfg, "source_id": "vendor"}, FakeContext())["is_empty"]


def test_handler_inline_config_one_resource_full_without_config_json(bucket, api, tmp_path, monkeypatch):
    monkeypatch.setenv("DLT_DATA_DIR", str(tmp_path / "dlt"))
    monkeypatch.delenv("CONFIG_JSON", raising=False)
    monkeypatch.delenv("CONFIG_URI", raising=False)
    api.upsert(event(1, "2026-11-20T08:00:00Z"))
    cfg = make_config(bucket, api.base_url, pipeline_name="vendor__events_raw")
    del cfg["resources"][0]["incremental"]
    result = handler({"config": cfg, "source_id": "vendor", "mode": "full"}, FakeContext())
    assert result["mode"] == "full" and result["rows"] == {"events_raw": 1}
