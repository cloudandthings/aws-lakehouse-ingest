"""JSON Schemas for the three config documents (config/schemas/*.config.schema.json) agree with config.py.

config.py is authoritative. The schemas mirror it for editors and CI; these tests fail when the two
drift: a dataclass field or enum the schema lacks, or a config one accepts and the other rejects.
The few rules JSON Schema cannot express are listed in PYTHON_ONLY and asserted as such.
"""

from __future__ import annotations

import copy
import dataclasses
import itertools
import json
from pathlib import Path
from typing import Any

import pytest
from jsonschema import Draft202012Validator

import bronze.api.config as api_config
import bronze.db.config as db_config
import silver.config as silver_config
from bronze.db import dialects

ROOT = Path(__file__).resolve().parents[2]
SCHEMAS = ROOT / "config" / "schemas"
EXAMPLES = ROOT / "config" / "examples"


def _validator(name: str) -> Draft202012Validator:
    schema = json.loads((SCHEMAS / name).read_text())
    Draft202012Validator.check_schema(schema)
    return Draft202012Validator(schema)


API = _validator("bronze_api.config.schema.json")
DB = _validator("bronze_db.config.schema.json")
SILVER = _validator("silver.config.schema.json")


def schema_ok(validator: Draft202012Validator, data: dict) -> bool:
    return validator.is_valid(data)


def python_ok(module: Any, data: dict) -> bool:
    cls = module.SilverConfig if module is silver_config else module.SourceConfig
    try:
        cls.from_dict(copy.deepcopy(data))
    except module.ConfigError:
        return False
    return True


def errors(validator: Draft202012Validator, data: dict) -> list[str]:
    return [f"{list(e.absolute_path)}: {e.message}" for e in validator.iter_errors(data)]


# --- the schemas cover every field and enum config.py knows ---------------------------------------


def _props(validator: Draft202012Validator, ref: str) -> set[str]:
    node = validator.schema if ref == "#" else validator.schema["$defs"][ref.removeprefix("#/$defs/")]
    return set(node["properties"])


@pytest.mark.parametrize(
    ("validator", "ref", "cls"),
    [
        (API, "#", api_config.SourceConfig),
        (API, "#/$defs/client", api_config.ClientConfig),
        (API, "#/$defs/resource", api_config.ResourceConfig),
        (API, "#/$defs/incremental", api_config.IncrementalConfig),
        (DB, "#", db_config.SourceConfig),
        (DB, "#/$defs/connection", db_config.ConnectionConfig),
        (DB, "#/$defs/auth", db_config.AuthConfig),
        (DB, "#/$defs/defaults", db_config.Defaults),
        (DB, "#/$defs/table", db_config.TableConfig),
        (DB, "#/$defs/cursor", db_config.CursorConfig),
        (DB, "#/$defs/chunking", db_config.ChunkingConfig),
        (DB, "#/$defs/partition", db_config.PartitionConfig),
        (SILVER, "#", silver_config.SilverConfig),
        (SILVER, "#/$defs/apiColumn", silver_config.ApiColumn),
        (SILVER, "#/$defs/dbColumn", silver_config.DbColumn),
        (SILVER, "#/$defs/derived", silver_config.Derived),
        (SILVER, "#/$defs/glue", silver_config.GlueSizing),
    ],
    ids=lambda x: x if isinstance(x, str) else getattr(x, "__qualname__", None),
)
def test_schema_properties_match_dataclass_fields(validator, ref, cls):
    assert _props(validator, ref) == {f.name for f in dataclasses.fields(cls) if f.init}  # init=False: not a key


def _enum(validator: Draft202012Validator, *path: str) -> tuple:
    node: Any = validator.schema
    for key in path:
        node = node[key]
    return tuple(v for v in node["enum"] if v is not None)


def test_schema_enums_match_code():
    s = API.schema
    assert _enum(API, "properties", "parquet_compression") == api_config.PARQUET_CODECS
    assert _enum(API, "$defs", "incremental", "properties", "cursor_type") == api_config.CURSOR_TYPES
    assert _enum(API, "$defs", "incremental", "properties", "param_format") == api_config.PARAM_FORMATS
    assert s["$defs"]["name"]["pattern"] == api_config._NAME.pattern

    d = DB.schema["$defs"]
    assert _enum(DB, "properties", "parquet_compression") == db_config.PARQUET_CODECS
    assert _enum(DB, "$defs", "defaults", "properties", "backend") == db_config.BACKENDS
    assert _enum(DB, "$defs", "table", "properties", "backend") == db_config.BACKENDS
    assert _enum(DB, "$defs", "cursor", "properties", "type") == db_config.CURSOR_TYPES
    assert _enum(DB, "$defs", "chunking", "properties", "strategy") == db_config.CHUNKING_STRATEGIES
    assert _enum(DB, "$defs", "auth", "properties", "type") == db_config.AUTH_TYPES
    assert _enum(DB, "$defs", "isolationLevel") == dialects.ISOLATION_LEVELS
    assert d["name"]["pattern"] == db_config._NAME.pattern
    assert d["connection"]["properties"]["dialect"]["pattern"] == db_config._DIALECT.pattern
    assert _enum(SILVER, "properties", "kind") == silver_config.KINDS
    assert _enum(SILVER, "properties", "write_mode") == silver_config.WRITE_MODES
    assert _enum(SILVER, "properties", "history_partition") == silver_config.HISTORY_PARTITIONS
    assert _enum(SILVER, "$defs", "case") == silver_config.CASES
    epoch_rule, format_rule = SILVER.schema["$defs"]["timeKeys"]["allOf"][:2]
    assert tuple(epoch_rule["if"]["properties"]["format"]["enum"]) == silver_config.EPOCHS
    assert tuple(format_rule["then"]["properties"]["type"]["enum"]) == silver_config.FORMAT_TYPES
    assert SILVER.schema["$defs"]["name"]["pattern"] == silver_config._NAME.pattern
    assert SILVER.schema["$defs"]["column"]["pattern"] == silver_config._COLUMN.pattern
    assert SILVER.schema["$defs"]["glue"]["properties"]["worker_type"]["pattern"] == silver_config._WORKER_TYPE.pattern
    not_cx = d["if.dialectNotConnectorx"]["properties"]["connection"]["properties"]["dialect"]["not"]["enum"]
    assert tuple(not_cx) == dialects.CONNECTORX_DIALECTS


# --- shipped examples --------------------------------------------------------------------------


@pytest.mark.parametrize("name", ["vendor_orders.json", "vendor_countries.json", "vendor.json"])
def test_api_examples_valid(name):
    data = json.loads((EXAMPLES / "api" / name).read_text())
    assert errors(API, data) == []
    assert python_ok(api_config, data)


@pytest.mark.parametrize("name", sorted(p.name for p in (EXAMPLES / "silver").glob("*.json")))
def test_silver_examples_valid(name):
    data = json.loads((EXAMPLES / "silver" / name).read_text())
    assert errors(SILVER, data) == []
    assert python_ok(silver_config, data)


@pytest.mark.parametrize("name", sorted(p.name for p in (EXAMPLES / "silver").glob("*.json")))
def test_silver_examples_name_a_bronze_example_table(name):
    """The pipeline examples pair them: silver reads <bronze_root>/<source_id>/<table>, so source_id is the
    bronze dataset_name and table one of its resources/tables."""
    silver = json.loads((EXAMPLES / "silver" / name).read_text())
    bronze = [json.loads(p.read_text()) for d in ("api", "db") for p in (EXAMPLES / d).glob("*.json")]
    tables = {
        t["name"]
        for b in bronze
        if isinstance(b, dict) and b.get("dataset_name") == silver["source_id"]
        for t in b.get("resources", b.get("tables", []))
    }
    assert silver["table"] in tables


def test_db_example_valid():
    data = json.loads((EXAMPLES / "db" / "core_banking.json").read_text())
    assert errors(DB, data) == []


# --- bronze_api: schema and config.py agree ----------------------------------------------------

API_BASE = {
    "pipeline_name": "vendor_orders",
    "dataset_name": "vendor",
    "bucket_url": "s3://b/bronze",
    "client": {
        "base_url": "https://api.example/",
        "paginator": {"type": "json_link", "next_url_path": "next"},
        "auth": {"type": "bearer", "token": {"secret_id": "s", "key": "token", "format": "Bearer {}"}},
        "headers": {"Accept": "application/json", "X-Key": {"env": "KEY"}},
    },
    "resources": [
        {
            "name": "orders_raw",
            "path": "orders",
            "records_path": "$.data",
            "id_path": "id",
            "incremental": {
                "cursor_path": "updatedAt",
                "initial_value": "2020-01-01T00:00:00Z",
                "start_param": "since",
                "cursor_type": "epoch_ms",
                "param_format": "epoch_s",
                "sorted_ascending": True,
            },
        },
        {"name": "countries_raw", "path": "countries", "records_path": "$", "paginator": {"type": "single_page"}},
    ],
}


def _set(data: dict, path: str, value: Any) -> dict:
    """A copy of `data` with `path` (dotted; list indexes as digits) set to `value`, or removed for DEL."""
    out = copy.deepcopy(data)
    *parents, last = path.split(".")
    node: Any = out
    for key in parents:
        node = node[int(key)] if isinstance(node, list) else node[key]
    if value is DEL:
        del node[last]
    else:
        node[int(last) if isinstance(node, list) else last] = value
    return out


DEL = object()
# config.py rejects it but JSON Schema cannot express the rule (uniqueness by property, comparing two
# values, IANA zone lookup, calendar ranges in a timestamp): the schema accepts.
PYTHON_ONLY = "python_only"

API_CASES = [
    ("pipeline_name", "Orders", False),
    ("dataset_name", "1vendor", False),
    ("typo_key", 1, False),
    ("parquet_compression", "lz4", False),
    ("parquet_compression", "none", True),
    ("quarantine_url", None, True),
    ("resources", [], False),
    ("client", DEL, False),
    ("client.paginator", {"type": "auto"}, False),
    ("client.paginator", {"next_url_path": "next"}, False),
    ("resources.0.paginator", {"type": "auto"}, False),
    ("resources.0.paginator", {}, False),
    ("resources.0.paginator", None, True),
    ("client.paginator", {"type": "offset", "limit": 100, "offset_param": "o"}, True),
    ("client.paginator", {"type": "page_number", "page_param": "p", "total_path": None}, True),
    ("client.paginator", {"type": "header_cursor", "cursor_key": "X-Next"}, True),
    ("client.auth", None, True),
    ("client.auth", {"type": "http_basic", "username": "u", "password": {"env": "PW"}}, True),
    ("client.auth", {"type": "api_key", "name": "X-Key", "location": "query", "api_key": {"secret_id": "s"}}, True),
    ("client.headers", {"A": "b"}, True),
    ("resources.0.name", "Orders", False),
    ("resources.0.records_path", "data.items", True),
    ("resources.0.records_path", "", True),
    ("resources.0.records_path", "data[0]", False),
    ("resources.0.records_path", "data.*", False),
    ("resources.0.records_path", "a..b", False),
    ("resources.0.incremental", None, True),
    ("resources.0.incremental.cursor_type", "unix", False),
    ("resources.0.incremental.param_format", "iso8601_z", True),
    ("resources.0.incremental.param_format", "rfc1123", False),
    ("resources.0.incremental.initial_value", "2020-01-01", True),
    ("resources.0.incremental.initial_value", "2020-01-01T00:00:00+02:00", True),
    ("resources.0.incremental.initial_value", "2020-01-01T00:00:00.123456", True),
    ("resources.0.incremental.initial_value", "yesterday", False),
    ("resources.0.incremental.initial_value", "2020-13-45", PYTHON_ONLY),
    ("resources.0.incremental.start_param", DEL, False),
    ("resources.0.incremental.extra", 1, False),
]


@pytest.mark.parametrize(("path", "value", "valid"), API_CASES, ids=lambda x: repr(x)[:40])
def test_api_schema_agrees_with_config(path, value, valid):
    data = _set(API_BASE, path, value)
    assert python_ok(api_config, data) is (valid is True)
    assert schema_ok(API, data) is (valid is not False), errors(API, data)


def test_api_duplicate_resource_names_python_only():
    data = _set(API_BASE, "resources.1.name", "orders_raw")
    assert not python_ok(api_config, data)
    assert schema_ok(API, data)  # uniqueness by property is beyond JSON Schema


# --- bronze_db: schema and config.py agree ----------------------------------------------------

DB_BASE = json.loads((EXAMPLES / "db" / "core_banking.json").read_text())

DB_CASES = [
    ("typo_key", 1, False),
    ("tables", [], False),
    ("max_time_s", 0, False),
    ("defaults", {"backend": "sqlalchemy"}, False),
    ("defaults", {"batch_size": 0}, False),
    ("defaults", {}, True),
    ("connection.port", 70000, False),
    ("connection.port", {"env": "PORT"}, True),
    ("connection.host", "", False),
    ("connection.host", {"secret_id": "x", "format": "{}"}, False),
    ("connection.database", DEL, False),
    ("connection.service_name", "ORCL", False),
    ("connection.path", "/tmp/x.db", False),
    ("connection.dialect", "Postgres", False),
    ("connection.dialect", "postgresql+psycopg", True),
    ("connection.isolation_level", "CHAOS", False),
    ("connection.isolation_level", None, True),
    ("connection.driver_options", {"Encrypt": "yes", "Timeout": 30, "Key": {"env": "K"}}, True),
    ("connection.driver_options", {"Encrypt": True}, False),
    ("connection.auth", {"type": "password", "principal": "x"}, False),
    ("connection.auth", {"principal": None}, True),
    ("connection.auth", {"type": "kerberos", "principal": "p", "keytab": {"secret_id": "k"}, "krb5_conf": "/e"}, True),
    ("connection.auth", {"type": "kerberos", "keytab": "plain"}, False),
    ("connection.naive_timezone", None, False),
    ("connection.naive_timezone", "Mars/Olympus", PYTHON_ONLY),
    ("tables.0.name", "Transactions", False),
    ("tables.0.table", DEL, False),
    ("tables.0.table", "", False),
    ("tables.0.query", "SELECT 1", False),
    ("tables.1.columns", ["BranchCode", "_extracted_at"], False),
    ("tables.1.columns", [""], False),
    ("tables.1.batch_size", 0, False),
    ("tables.1.backend", "sqlalchemy", False),
    ("tables.1.cursor", {"column": "Id", "type": "integer", "initial_value": 0, "lag": 1.5}, False),
    ("tables.1.cursor", {"column": "Id", "type": "integer", "initial_value": "0"}, False),
    ("tables.1.cursor", {"column": "Id", "type": "integer", "initial_value": 0, "lag": 10}, True),
    ("tables.1.cursor", {"column": "At", "type": "timestamp", "initial_value": 0}, False),
    ("tables.1.cursor", {"column": "At", "type": "timestamp", "initial_value": "2020-01-01", "lag": -1}, False),
    ("tables.1.cursor", {"column": "A", "type": "integer", "initial_value": 0, "include_null_cursor": 0}, False),
    ("tables.1.cursor", {"column": "_extracted_at", "type": "integer", "initial_value": 0}, False),
    ("tables.0.primary_key", None, False),  # lag and keyset need it
    ("tables.0.cursor.lag", 0, True),
    ("tables.0.chunking", {"strategy": "stream", "page_size": 5}, False),
    ("tables.0.chunking", {"strategy": "stream", "order_by": []}, True),
    ("tables.0.chunking", {"strategy": "keyset", "order_by": ["UpdatedAt", "TransactionId"]}, False),
    ("tables.0.chunking", {"strategy": "keyset", "page_size": 5}, False),
    ("tables.0.chunking", {"strategy": "hash"}, False),
    ("tables.0.chunking.order_by", ["TransactionId", "UpdatedAt"], PYTHON_ONLY),  # must start with the cursor
    ("tables.0.columns", ["UpdatedAt"], PYTHON_ONLY),  # order_by outside columns
    ("tables.0.partition", {"column": "TransactionId", "num": 4}, False),  # keyset
    ("tables.0.partition", {"column": "TransactionId", "num": 0}, False),
    ("tables.1.partition", {"column": "BranchCode", "num": 4}, False),  # pyarrow; and mssql + isolation_level
    ("tables.1", {"name": "q", "query": "SELECT 1", "schema": "dbo"}, False),
    ("tables.1", {"name": "q", "query": "SELECT 1 AS x"}, True),
    ("tables.1.name", "transactions", PYTHON_ONLY),  # duplicate
]


@pytest.mark.parametrize(("path", "value", "valid"), DB_CASES, ids=lambda x: repr(x)[:40])
def test_db_schema_agrees_with_config(path, value, valid):
    data = _set(DB_BASE, path, value)
    assert python_ok(db_config, data) is (valid is True)
    assert schema_ok(DB, data) is (valid is not False), errors(DB, data)


def test_db_null_chunking_rejected_by_schema():
    assert not schema_ok(DB, _set(DB_BASE, "tables.0.chunking", None))


@pytest.mark.xfail(strict=True, raises=AttributeError, reason='config.py: "chunking": null is not a ConfigError')
def test_db_null_chunking_is_a_config_error():
    assert not python_ok(db_config, _set(DB_BASE, "tables.0.chunking", None))


# Every combination of the knobs that decide a table's backend and what that backend allows
# (dialect, defaults/table backend, isolation level, auth, partition, max_time_s, chunking):
# schema and config.py must give the same verdict on each.

_ADDRESS = {
    "sqlite": {"path": "/tmp/x.db"},
    "oracle": {"host": "h", "service_name": "s"},
    "snowflake": {},  # a dialect bronze_db has no entry for
}


def _db_matrix():
    names = [*dialects.DIALECTS, "snowflake"]
    levels = [None, *dialects.ISOLATION_LEVELS]
    backends = [None, "connectorx", "pyarrow"]
    for dialect, default_be, table_be, level, kerberos, partition, max_time, keyset in itertools.product(
        names, backends, backends, levels, (False, True), (False, True), (False, True), (False, True)
    ):
        table = {"name": "t", "table": "T", "primary_key": ["id"], "backend": table_be}
        table["cursor"] = {"column": "id", "type": "integer", "initial_value": 0}
        if keyset:
            table["chunking"] = {"strategy": "keyset", "order_by": ["id"], "page_size": 10}
        if partition:
            table["partition"] = {"column": "id", "num": 2}
        connection = {"dialect": dialect, **_ADDRESS.get(dialect, {"host": "h", "database": "d"})}
        connection["isolation_level"] = level
        if kerberos:
            connection["auth"] = {"type": "kerberos"}
        yield {
            "pipeline_name": "p",
            "dataset_name": "d",
            "bucket_url": "s3://b",
            "max_time_s": 60 if max_time else None,
            "defaults": {"backend": default_be},
            "connection": connection,
            "tables": [table],
        }


def test_db_schema_agrees_with_config_on_backend_rules():
    disagreements = []
    for data in _db_matrix():
        py, sc = python_ok(db_config, data), schema_ok(DB, data)
        if py != sc:
            disagreements.append((py, sc, data))
    assert not disagreements, f"{len(disagreements)} disagree; first: {disagreements[0]}"


# --- silver_glue: schema and config.py agree ----------------------------------------------------

SILVER_BASE = json.loads((EXAMPLES / "silver" / "silver_vendor_orders.json").read_text())
SILVER_DB_BASE = {
    "source_id": "core_banking",
    "table": "transactions",
    "kind": "db",
    "columns": [
        {"name": "transaction_id", "source": "TransactionId"},
        {"name": "amount", "source": "Amount", "type": "decimal(18,2)"},
    ],
    "key": ["transaction_id"],
}

SILVER_CASES = [
    ("typo_key", 1, False),
    ("source_id", "Vendor", False),
    ("source_id", "vendor__x", False),
    ("source_id", "vendor_x", True),
    ("source_id", "1vendor", False),
    ("table", "orders__raw", False),
    ("table", DEL, False),
    ("kind", "file", False),
    ("kind", DEL, False),
    ("columns", [], False),
    ("columns", DEL, False),
    ("columns.0.path", "orderId", False),
    ("columns.0.path", "$.order.id", True),
    ("columns.0.type", "", False),
    ("columns.0.type", DEL, False),
    ("columns.0.source", "OrderId", False),  # a db column key on an api config
    ("columns.0.name", "OrderId", False),
    ("columns.0.name", "_order_id", False),  # "_" is for metadata columns
    ("columns.1.name", "order_id", PYTHON_ONLY),  # duplicate
    ("columns.1.trim", True, True),
    ("columns.1.trim", False, True),
    ("columns.1.trim", "yes", False),
    ("columns.1.trim", None, False),
    ("columns.1.case", "lower", True),
    ("columns.1.case", "upper", True),
    ("columns.1.case", "title", False),
    ("columns.1.case", None, True),
    ("columns.2.trim", True, True),  # a non-string column: cleaned as text, then cast
    ("columns.1.null_if", ["", "N/A"], True),
    ("columns.1.null_if", [], True),
    ("columns.1.null_if", "N/A", False),
    ("columns.1.null_if", [1], False),
    ("columns.1.null_if", ["a", "a"], False),
    ("columns.1.map", {"Y": "true"}, True),
    ("columns.1.map", {}, True),
    ("columns.1.map", {"Y": 1}, False),
    ("columns.1.map", ["Y"], False),
    ("columns.2.expr", "regexp_replace(amount, '[^0-9.]', '')", True),
    ("columns.2.expr", "", False),
    ("columns.2.expr", None, True),  # null is unset, as for case
    ("columns.2.expr", 5, False),
    ("columns.2.expr", "amount", True),  # its own column's name: the value after the earlier steps
    ("columns.2.expr", "amount || status", PYTHON_ONLY),  # names another configured column
    ("columns.4.format", "dd/MM/yyyy HH:mm", True),
    ("columns.4.format", "epoch_ms", True),
    ("columns.4.format", "", False),
    ("columns.4.format", None, True),
    ("columns.2.format", "epoch_s", False),  # only on date and timestamp
    ("columns.4.source_timezone", "Africa/Johannesburg", True),
    ("columns.4.source_timezone", "Mars/Olympus", PYTHON_ONLY),  # not an IANA zone
    ("columns.4.source_timezone", "", False),
    ("columns.4.source_timezone", None, True),
    ("columns.1.source_timezone", "Africa/Johannesburg", False),  # only on timestamp
    ("columns.4.ignore_stated_offset", True, False),  # only with source_timezone
    ("columns.4.ignore_stated_offset", False, True),
    ("columns.4.ignore_stated_offset", "yes", False),
    ("key", [], False),
    ("key", DEL, False),
    ("key", ["order_id", "order_id"], False),
    ("key", ["nope"], PYTHON_ONLY),
    ("cursor", None, True),
    ("cursor", "nope", PYTHON_ONLY),
    ("hash_exclude", ["status"], True),
    ("hash_exclude", ["nope"], PYTHON_ONLY),
    ("soft_delete", "status = 'deleted'", False),  # base is scd1: only scd2 has _is_deleted
    ("soft_delete", None, True),
    ("soft_delete", "", False),
    ("filter", "amount > 0", True),
    ("filter", None, True),
    ("derived", [{"name": "amount_cents", "expr": "amount * 100"}], True),
    ("derived", [{"name": "amount_cents"}], False),
    ("derived", [{"name": "status", "expr": "upper(status)"}], PYTHON_ONLY),  # duplicates a column
    ("derived", [{"name": "x", "expr": "1", "type": "int"}], False),
    ("write_mode", "scd3", False),
    ("write_mode", "scd1", True),
    ("write_mode", "append", True),
    ("partition_by", ["days(updated_at)", "bucket(16, order_id)"], True),
    ("partition_by", [""], False),
    ("history_partition", "months", True),
    ("history_partition", "days", False),
    ("snapshot_guard", 0, True),
    ("snapshot_guard", 1.5, False),
    ("snapshot_guard", True, False),
    ("glue", {}, True),
    ("glue", {"worker_type": "G.2X", "workers": 10, "timeout_min": 120}, True),
    ("glue", {"worker_type": "large"}, False),
    ("glue", {"workers": 1}, False),
    ("glue", {"timeout_min": 0}, False),
    ("glue", {"memory": 4}, False),
    ("quarantine_retention_days", 30, True),
    ("quarantine_retention_days", 0, False),
    ("quarantine_retention_days", None, True),
]

SILVER_TIME_CASES = [
    ({"type": "date", "format": "dd/MM/yyyy"}, True),
    ({"type": "date", "format": "epoch_s"}, True),
    ({"type": "date", "source_timezone": "Africa/Johannesburg"}, False),
    ({"type": "timestamp", "source_timezone": "Europe/London", "ignore_stated_offset": True}, True),
    ({"type": "timestamp", "source_timezone": "UTC", "format": "yyyy-MM-dd HH:mm"}, True),
    ({"type": "timestamp", "source_timezone": "UTC", "format": "epoch_s"}, False),  # epochs are UTC
    ({"type": "timestamp", "source_timezone": "UTC", "ignore_stated_offset": True, "format": "epoch_ms"}, False),
]


@pytest.mark.parametrize(("path", "value", "valid"), SILVER_CASES, ids=lambda x: repr(x)[:40])
def test_silver_schema_agrees_with_config(path, value, valid):
    data = _set(SILVER_BASE, path, value)
    assert python_ok(silver_config, data) is (valid is True)
    assert schema_ok(SILVER, data) is (valid is not False), errors(SILVER, data)


SILVER_DB_CASES = [
    ("columns.0.type", None, True),
    ("columns.0.path", "$.x", False),  # an api column key on a db config
    ("columns.0.source", "", False),
    ("columns.0.trim", True, True),
    ("columns.0.trim", "yes", False),
    ("columns.0.case", "upper", True),
    ("columns.0.case", "title", False),
    ("columns.0.null_if", ["-1"], True),
    ("columns.0.null_if", "-1", False),
    ("columns.0.map", {"a": "b"}, True),
    ("columns.0.map", {"a": 1}, False),
    ("columns.0.expr", "upper(id)", True),
    ("columns.0.expr", "", False),
    ("columns.0.format", "epoch_s", False),  # db without type: only on date and timestamp
    ("columns.0.source_timezone", "UTC", False),  # db without type: only on timestamp
    ("write_mode", "append", False),  # append needs a cursor
    ("cursor", "amount", True),
    ("soft_delete", "amount < 0", True),  # write_mode defaults to scd2
    ("soft_delete", None, True),
]


@pytest.mark.parametrize(("path", "value", "valid"), SILVER_DB_CASES, ids=lambda x: repr(x)[:40])
def test_silver_db_schema_agrees_with_config(path, value, valid):
    data = _set(SILVER_DB_BASE, path, value)
    assert python_ok(silver_config, data) is (valid is True)
    assert schema_ok(SILVER, data) is (valid is not False), errors(SILVER, data)


@pytest.mark.parametrize(("keys", "valid"), SILVER_TIME_CASES, ids=lambda x: repr(x)[:60])
def test_silver_time_keys_schema_agrees_with_config(keys, valid):
    api = _set(SILVER_BASE, "columns.4", {"name": "updated_at", "path": "$.updatedAt", **keys})
    db = _set(SILVER_DB_BASE, "columns.1", {"name": "amount", "source": "Amount", **keys})
    for data in (api, db):
        assert python_ok(silver_config, data) is valid
        assert schema_ok(SILVER, data) is valid, errors(SILVER, data)


@pytest.mark.parametrize(("write_mode", "valid"), [("scd2", True), ("scd1", False), ("append", False)])
def test_silver_soft_delete_needs_scd2(write_mode, valid):
    data = _set(_set(_set(SILVER_DB_BASE, "cursor", "amount"), "write_mode", write_mode), "soft_delete", "amount < 0")
    assert python_ok(silver_config, data) is valid
    assert schema_ok(SILVER, data) is valid, errors(SILVER, data)


def test_silver_append_with_cursor_is_valid():
    data = _set(_set(SILVER_DB_BASE, "cursor", "amount"), "write_mode", "append")
    assert python_ok(silver_config, data) and schema_ok(SILVER, data)
