"""Silver config: one document describes one silver table. Strict dataclasses, unknown keys rejected.

Keys: docs/silver/design.md S3.
Imports no Spark, so Terraform-side validation (and the tests) can use it without a JVM.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass, field, fields
from datetime import date
from typing import Any
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from bronze.common.config import strict_builder
from bronze.common.layout import partition_folder

KINDS = ("api", "db")
WRITE_MODES = ("scd2", "scd1", "append")
HISTORY_PARTITIONS = ("years", "months")
CASES = ("lower", "upper")  # column cleaning `case` (S12)
EPOCHS = ("epoch_s", "epoch_ms")  # column cleaning `format` values that are not Spark datetime patterns (S12)
FORMAT_TYPES = ("date", "timestamp")  # the only `type`s `format` may parse into
MODES = ("incremental", "full", "backfill")
# What a `deletes_of` config's bronze holds (S13): `keys`, a keys snapshot. A deletes feed would be another value.
DELETES_FROM = ("keys",)
# Keys a `deletes_of` config cannot set: it writes tombstones of the target's versions and creates no table
NOT_WITH_DELETES_OF = (
    "cursor", "hash_exclude", "soft_delete", "filter", "derived", "partition_by", "history_partition",
    "quarantine_retention_days",
)  # fmt: skip
# source_id and table: `<source_id>__<table>` must split unambiguously and be a Glue name (no "__" inside)
_NAME = re.compile(r"^(?!.*__)[a-z][a-z0-9_]*$")
# silver column names: lower case (Glue and Athena fold case); a leading "_" is reserved for metadata columns
_COLUMN = re.compile(r"^[a-z][a-z0-9_]*$")
_WORKER_TYPE = re.compile(r"^[GR]\.[0-9]+X$")


class ConfigError(ValueError):
    pass


_build = strict_builder(ConfigError)


@dataclass(frozen=True, kw_only=True)
class StringCleaning:
    """The cleaning keys that also exist at table level (`string_cleaning`), on the value's text (S12)."""

    trim: bool = False
    case: str | None = None  # "lower" | "upper"
    null_if: tuple[str, ...] | list[str] = ()  # sentinels that become null, matched after trim and case
    map: dict[str, str] = field(default_factory=dict)  # exact replacements, matched like null_if


STRING_CLEANING_KEYS = tuple(f.name for f in fields(StringCleaning))


@dataclass(frozen=True, kw_only=True)
class Cleaning(StringCleaning):
    """A column's cleaning keys (S12), on the value's text before the cast to `type`."""

    expr: str | None = None  # Spark SQL over the column's own name (its value after the earlier steps)
    format: str | None = None  # Spark datetime pattern, or "epoch_s" | "epoch_ms"; type date or timestamp
    source_timezone: str | None = None  # IANA zone of values without an offset; type timestamp
    ignore_stated_offset: bool = False  # with source_timezone: strip a stated Z / ±hh:mm first

    @property
    def cleans(self) -> bool:
        """Whether any cleaning is set: such a column is read as text, cleaned, then cast."""
        return (
            self.trim
            or self.case is not None
            or bool(self.null_if)
            or bool(self.map)
            or self.expr is not None
            or self.format is not None
            or self.source_timezone is not None
        )


@dataclass(frozen=True)
class ApiColumn(Cleaning):
    name: str  # silver column
    path: str  # JSON path into `payload`, e.g. "$.detail.amount.value"
    type: str  # Spark SQL type, e.g. "decimal(18,2)"

    @property
    def top_key(self) -> str:
        return self.path.removeprefix("$.").split(".")[0].split("[")[0]


@dataclass(frozen=True)
class DbColumn(Cleaning):
    """Cleaning on a db column reads its text; `trim` or `case` on a non-string bronze column fails the run."""

    name: str  # silver column
    source: str  # bronze (source) column name
    type: str | None = None  # optional Spark SQL cast


@dataclass(frozen=True)
class Derived:
    name: str
    expr: str  # Spark SQL expression over the silver columns


@dataclass(frozen=True)
class GlueSizing:
    worker_type: str = "G.1X"
    workers: int = 2
    timeout_min: int = 60


@dataclass(frozen=True)
class SilverConfig:
    source_id: str
    table: str
    kind: str
    columns: tuple[ApiColumn, ...] | tuple[DbColumn, ...]
    key: tuple[str, ...]
    cursor: str | None = None
    hash_exclude: tuple[str, ...] = ()
    soft_delete: str | None = None
    filter: str | None = None
    derived: tuple[Derived, ...] = ()
    write_mode: str = "scd2"
    partition_by: tuple[str, ...] = ()
    history_partition: str = "years"
    snapshot_guard: float = 0.5
    glue: GlueSizing = field(default_factory=GlueSizing)
    quarantine_retention_days: int | None = None
    string_cleaning: StringCleaning = field(default_factory=StringCleaning)  # table level (S12)
    # The keys form (S13): the table, in this source, whose keys missing from this config's bronze are tombstoned
    deletes_of: str | None = None
    deletes_from: str | None = None  # what this config's bronze holds; `keys` (the default) with `deletes_of`
    # Not a config key: each untyped or `string` db column with `string_cleaning` merged in, by name, for
    # `db_column`. Set by `from_dict` (build configs with it; `dataclasses.replace` resets it to empty).
    db_if_string: dict[str, DbColumn] = field(default_factory=dict, init=False, repr=False, compare=False)

    def db_column(self, c: DbColumn, bronze_is_string: bool) -> DbColumn:
        """A db column as read: an untyped or `string` one takes `string_cleaning` only when its bronze type is
        string, which only the reader sees."""
        return self.db_if_string.get(c.name, c) if bronze_is_string else c

    @property
    def silver_table(self) -> str:
        """`<source_id>__<table>`: the table's name in the `silver` database; the target's with `deletes_of`."""
        return f"{self.source_id}__{self.deletes_of or self.table}"

    def bronze_dataset(self, bronze_root: str) -> str:
        """`<bronze_root>/<source_id>`: a pipeline's bronze `dataset_name` is its `source_id`."""
        return f"{bronze_root.rstrip('/')}/{self.source_id}"

    def bronze_partition(self, bronze_root: str, mode: str, day: date) -> str:
        """The bronze folder one run reads: `{table, partition_date, mode}` in the bronze layout."""
        return f"{self.bronze_dataset(bronze_root)}/{partition_folder(self.table, day, mode)}"

    @property
    def column_names(self) -> list[str]:
        """The silver data columns: the configured `columns`, then the `derived` ones."""
        return [*(c.name for c in self.columns), *(d.name for d in self.derived)]

    @classmethod
    def from_json(cls, text: str | bytes) -> SilverConfig:
        try:
            data = json.loads(text)
        except ValueError as e:
            raise ConfigError(f"silver config is not valid JSON: {e}") from e
        return cls.from_dict(data)

    @classmethod
    def from_dict(cls, data: Any) -> SilverConfig:
        if not isinstance(data, dict):
            raise ConfigError(f"silver config: expected an object, got {type(data).__name__}")
        kind = data.get("kind")
        if kind not in KINDS:
            raise ConfigError(f"kind must be one of {KINDS}, got {kind!r}")
        column_cls = ApiColumn if kind == "api" else DbColumn
        columns = data.get("columns")
        if not isinstance(columns, list) or not columns:
            raise ConfigError("columns: a non-empty list is required (only listed columns reach silver)")
        derived = data.get("derived", [])
        if not isinstance(derived, list):
            raise ConfigError("derived: expected a list")
        glue = data.get("glue", {})
        string_cleaning = _string_cleaning(data.get("string_cleaning", {}))
        # table-level keys fill the keys a string column does not set; an untyped db column waits for the reader
        column_dicts = columns if all(isinstance(c, dict) for c in columns) else []
        if kind == "api":
            columns = [_with_table_cleaning(c, string_cleaning) for c in column_dicts] or columns
        db_if_string = {
            c["name"]: _build(column_cls, {**_keys(string_cleaning), **c}, f"columns[{i}]")
            for i, c in enumerate(column_dicts)
            if kind == "db"
            and string_cleaning != StringCleaning()
            and _is_string_type(c.get("type")) is not False
            and isinstance(c.get("name"), str)
        }
        if data.get("deletes_of") is not None:
            forbidden = [k for k in NOT_WITH_DELETES_OF if k in data]
            if forbidden:
                raise ConfigError(f"deletes_of: a keys snapshot only tombstones the target's keys; remove {forbidden}")
        elif "deletes_from" in data:
            raise ConfigError("deletes_from needs deletes_of (the table whose deletes it holds)")
        cfg = _build(
            cls,
            data,
            "silver config",
            columns=tuple(_build(column_cls, c, f"columns[{i}]") for i, c in enumerate(columns)),
            derived=tuple(_build(Derived, d, f"derived[{i}]") for i, d in enumerate(derived)),
            glue=_build(GlueSizing, glue, "glue"),
            key=_names(data.get("key"), "key", required=True),
            hash_exclude=_names(data.get("hash_exclude", []), "hash_exclude"),
            partition_by=_names(data.get("partition_by", []), "partition_by"),
            string_cleaning=string_cleaning,
        )
        object.__setattr__(cfg, "db_if_string", db_if_string)  # frozen: the declared field, set once here
        if cfg.deletes_of is not None and cfg.deletes_from is None:
            object.__setattr__(cfg, "deletes_from", DELETES_FROM[0])  # frozen: the default, set once here
        cfg._validate()
        for c in db_if_string.values():
            _cleaning(c, f"columns[{c.name}]")
        return cfg

    def _validate(self) -> None:
        for where, value in (("source_id", self.source_id), ("table", self.table)):
            if not isinstance(value, str) or not _NAME.match(value):
                raise ConfigError(f"{where} must match {_NAME.pattern} (lower case, no '__'): {value!r}")
        names: list[str] = []
        for i, c in enumerate(self.columns):
            _text(c.name, f"columns[{i}].name")
            if not _COLUMN.match(c.name):
                raise ConfigError(f"columns[{i}].name must match {_COLUMN.pattern}: {c.name!r}")
            if isinstance(c, ApiColumn):
                _text(c.type, f"columns[{i}].type")
                if not isinstance(c.path, str) or not c.path.startswith("$."):
                    raise ConfigError(f'columns[{i}].path must be a JSON path starting with "$.": {c.path!r}')
            else:
                _text(c.source, f"columns[{i}].source")
                if c.type is not None:
                    _text(c.type, f"columns[{i}].type")
            _cleaning(c, f"columns[{i}]")
            names.append(c.name)
        for i, c in enumerate(self.columns):
            if c.expr is not None:
                _expr_names_only_itself(c, self.columns, f"columns[{i}].expr")
        for i, d in enumerate(self.derived):
            _text(d.expr, f"derived[{i}].expr")
            if not isinstance(d.name, str) or not _COLUMN.match(d.name):
                raise ConfigError(f"derived[{i}].name must match {_COLUMN.pattern}: {d.name!r}")
            names.append(d.name)
        duplicates = sorted({n for n in names if names.count(n) > 1})
        if duplicates:
            raise ConfigError(f"column names must be unique across columns and derived: {duplicates}")
        known = set(names)
        for where, used in (("key", self.key), ("hash_exclude", self.hash_exclude)):
            unknown = [n for n in used if n not in known]
            if unknown:
                raise ConfigError(f"{where} names columns that are not configured: {unknown}")
        if self.cursor is not None and self.cursor not in known:
            raise ConfigError(f"cursor {self.cursor!r} is not a configured column")
        derived = {d.name for d in self.derived}
        # rows with a null key or cursor are rejected while reading, before `derived` is computed
        for where, used in (("key", self.key), ("cursor", (self.cursor,) if self.cursor else ())):
            clash = sorted(derived.intersection(used))
            if clash:
                raise ConfigError(f"{where} names derived columns, which are computed after rows are read: {clash}")
        for where, value in (("soft_delete", self.soft_delete), ("filter", self.filter)):
            if value is not None:
                _text(value, where)
        if self.write_mode not in WRITE_MODES:
            raise ConfigError(f"write_mode must be one of {WRITE_MODES}, got {self.write_mode!r}")
        if self.soft_delete is not None and self.write_mode != "scd2":
            raise ConfigError("soft_delete needs write_mode scd2 (only scd2 has an _is_deleted column)")
        if self.write_mode == "append" and self.cursor is None:
            raise ConfigError("write_mode append deduplicates on key + cursor: cursor is required")
        if self.history_partition not in HISTORY_PARTITIONS:
            raise ConfigError(f"history_partition must be one of {HISTORY_PARTITIONS}, got {self.history_partition!r}")
        if not _number(self.snapshot_guard) or not 0 <= self.snapshot_guard <= 1:
            raise ConfigError(f"snapshot_guard must be a fraction between 0 and 1, got {self.snapshot_guard!r}")
        g = self.glue
        if not isinstance(g.worker_type, str) or not _WORKER_TYPE.match(g.worker_type):
            raise ConfigError(f"glue.worker_type must look like G.1X or R.2X, got {g.worker_type!r}")
        if not _integer(g.workers) or g.workers < 2:
            raise ConfigError(f"glue.workers must be an integer >= 2, got {g.workers!r}")
        # The silver task waits the run's whole timeout (docs/orchestration/design.md O17); Glue's maximum is 2880.
        if not _integer(g.timeout_min) or not 1 <= g.timeout_min <= 2880:
            raise ConfigError(f"glue.timeout_min must be an integer from 1 to 2880 (48 hours), got {g.timeout_min!r}")
        days = self.quarantine_retention_days
        if days is not None and (not _integer(days) or days < 1):
            raise ConfigError(f"quarantine_retention_days must be an integer >= 1, got {days!r}")
        if self.deletes_of is not None:
            self._validate_deletes_of()

    def _validate_deletes_of(self) -> None:
        """The keys form (S13): the target's key columns only, on db bronze, tombstones in an scd2 table."""
        if not isinstance(self.deletes_of, str) or not _NAME.match(self.deletes_of):
            raise ConfigError(f"deletes_of must match {_NAME.pattern} (lower case, no '__'): {self.deletes_of!r}")
        if self.deletes_of == self.table:
            raise ConfigError(f"deletes_of names its own table {self.table!r}: it must name the target's")
        if self.deletes_from not in DELETES_FROM:
            raise ConfigError(f"deletes_from must be one of {DELETES_FROM}, got {self.deletes_from!r}")
        if self.kind != "db":
            raise ConfigError("deletes_of needs kind db: a keys snapshot is a db `full` landing")
        if self.write_mode != "scd2":
            raise ConfigError(f"deletes_of writes tombstones, which only write_mode scd2 has: got {self.write_mode!r}")
        others = [c.name for c in self.columns if c.name not in self.key]
        if others:
            raise ConfigError(f"deletes_of: columns holds only key columns (a keys snapshot has no others): {others}")


def _string_cleaning(value: Any) -> StringCleaning:
    if not isinstance(value, dict):
        raise ConfigError(f"string_cleaning: expected an object, got {value!r}")
    cleaning = _build(StringCleaning, value, "string_cleaning")
    _string_keys(cleaning, "string_cleaning")
    return cleaning


def _keys(cleaning: StringCleaning) -> dict[str, Any]:
    return {k: getattr(cleaning, k) for k in STRING_CLEANING_KEYS}


def _with_table_cleaning(column: dict, string_cleaning: StringCleaning) -> dict:
    """`column` with the table's `string_cleaning` for the keys it does not set, if its type is string.
    A db column is left alone here (see `SilverConfig.db_column`)."""
    return {**_keys(string_cleaning), **column} if _is_string_type(column.get("type")) else column


def _is_string_type(type_: Any) -> bool | None:
    """True for `string`, None for no type, False for any other."""
    if type_ is None:
        return None
    return isinstance(type_, str) and type_.strip().lower() == "string"


def _string_keys(c: StringCleaning, where: str) -> None:
    if not isinstance(c.trim, bool):
        raise ConfigError(f"{where}.trim must be true or false, got {c.trim!r}")
    if c.case is not None and c.case not in CASES:
        raise ConfigError(f"{where}.case must be one of {CASES}, got {c.case!r}")
    if not isinstance(c.null_if, list | tuple) or not all(isinstance(v, str) for v in c.null_if):
        raise ConfigError(f"{where}.null_if must be a list of strings, got {c.null_if!r}")
    if len(set(c.null_if)) != len(c.null_if):
        raise ConfigError(f"{where}.null_if has duplicate entries: {c.null_if!r}")
    if not isinstance(c.map, dict) or not all(isinstance(v, str) for v in c.map.values()):
        raise ConfigError(f"{where}.map must be an object with string values, got {c.map!r}")


def _cleaning(c: ApiColumn | DbColumn, where: str) -> None:
    _string_keys(c, where)
    if c.expr is not None:
        _text(c.expr, f"{where}.expr")
    if c.format is not None:
        _text(c.format, f"{where}.format")
        if c.type not in FORMAT_TYPES:
            raise ConfigError(f"{where}.format needs type {' or '.join(FORMAT_TYPES)}, got type {c.type!r}")
    if c.source_timezone is not None:
        _text(c.source_timezone, f"{where}.source_timezone")
        if c.type != "timestamp":
            raise ConfigError(f"{where}.source_timezone needs type timestamp, got type {c.type!r}")
        try:
            ZoneInfo(c.source_timezone)
        except (ZoneInfoNotFoundError, ValueError):
            raise ConfigError(
                f"{where}.source_timezone {c.source_timezone!r} is not an IANA time zone (e.g. Africa/Johannesburg)"
            ) from None
        if c.format in EPOCHS:
            raise ConfigError(f"{where}: format {c.format} is UTC by definition; it takes no source_timezone")
    if not isinstance(c.ignore_stated_offset, bool):
        raise ConfigError(f"{where}.ignore_stated_offset must be true or false, got {c.ignore_stated_offset!r}")
    if c.ignore_stated_offset and c.source_timezone is None:
        raise ConfigError(f"{where}.ignore_stated_offset needs source_timezone (the zone the value is read in)")


_QUOTED = re.compile(r"'(?:[^'\\]|\\.|'')*'|\"(?:[^\"\\]|\\.)*\"")  # string literals
_IDENT = re.compile(r"`((?:[^`]|``)+)`|([A-Za-z_][A-Za-z0-9_]*)(\s*\()?")


def _expr_names_only_itself(c: ApiColumn | DbColumn, columns: tuple, where: str) -> None:
    """An `expr` may name only its own column (S12). Best effort: a name in a string literal is ignored, and an
    identifier followed by `(` is a function. A bronze column that is not configured cannot be seen here."""
    others: dict[str, str] = {}
    for o in columns:
        if o is c:
            continue
        for n in (o.name, getattr(o, "source", None)):
            if n is not None and n.lower() != c.name.lower():
                others[n.lower()] = n
    for m in _IDENT.finditer(_QUOTED.sub("''", c.expr)):
        word = m.group(1) or m.group(2)
        if m.group(3) and not m.group(1):
            continue
        if word.replace("``", "`").lower() in others:
            raise ConfigError(
                f"{where} names the other column {others[word.replace('``', '`').lower()]!r}: an expr may name "
                f"only its own column {c.name!r}. Cross-column work is `derived` or a custom job"
            )


def _names(value: Any, where: str, required: bool = False) -> tuple[str, ...]:
    if not isinstance(value, list) or (required and not value):
        raise ConfigError(f"{where}: expected a {'non-empty ' if required else ''}list of strings, got {value!r}")
    for v in value:
        _text(v, where)
    if len(set(value)) != len(value):
        raise ConfigError(f"{where}: duplicate entries {value}")
    return tuple(value)


def _text(value: Any, where: str) -> None:
    if not isinstance(value, str) or not value.strip():
        raise ConfigError(f"{where}: expected a non-empty string, got {value!r}")


def _integer(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _number(value: Any) -> bool:
    return isinstance(value, int | float) and not isinstance(value, bool)
