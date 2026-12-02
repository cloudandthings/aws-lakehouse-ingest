"""Column cleaning (docs/silver/design.md S12): one configured column's cleaning as one Spark `Column`.

The steps run on the value's text in a fixed order: `trim`, `case`, `null_if`, `map`, then `expr` (`clean`); then the
cast to the column's `type`, parsing with `format` when set, then `source_timezone` (`cast`). config.py holds the
keys and stays free of Spark; this module holds what they mean. Every built-in step uses `try_*` functions: a value
that cannot be cleaned or cast is null, and never fails the run. `expr` runs under ANSI mode and can fail the run.
"""

from __future__ import annotations

from pyspark.sql import Column
from pyspark.sql import functions as F

from .config import ApiColumn, DbColumn

# Java regex. Removed: BOM, zero-width space/non-joiner/joiner, and control characters except tab, LF, CR
_INVISIBLE = r"[\x{FEFF}\x{200B}-\x{200D}\p{Cc}&&[^\t\n\r]]"
# Every Unicode space (\p{Z}: NBSP, U+3000, line and paragraph separators...), tab, LF and CR, as runs
_SPACES = r"[\p{Z}\t\n\r]+"


def trim(text: Column) -> Column:
    """`trim: true`. Spark's own `trim` removes only the ASCII space; after the collapse, it is the only one left."""
    return F.trim(F.regexp_replace(F.regexp_replace(text, _INVISIBLE, ""), _SPACES, " "))


EXPR_INPUT = "_expr_in_"  # the staged column holding the text an `expr` reads as its own column


def expr_input(c: ApiColumn | DbColumn) -> str:
    return EXPR_INPUT + c.name


def before_expr(c: ApiColumn | DbColumn, text: Column) -> Column:
    """`text` after the steps that run before `expr`, in the fixed order."""
    if c.trim:
        text = trim(text)
    if c.case == "lower":
        text = F.lower(text)
    elif c.case == "upper":
        text = F.upper(text)
    if c.null_if:
        text = F.when(~text.isin(*c.null_if), text)  # a null text stays null; a sentinel matches no branch
    if c.map:
        pairs = [F.lit(x) for kv in c.map.items() for x in kv]
        text = F.coalesce(F.create_map(*pairs)[text], text)  # unmapped (or null) passes through
    return text


def expr(c: ApiColumn | DbColumn) -> Column:
    """`expr`: Spark SQL naming only its own column. The text before `expr` must be staged in the DataFrame as
    `expr_input(c)` (readers do it with `before_expr`); a lambda variable named like the column binds it, and it
    shadows any column of that name. Runs under ANSI mode: a bad cast inside it fails the run."""
    return F.expr(f"transform(array(`{expr_input(c)}`), `{c.name}` -> {c.expr})")[0]


def clean(c: ApiColumn | DbColumn, text: Column) -> Column:
    """The column's cleaned text: `text` after its cleaning steps, in the fixed order. With `expr`, the text must
    also be staged (see `expr`) and `text` is not read again."""
    return expr(c) if c.expr is not None else before_expr(c, text)


# Spark's timestamp range (0001-01-01 to 9999-12-31) in seconds since the epoch; outside it an epoch is null
_EPOCH_RANGE_S = (-62135596800, 253402300799)
_EPOCH_UNIT_S = {"epoch_s": 1, "epoch_ms": 1000}


def epoch(text: Column, unit: str) -> Column:
    """`format: epoch_s` / `epoch_ms`: the number in `text` (fractions allowed) as a UTC timestamp."""
    per_second = _EPOCH_UNIT_S[unit]
    number = text.try_cast("decimal(38,9)")
    low, high = (bound * per_second for bound in _EPOCH_RANGE_S)
    micros = F.try_multiply(number, F.lit(1_000_000 // per_second)).cast("bigint")
    return F.when(number.between(low, high), F.timestamp_micros(micros))


# A stated offset: `Z`, `±hh`, `±hhmm` or `±hh:mm` at the end, right after a time (`10:00`, `10:00:00.5`), so
# the day of a bare date (`2026-11-20`) is not taken for one
_STATED_OFFSET = r"(?<=\d:\d{2}(?::\d{2}(?:[.,]\d{1,9})?)?)\s?(?:[zZ]|[+-]\d{2}(?::?\d{2})?)$"


def cast(c: ApiColumn | DbColumn, text: Column, stated_offset: Column | None = None) -> Column:
    """The column's typed value from its cleaned text: `try_cast` to `type` or parsed with `format`, then moved
    from `source_timezone` to UTC unless the value states its offset.

    `stated_offset` says whether the value states its offset when the text cannot show it (a db bronze timestamp
    column); None reads it from the text. `ignore_stated_offset` strips a stated offset from the text first.

    Needs `spark.sql.session.timeZone` = UTC (job.session sets it): `_parse` reads offset-less text in the session
    zone, and `to_utc_timestamp` takes the result's UTC wall clock as time in `source_timezone`. A value that
    states its offset (or an aware db timestamp, whose text round-trips in any zone) keeps its instant.
    """
    if c.source_timezone is None:
        return _parse(c, text)
    if c.ignore_stated_offset:
        text, stated_offset = F.regexp_replace(text, _STATED_OFFSET, ""), F.lit(False)
    elif stated_offset is None:
        stated_offset = text.rlike(_STATED_OFFSET)
    typed = _parse(c, text)
    return F.when(stated_offset, typed).otherwise(F.to_utc_timestamp(typed, c.source_timezone))


def _parse(c: ApiColumn | DbColumn, text: Column) -> Column:
    if c.format is None:
        return text.try_cast(c.type)
    if c.format in _EPOCH_UNIT_S:
        value = epoch(text, c.format)
        return value.cast("date") if c.type == "date" else value
    if c.type == "date":
        return F.try_to_date(text, c.format)
    return F.try_to_timestamp(text, F.lit(c.format))
