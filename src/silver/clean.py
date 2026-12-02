"""Column cleaning (docs/silver/design.md S12): one configured column's cleaning as one Spark `Column`.

The steps run on the value's text in a fixed order: `trim`, then `case` (`clean`); then the cast to the column's
`type`, parsing with `format` when set (`cast`). config.py holds the keys and stays free of Spark; this module
holds what they mean. Every step here uses `try_*` functions: a value that cannot be cleaned or cast is null, and
never fails the run.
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


def clean(c: ApiColumn | DbColumn, text: Column) -> Column:
    """The column's cleaned text: `text` after its cleaning steps, in the fixed order."""
    if c.trim:
        text = trim(text)
    if c.case == "lower":
        text = F.lower(text)
    elif c.case == "upper":
        text = F.upper(text)
    return text


def cast(c: ApiColumn | DbColumn, text: Column) -> Column:
    """The column's typed value from its cleaned text: `try_cast` to `type`, or parsed with `format` when set."""
    if c.format is None:
        return text.try_cast(c.type)
    if c.type == "date":
        return F.try_to_date(text, c.format)
    return F.try_to_timestamp(text, F.lit(c.format))
