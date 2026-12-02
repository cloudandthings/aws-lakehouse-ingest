"""Column cleaning (docs/silver/design.md S12): one configured column's cleaning as one Spark `Column`.

The steps run on the value's text in a fixed order: `trim`, `case`, `null_if`, `map`, then `expr` (S12). The reader
casts the result to the column's `type`. config.py holds the keys and stays free of Spark; this module holds what
they mean.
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
