# Glossary

The words this project uses for its data concepts, with the one term to use for each.
Operator and design docs explain behaviour; this file only fixes the language.

## Silver

**Cleaning**:
Changing one column's source value into its silver value: whitespace, case, sentinels,
value mapping, format parsing and source time zone. It never adds a column and never
drops a row, and it happens before the key and cursor checks.
_Avoid_: normalising, sanitising, transforming

**Sentinel**:
A source value that stands for "no value", such as `""`, `"N/A"`, `-1` or `9999-12-31`.
Cleaning turns a sentinel into null. A sentinel is not rescued data.
_Avoid_: placeholder, dummy value, magic value

**Rescued data**:
A source value that was present and not a sentinel, but did not fit its column's type
after cleaning. It is kept as the source sent it, beside the row, not in the column.
_Avoid_: bad data, failed values, errors

**Conforming**:
Building a new silver column from fields of the same row to put source data into a
standard shape, for example joining a date and a time field or splitting an amount from
its currency. Not a business rule and not a value computed from other rows: those are
gold's.
_Avoid_: enrichment, business logic, calculated field

**Source time zone**:
The zone in which a source's timestamps are wall-clock times. Silver stores every
timestamp in UTC.
_Avoid_: timezone offset, local time
