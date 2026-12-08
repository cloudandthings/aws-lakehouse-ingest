# Glossary

The words this project uses for its data concepts, with the one term to use for each.
Operator and design docs explain behaviour; this file only fixes the language.

## Sources and pipelines

**Source system**:
The vendor product or business system the data belongs to (ServiceNow, a core banking
platform). A label for grouping only: one source system may be reached through several
data sources.
_Avoid_: system, source name, vendor

**Data source**:
One access path to a source system: exactly one kind, one connection, one shared
ingestion function and one concurrency budget. Identified by its source id.
_Avoid_: source (alone), connection, connector, source system

**Kind**:
How a **data source** is reached: `api` (REST) or `db` (relational database). It also fixes
its bronze row format (`api`: one JSON payload per row; `db`: typed source columns), which is
all it means for a data source with no connection.

**Pipeline**:
One table's path from one data source through bronze to at most one silver table, on one
schedule. Identified by its data source's source id and its table name.
_Avoid_: job, flow, schedule group

**Custom ingestion**:
A **pipeline**'s bronze landed by a Lambda function, zip package or Step Functions state machine its
operator supplies instead of the standard function for its **kind**. It lands bronze in
its kind's format, which silver reads exactly as it reads the standard function's.
_Avoid_: custom bronze, custom job, plugin

**Escape hatch**:
A supported way to replace one standard part of a **pipeline** with its operator's own:
**custom ingestion**, **custom silver** or a **custom DAG**. The rest of the pipeline stays
standard.
_Avoid_: override, plugin, extension, workaround

**Custom silver**:
A **pipeline**'s silver written by its own Glue job script instead of the shared job. It
reads bronze and writes its silver table however it needs to.
_Avoid_: custom job (alone), transform hook

**Custom DAG**:
A **pipeline**'s Airflow DAG written by its operator instead of the generated one. It keeps
the pipeline's DAG id, pools and asset, and may reuse the standard tasks.
_Avoid_: hand-written DAG, manual DAG

**Keys pipeline**:
A **pipeline** that lands a **keys snapshot** of another pipeline's table, its target, and
whose silver tombstones the target's keys missing from it. It writes no table of its own.
_Avoid_: deletes pipeline, delete job, reconciliation

**dlt pipeline name**:
The state identity of an ingestion, together with the dataset name and bucket. Always
written in full, never shortened to "pipeline".
_Avoid_: pipeline (in this sense)

## Ingestion

**Completed load**:
One ingestion run's bronze output that was fully recorded as finished. Only a completed
load counts: silver reads only completed loads, and the next run resumes only from the
cursor of the newest completed load. Output of a run that stopped part way is ignored,
never deleted.
_Avoid_: successful load, finished run, committed data

**Keys snapshot**:
A `full` landing of only a table's key columns: the complete set of the keys live at the
source when it was taken.
_Avoid_: id snapshot, key dump, delete snapshot

**Drained**:
A pipeline's backlog is drained when an ingestion run finishes before its time budget
cuts it short. It says nothing about how many rows the run landed: a drained run may
still land rows (a lag window, a boundary record).
_Avoid_: empty, caught up, done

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

**Tombstone**:
An `scd2` version that records its key's deletion at the source. The key's history stays;
the tombstone is the version that says when it went.
_Avoid_: delete marker, deleted row, hard delete (that is what happens at the source)

**Source time zone**:
The zone in which a source's timestamps are wall-clock times. Silver stores every
timestamp in UTC.
_Avoid_: timezone offset, local time
