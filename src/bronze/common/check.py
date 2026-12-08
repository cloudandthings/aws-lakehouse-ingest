"""`bronze:check`: what silver would read from one `{table, partition_date, mode}` bronze folder, and why.

For a bronze root, `source_id`, `table`, `partition_date`, `mode` and the data source's `kind`, it reports the
completed loads, every file silver ignores with the reason, the row count and the columns silver would read.
The rules are `bronze.common.completeness`, the ones silver_glue's readers apply (docs/bronze-contract.md).
pyarrow and fsspec only: no Spark, no dlt.

    uv run python -m bronze.common.check <bronze_root> <source_id> <table> <partition_date> <mode> --kind db [--json]
"""

from __future__ import annotations

import argparse
import json
import posixpath
import sys
from collections.abc import Sequence
from dataclasses import asdict, dataclass
from datetime import date

import fsspec
import pyarrow.parquet as pq

from .completeness import KINDS, MODES, load_id_of, loads_folder, manifests_folder, needs_manifest
from .config import partition_date as parse_partition_date
from .layout import partition_folder

BAD_NAME = "bad name: not <load_id>.<file_id>.parquet"
NO_ENTRY = "no _dlt_loads entry with status 0"
NO_MANIFEST = "no manifest lists its load (db full)"


class CheckError(ValueError):
    pass


@dataclass(frozen=True)
class Ignored:
    file: str
    reason: str


@dataclass(frozen=True)
class Report:
    folder: str
    kind: str
    mode: str
    exists: bool  # False: no folder, which silver treats as "nothing to do"
    loads: list[str]  # the completed loads silver reads, oldest first
    files: list[str]  # their data files
    ignored: list[Ignored]
    rows: int
    columns: list[tuple[str, str]]  # name and Arrow type, in file order; differing types are joined by " | "


def _visible(path: str) -> bool:
    """Spark and Hadoop skip files whose name starts with `_` or `.`; so does the checker."""
    return not posixpath.basename(path).startswith(("_", "."))


def _files(fs, folder: str) -> list[str]:
    if not fs.isdir(folder):
        return []
    return sorted(p for p in fs.find(folder) if _visible(p))


def completed_load_ids(fs, dataset: str) -> set[str]:
    """Load ids with a `status = 0` line in any `_dlt_loads` file (silver reads them all as JSON lines)."""
    done = set()
    for path in _files(fs, loads_folder(dataset)):
        for line in fs.cat_file(path).decode("utf-8", "replace").splitlines():
            try:
                entry = json.loads(line)
            except ValueError:
                continue
            if isinstance(entry, dict) and entry.get("status") == 0 and entry.get("load_id") is not None:
                done.add(str(entry["load_id"]))
    return done


def manifest_load_ids(fs, dataset: str, table: str) -> set[str]:
    """Load ids listed by any `_manifests/<table>/*.json`."""
    listed = set()
    for path in fs.glob(f"{manifests_folder(dataset, table)}/*.json"):
        if _visible(path):
            listed.update(str(i) for i in json.loads(fs.cat_file(path)).get("load_ids") or [])
    return listed


def check(bronze_root: str, source_id: str, table: str, partition_date: str | date, mode: str, *, kind: str) -> Report:
    if kind not in KINDS:
        raise CheckError(f"kind must be one of {KINDS}, got {kind!r}")
    if mode not in MODES:
        raise CheckError(f"mode must be one of {MODES}, got {mode!r}")
    day = partition_date if isinstance(partition_date, date) else parse_partition_date(partition_date, CheckError)
    fs, dataset = fsspec.core.url_to_fs(f"{bronze_root.rstrip('/')}/{source_id}")
    folder = posixpath.join(dataset, partition_folder(table, day, mode))
    exists = fs.isdir(folder)
    paths = [p for p in fs.ls(folder, detail=False) if _visible(p) and fs.isfile(p)] if exists else []
    if needs_manifest(kind, mode):
        done, missing = manifest_load_ids(fs, dataset, table), NO_MANIFEST
    else:
        done, missing = completed_load_ids(fs, dataset), NO_ENTRY

    files, ignored = [], []
    for path in sorted(paths):
        load_id = load_id_of(path)
        if load_id is None:
            ignored.append(Ignored(fs.unstrip_protocol(path), BAD_NAME))
        elif load_id not in done:
            ignored.append(Ignored(fs.unstrip_protocol(path), missing))
        else:
            files.append(path)

    rows, columns = 0, {}
    for path in files:
        meta = pq.ParquetFile(fs.open(path, "rb"))
        rows += meta.metadata.num_rows
        for field in meta.schema_arrow:
            types = columns.setdefault(field.name, [])
            if str(field.type) not in types:
                types.append(str(field.type))
    loads = sorted({load_id_of(p) for p in files}, key=float)
    return Report(
        folder=fs.unstrip_protocol(folder),
        kind=kind,
        mode=mode,
        exists=exists,
        loads=loads,
        files=[fs.unstrip_protocol(p) for p in files],
        ignored=ignored,
        rows=rows,
        columns=[(name, " | ".join(types)) for name, types in columns.items()],
    )


def render(report: Report) -> str:
    if not report.exists:
        return f"{report.folder}\n  no folder: silver has nothing to do"
    out = [report.folder, f"  kind={report.kind} mode={report.mode}", f"  completed loads ({len(report.loads)}):"]
    out += [f"    {load_id}" for load_id in report.loads]
    out.append(f"  rows silver reads: {report.rows} from {len(report.files)} file(s)")
    out.append("  columns:")
    out += [f"    {name}: {type_}" for name, type_ in report.columns]
    out.append(f"  ignored files ({len(report.ignored)}):")
    out += [f"    {posixpath.basename(i.file)}: {i.reason}" for i in report.ignored]
    return "\n".join(out)


def main(argv: Sequence[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="bronze:check", description=__doc__.split("\n\n")[0])
    ap.add_argument("bronze_root")
    ap.add_argument("source_id")
    ap.add_argument("table")
    ap.add_argument("partition_date")
    ap.add_argument("mode", choices=MODES)
    ap.add_argument("--kind", required=True, choices=KINDS)
    ap.add_argument("--json", action="store_true")
    args = ap.parse_args(argv)
    try:
        report = check(args.bronze_root, args.source_id, args.table, args.partition_date, args.mode, kind=args.kind)
    except CheckError as e:
        ap.error(str(e))
    print(json.dumps(asdict(report), indent=2) if args.json else render(report))
    return 0


if __name__ == "__main__":
    sys.exit(main())
