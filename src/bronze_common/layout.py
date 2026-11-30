"""The bronze path layout (docs/bronze-contract.md): what both Lambdas write and silver reads.

A plain template: dlt's filesystem destination fills it (`layout`); silver formats its folder part
itself. Nothing here calls dlt (docs/db/design.md D1).
"""

from __future__ import annotations

from datetime import date

# Below `<bucket_url>/<dataset_name>/`. `{table_name}` must come first: dlt rejects anything but
# `{schema_name}` before it. `{mode}` is an `extra_placeholders` entry; the date is the run date.
LAYOUT = "{table_name}/year={YYYY}/month={MM}/day={DD}/mode={mode}/{load_id}.{file_id}.{ext}"
_FOLDER = LAYOUT.rsplit("/", 1)[0]


def partition_folder(table: str, day: date, mode: str) -> str:
    """The folder of one `{table, partition_date, mode}` below the dataset, as LAYOUT writes it."""
    return _FOLDER.format(table_name=table, YYYY=f"{day:%Y}", MM=f"{day:%m}", DD=f"{day:%d}", mode=mode)
