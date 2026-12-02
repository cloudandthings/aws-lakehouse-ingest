"""Strict config building: plain dataclasses, unknown keys rejected (both packages' `config`)."""

from __future__ import annotations

import re
from collections.abc import Callable
from dataclasses import fields
from datetime import UTC, date, datetime
from typing import Any

_DATE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def today_utc() -> date:
    """The run date when an event has no `partition_date`: the UTC date now (when the invocation starts)."""
    return datetime.now(UTC).date()


def partition_date(value: Any, error: type[Exception]) -> date:
    """The event's `partition_date` (YYYY-MM-DD), the date in the bronze path; absent or null: today (UTC).

    Past dates are allowed (a re-run for its date); a future date fails with `error`, the package's ConfigError.
    """
    today = today_utc()
    if value is None:
        return today
    try:
        if not isinstance(value, str) or not _DATE.match(value):
            raise ValueError(value)
        given = date.fromisoformat(value)
    except ValueError:
        raise error(f'"partition_date" must be a date, YYYY-MM-DD: {value!r}') from None
    if given > today:
        raise error(f'"partition_date" {value} is in the future (today is {today:%Y-%m-%d} UTC)')
    return given


def partition_datetime(day: date) -> datetime:
    """Midnight UTC of the run date: what dlt's `current_datetime` takes to write `year/month/day`."""
    return datetime(day.year, day.month, day.day, tzinfo=UTC)


def strict_builder(error: type[Exception]) -> Callable[..., Any]:
    """`build(cls, data, where, **overrides)`: `cls(**data)`, failing with `error` on anything but a known-keys object.

    `error` is the package's own ConfigError, so callers and the Lambda errorType see that.
    `overrides` replace keys of `data` (nested objects the caller has already built).
    """

    def build(cls, data: Any, where: str, **overrides):
        if not isinstance(data, dict):
            raise error(f"{where}: expected an object, got {type(data).__name__}")
        known = {f.name for f in fields(cls) if f.init}  # an init=False field is state, not a key
        unknown = sorted(set(data) - known)
        if unknown:
            raise error(f"{where}: unknown keys {unknown}; allowed {sorted(known)}")
        try:
            return cls(**{**data, **overrides})
        except TypeError as e:
            raise error(f"{where}: {e}") from e

    return build
