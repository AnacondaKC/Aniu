"""ISO-8601 conversions between DB string columns and domain datetimes."""

from __future__ import annotations

from datetime import datetime


def parse_datetime(value: str | None) -> datetime | None:
    return None if value is None else datetime.fromisoformat(value)


def format_datetime(value: datetime | None) -> str | None:
    return None if value is None else value.isoformat()
