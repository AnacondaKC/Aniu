"""Process-wide clock for business timestamps."""

from __future__ import annotations

from datetime import UTC, datetime


def utc_now() -> datetime:
    return datetime.now(tz=UTC)


__all__ = ["utc_now"]
