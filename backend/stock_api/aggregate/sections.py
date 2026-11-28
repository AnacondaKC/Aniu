"""Shared concurrency helpers for the aggregate research snapshots."""

from __future__ import annotations

import asyncio
import inspect
from collections.abc import Awaitable

from backend.stock_api.public.cancellation import CancellationToken as AbortSignal
from backend.stock_api.public.cancellation import (
    throw_if_cancelled as throw_if_aborted,
)


async def with_concurrency[T](
    semaphore: asyncio.Semaphore, operation: Awaitable[T]
) -> T:
    """Await one section while holding a concurrency slot, closing it if skipped."""

    acquired = False
    try:
        async with semaphore:
            acquired = True
            return await operation
    finally:
        if not acquired and inspect.iscoroutine(operation):
            operation.close()


async def collect_sections(
    sections: dict[str, Awaitable[object]],
    *,
    abort_signal: AbortSignal | None,
) -> tuple[dict[str, object], dict[str, str]]:
    """Collect independent sections without allowing one failure to hide others."""

    throw_if_aborted(abort_signal)
    names = tuple(sections)
    outcomes = await asyncio.gather(*sections.values(), return_exceptions=True)
    values: dict[str, object] = {}
    errors: dict[str, str] = {}
    for name, outcome in zip(names, outcomes, strict=True):
        if isinstance(outcome, asyncio.CancelledError):
            raise outcome
        if isinstance(outcome, BaseException):
            throw_if_aborted(abort_signal)
            errors[name] = (str(outcome).strip() or type(outcome).__name__)[:500]
        else:
            values[name] = outcome
    return values, errors


__all__ = ["collect_sections", "with_concurrency"]
