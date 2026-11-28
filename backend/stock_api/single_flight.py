"""Single-flight lock coalescing shared by the process-local caches."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass


@dataclass(slots=True)
class _LockEntry:
    lock: asyncio.Lock
    users: int = 0


@asynccontextmanager
async def single_flight(
    locks: dict[str, _LockEntry],
    guard: asyncio.Lock,
    key: str,
) -> AsyncIterator[None]:
    """Serialize one key's loaders and release the entry when idle."""

    async with guard:
        entry = locks.setdefault(key, _LockEntry(asyncio.Lock()))
        entry.users += 1
    try:
        async with entry.lock:
            yield
    finally:
        async with guard:
            entry.users -= 1
            if entry.users == 0 and locks.get(key) is entry:
                locks.pop(key, None)


__all__ = ["_LockEntry", "single_flight"]
