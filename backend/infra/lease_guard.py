"""Cancel asynchronous work when its database lease is lost."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable, Coroutine
from contextlib import suppress
from typing import Any

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from backend.infra.repositories.task_lease_repo import TaskLeaseRepository

logger = logging.getLogger(__name__)

RenewLease = Callable[
    [str, str, asyncio.Event, asyncio.Event], Coroutine[Any, Any, None]
]


class LeaseLostError(RuntimeError):
    """Raised after leased work is cancelled because ownership was lost."""


async def run_while_lease_valid(
    operation: Callable[[], Awaitable[None]],
    *,
    lease_lost: asyncio.Event,
    task_name: str,
) -> None:
    if lease_lost.is_set():
        raise LeaseLostError(f"lease was lost before {task_name} started")

    async def run_operation() -> None:
        await operation()

    async def wait_for_lease_loss() -> None:
        await lease_lost.wait()

    operation_task: asyncio.Task[None] = asyncio.create_task(
        run_operation(), name=task_name
    )
    lease_lost_task = asyncio.create_task(
        wait_for_lease_loss(), name=f"{task_name}-lease-lost"
    )
    try:
        done, _ = await asyncio.wait(
            (operation_task, lease_lost_task),
            return_when=asyncio.FIRST_COMPLETED,
        )
        if lease_lost_task in done:
            if not operation_task.done():
                operation_task.cancel()
            with suppress(asyncio.CancelledError, Exception):
                await operation_task
            raise LeaseLostError(f"lease was lost while {task_name} was running")
        await operation_task
    finally:
        if not operation_task.done():
            operation_task.cancel()
            with suppress(asyncio.CancelledError, Exception):
                await operation_task
        if not lease_lost_task.done():
            lease_lost_task.cancel()
            with suppress(asyncio.CancelledError):
                await lease_lost_task


async def run_with_renewing_lease(
    operation: Callable[[], Awaitable[None]],
    *,
    session_factory: async_sessionmaker[AsyncSession],
    lease_key: str,
    owner_id: str,
    lease_seconds: float,
    renew: RenewLease,
    renewal_task_name: str,
    task_name: str,
) -> bool:
    """Run ``operation`` while renewing one lease; report whether it ran."""

    async with session_factory() as session:
        acquired = await TaskLeaseRepository(session).try_acquire(
            lease_key=lease_key,
            owner_id=owner_id,
            lease_seconds=lease_seconds,
        )
        if not acquired:
            return False
        await session.commit()

    stop_renewal = asyncio.Event()
    lease_lost = asyncio.Event()
    renewal_task: asyncio.Task[None] = asyncio.create_task(
        renew(lease_key, owner_id, stop_renewal, lease_lost),
        name=renewal_task_name,
    )
    try:
        await run_while_lease_valid(
            operation,
            lease_lost=lease_lost,
            task_name=task_name,
        )
    finally:
        stop_renewal.set()
        renewal_task.cancel()
        with suppress(asyncio.CancelledError):
            await renewal_task
        async with session_factory() as session:
            await TaskLeaseRepository(session).release(
                lease_key=lease_key,
                owner_id=owner_id,
            )
            await session.commit()
    return True


async def renew_lease_loop(
    *,
    session_factory: async_sessionmaker[AsyncSession],
    lease_key: str,
    owner_id: str,
    lease_seconds: float,
    renew_seconds: float,
    stop: asyncio.Event,
    lease_lost: asyncio.Event,
    lost_message: str,
    error_message: str,
    error_extra: dict[str, object] | None = None,
) -> None:
    """Extend one lease periodically until ``stop`` is set or it is lost."""

    while True:
        try:
            await asyncio.wait_for(stop.wait(), timeout=renew_seconds)
            return
        except TimeoutError:
            pass
        try:
            async with session_factory() as session:
                renewed = await TaskLeaseRepository(session).renew(
                    lease_key=lease_key,
                    owner_id=owner_id,
                    lease_seconds=lease_seconds,
                )
                await session.commit()
            if not renewed:
                logger.warning(lost_message, extra={"lease_key": lease_key})
                lease_lost.set()
                return
        except Exception:
            if error_extra is None:
                logger.exception(error_message)
            else:
                logger.exception(error_message, extra=error_extra)
            lease_lost.set()
            return


__all__ = [
    "LeaseLostError",
    "RenewLease",
    "renew_lease_loop",
    "run_while_lease_valid",
    "run_with_renewing_lease",
]
