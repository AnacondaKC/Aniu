"""Shared request skeleton for provider stream drivers."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import Any, Protocol

from backend.llm.abort import AbortSignal, await_with_abort, throw_if_aborted
from backend.llm.contracts import AssistantMessage, StopReason
from backend.llm.errors import LLMIntegrationError, provider_error
from backend.llm.providers.types import EventSink, ProviderStreamFailure
from backend.llm.retry import RetryPolicy, retry_provider_request


class StreamAccumulator(Protocol):
    """Wire-format state machine consumed by :func:`drive_stream`."""

    @property
    def has_output(self) -> bool: ...

    async def accept(self, raw: dict[str, Any], emit: EventSink) -> None: ...

    async def finish(self) -> AssistantMessage: ...

    async def failure_message(
        self,
        *,
        stop_reason: StopReason,
        error_message: str,
    ) -> AssistantMessage: ...


async def drive_stream(
    create_stream: Callable[[], Awaitable[Any]],
    accumulator: StreamAccumulator,
    *,
    emit: EventSink,
    abort_signal: AbortSignal | None,
    retry_policy: RetryPolicy,
) -> AssistantMessage:
    """Establish one provider stream, feed the accumulator, and normalize failures."""

    stream = await retry_provider_request(
        create_stream,
        signal=abort_signal,
        policy=retry_policy,
    )
    try:
        iterator = stream.__aiter__()
        while True:
            try:
                chunk = await await_with_abort(anext(iterator), abort_signal)
            except StopAsyncIteration:
                break
            await accumulator.accept(chunk.model_dump(), emit)
        throw_if_aborted(abort_signal)
        return await accumulator.finish()
    except Exception as exc:
        aborted = bool(abort_signal is not None and abort_signal.aborted)
        error = exc if aborted else provider_error(exc)
        if isinstance(error, LLMIntegrationError) and accumulator.has_output:
            error.retryable_override = False
        message = await accumulator.failure_message(
            stop_reason=StopReason.ABORTED if aborted else StopReason.ERROR,
            error_message=str(error) or type(error).__name__,
        )
        raise ProviderStreamFailure(error, message) from exc
    finally:
        await stream.close()


__all__ = ["StreamAccumulator", "drive_stream"]
