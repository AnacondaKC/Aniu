"""Generic tool-call normalization, authorization, and execution."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Sequence
from typing import Literal, Protocol

from backend.agent.actors.tool_loop import ToolLoopResult, ToolLoopStatus
from backend.agent.events import AgentEventType
from backend.agent.json import json_safe
from backend.agent.kernel.context import AgentContext
from backend.llm import AbortSignal, LLMToolCall, ProviderJsonObject


class ToolCallRegistry(Protocol):
    def get(self, name: str) -> object: ...

    async def call_idempotently(
        self,
        name: str,
        *,
        tool_call_id: str,
        abort_signal: AbortSignal | None,
        **kwargs: object,
    ) -> object: ...


def normalize_tool_call(raw_call: object, index: int) -> LLMToolCall:
    if not isinstance(raw_call, dict):
        return {"id": f"tool-call-{index}", "name": "", "arguments": {}}
    raw_id = str(raw_call.get("id", "")).strip()
    arguments = raw_call.get("arguments", {})
    return {
        "id": raw_id or f"tool-call-{index}",
        "name": str(raw_call.get("name", "")).strip(),
        "arguments": arguments if isinstance(arguments, dict) else {},
    }


def trace_tool_arguments(
    registry: object | None,
    tool_name: str,
    arguments: object,
) -> ProviderJsonObject:
    safe_arguments = json_safe(arguments)
    fallback = safe_arguments if isinstance(safe_arguments, dict) else {}
    getter = getattr(registry, "get", None)
    if not callable(getter):
        return fallback
    try:
        tool = getter(tool_name)
    except Exception:
        return fallback
    presenter = getattr(tool, "trace_arguments", None)
    if not callable(presenter):
        return fallback
    try:
        presented = json_safe(presenter(arguments))
    except Exception:
        return fallback
    return presented if isinstance(presented, dict) else fallback


async def emit_agent_event(
    context: AgentContext,
    event_type: AgentEventType,
    payload: dict[str, object],
) -> None:
    if context.event_sink is not None:
        await context.event_sink(event_type.value, payload)


def event_type_for_result(result: ToolLoopResult) -> AgentEventType:
    if result.status == "ok":
        return AgentEventType.TOOL_CALL_COMPLETED
    if result.status == "blocked":
        return AgentEventType.TOOL_CALL_BLOCKED
    return AgentEventType.TOOL_CALL_FAILED


async def execute_tool_call(
    context: AgentContext,
    registry: ToolCallRegistry | None,
    raw_call: object,
    *,
    normalized_call: LLMToolCall,
    traced_arguments: ProviderJsonObject,
    iteration: int,
    sequence: int,
) -> ToolLoopResult:
    tool_call_id = str(normalized_call.get("id", "")).strip()
    tool_name = str(normalized_call.get("name", "")).strip()
    arguments = normalized_call.get("arguments", {})

    def result(
        *,
        status: ToolLoopStatus,
        traced: bool = False,
        content: object | None = None,
        details: dict[str, object] | None = None,
        error: str | None = None,
    ) -> ToolLoopResult:
        # Trace arguments arrive already JSON-safe from the caller.
        if traced:
            safe_arguments: object = traced_arguments
        else:
            safe_arguments = json_safe(arguments)
        return ToolLoopResult(
            tool_call_id=tool_call_id,
            tool_name=tool_name,
            arguments=safe_arguments if isinstance(safe_arguments, dict) else {},
            status=status,
            content=content,
            details=details or {},
            error=error,
            iteration=iteration,
            sequence=sequence,
        )

    if not isinstance(raw_call, dict):
        return result(status="error", error="tool call must be an object")
    if not isinstance(arguments, dict):
        return result(
            status="error",
            content=arguments,
            error="arguments must be an object",
        )
    if registry is None:
        return result(status="error", error="tool registry is not configured")
    try:
        tool = registry.get(tool_name)
    except Exception:
        tool = None
    if tool is None:
        return result(status="blocked", error="tool is not available")
    if context.tool_authorizer is not None:
        reason = context.tool_authorizer(tool, dict(arguments))
        if reason:
            return result(status="blocked", traced=True, error=reason)

    def stock_api_details() -> dict[str, object]:
        reader = getattr(registry, "stock_api_call_details", None)
        if not callable(reader):
            return {}
        raw_details = reader(tool_call_id)
        if not isinstance(raw_details, (list, tuple)) or not raw_details:
            return {}
        return {
            "stock_api_calls": [
                dict(item) for item in raw_details if isinstance(item, dict)
            ]
        }

    try:
        call_result = await registry.call_idempotently(
            tool_name,
            tool_call_id=tool_call_id,
            abort_signal=context.abort_signal,
            **arguments,
        )
    except Exception as exc:
        return result(
            status="error",
            traced=True,
            details=stock_api_details(),
            error=str(exc),
        )
    if (
        isinstance(call_result, dict)
        and str(call_result.get("status") or "") == "error"
    ):
        return result(
            status="error",
            traced=True,
            content=call_result,
            details=stock_api_details(),
            error=str(call_result.get("error") or "tool returned error"),
        )
    return result(
        status="ok",
        traced=True,
        content=call_result,
        details=stock_api_details(),
    )


ToolExecutionMode = Literal["parallel", "sequential"]
ToolResultCallback = Callable[[ToolLoopResult], Awaitable[None]]
PreparedToolCall = tuple[object, LLMToolCall, int, ProviderJsonObject]
UnpreparedToolCall = tuple[object, LLMToolCall, int]


def _prepare_call(
    call: PreparedToolCall | UnpreparedToolCall,
    registry: ToolCallRegistry | None,
) -> PreparedToolCall:
    """Return the call with trace arguments resolved exactly once."""

    raw_call, normalized_call, sequence = call[0], call[1], call[2]
    traced_arguments = (
        call[3]
        if len(call) > 3
        else trace_tool_arguments(
            registry,
            normalized_call["name"],
            normalized_call.get("arguments", {}),
        )
    )
    return raw_call, normalized_call, sequence, traced_arguments


def _tool_execution_mode(
    registry: ToolCallRegistry | None,
    normalized_call: LLMToolCall,
) -> ToolExecutionMode:
    if registry is None:
        return "parallel"
    try:
        tool = registry.get(str(normalized_call.get("name") or ""))
    except Exception:
        return "parallel"
    mode = getattr(tool, "execution_mode", "parallel")
    return "sequential" if str(mode) == "sequential" else "parallel"


def _aborted_result(
    normalized_call: LLMToolCall,
    *,
    iteration: int,
    sequence: int,
) -> ToolLoopResult:
    arguments = normalized_call.get("arguments", {})
    safe_arguments = json_safe(arguments)
    return ToolLoopResult(
        tool_call_id=str(normalized_call.get("id") or ""),
        tool_name=str(normalized_call.get("name") or ""),
        arguments=safe_arguments if isinstance(safe_arguments, dict) else {},
        status="error",
        error="operation aborted before tool execution",
        iteration=iteration,
        sequence=sequence,
    )


async def execute_tool_call_batch(
    context: AgentContext,
    registry: ToolCallRegistry | None,
    calls: Sequence[PreparedToolCall | UnpreparedToolCall],
    *,
    iteration: int,
    max_concurrency: int,
    on_result: ToolResultCallback | None = None,
) -> list[ToolLoopResult]:
    """Prepare in source order, execute by policy, return source-ordered results."""

    prepared = [_prepare_call(call, registry) for call in calls]
    sequential = any(
        _tool_execution_mode(registry, normalized_call) == "sequential"
        for _, normalized_call, _, _ in prepared
    )
    semaphore = asyncio.Semaphore(1 if sequential else max(1, max_concurrency))
    result_callback_lock = asyncio.Lock()

    async def execute_one(
        raw_call: object,
        normalized_call: LLMToolCall,
        sequence: int,
        traced_arguments: ProviderJsonObject,
    ) -> ToolLoopResult:
        async with semaphore:
            signal = context.abort_signal
            if signal is not None and signal.aborted:
                result = _aborted_result(
                    normalized_call,
                    iteration=iteration,
                    sequence=sequence,
                )
            else:
                result = await execute_tool_call(
                    context,
                    registry,
                    raw_call,
                    normalized_call=normalized_call,
                    traced_arguments=traced_arguments,
                    iteration=iteration,
                    sequence=sequence,
                )
            if on_result is not None:
                async with result_callback_lock:
                    await on_result(result)
            return result

    if sequential:
        results: list[ToolLoopResult] = []
        for raw_call, normalized_call, sequence, traced_arguments in prepared:
            results.append(
                await execute_one(
                    raw_call,
                    normalized_call,
                    sequence,
                    traced_arguments,
                )
            )
        return results
    return await asyncio.gather(
        *(
            execute_one(raw_call, normalized_call, sequence, traced_arguments)
            for raw_call, normalized_call, sequence, traced_arguments in prepared
        )
    )
