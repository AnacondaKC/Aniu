"""Stateful, business-neutral agent harness inspired by pi-agent-core."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field

from backend.agent.actors.agent_loop import (
    AgentLoop,
    _estimate_provider_request_context,
    _estimate_summary_input_context,
    build_initial_turn_messages,
)
from backend.agent.actors.tool_executor import emit_agent_event
from backend.agent.contracts import AgentResult
from backend.agent.events import AgentEventType
from backend.agent.kernel.context import (
    AgentContext,
    AgentEventSink,
    AgentStreamSink,
    ToolAuthorization,
)
from backend.agent.kernel.context_budget import ContextBudgetConfig
from backend.agent.kernel.context_compaction import compact_user_prompt
from backend.agent.kernel.llm_runtime import generate_text_output
from backend.agent.kernel.runtime_config import LlmRuntimeConfig
from backend.agent.session import AgentSession
from backend.agent.tools.definitions import list_tool_definitions
from backend.llm import (
    AbortSignal,
    ChatMessage,
    LLMClientPort,
)
from backend.llm.abort import throw_if_aborted


@dataclass(slots=True)
class _AbortController:
    _event: asyncio.Event = field(default_factory=asyncio.Event)

    @property
    def aborted(self) -> bool:
        return self._event.is_set()

    def abort(self) -> None:
        self._event.set()

    async def wait(self) -> None:
        await self._event.wait()

    def throw_if_aborted(self) -> None:
        if self.aborted:
            raise asyncio.CancelledError("agent operation aborted")


@dataclass(frozen=True, slots=True)
class _CombinedAbortSignal:
    internal: _AbortController
    external: AbortSignal | None

    @property
    def aborted(self) -> bool:
        return self.internal.aborted or bool(self.external and self.external.aborted)

    async def wait(self) -> None:
        if self.external is None:
            await self.internal.wait()
            return
        internal_wait = asyncio.create_task(self.internal.wait())
        external_wait = asyncio.create_task(self.external.wait())
        try:
            done, _ = await asyncio.wait(
                {internal_wait, external_wait},
                return_when=asyncio.FIRST_COMPLETED,
            )
            for task in done:
                task.result()
        finally:
            for task in (internal_wait, external_wait):
                if not task.done():
                    task.cancel()
            await asyncio.gather(
                internal_wait,
                external_wait,
                return_exceptions=True,
            )

    def throw_if_aborted(self) -> None:
        self.internal.throw_if_aborted()
        if self.external is not None:
            self.external.throw_if_aborted()


class AgentHarness:
    """Own one transcript and execute generic model/tool turns."""

    def __init__(
        self,
        *,
        runtime: LlmRuntimeConfig,
        llm_client: LLMClientPort,
        system_prompt: str = "",
        tool_registry: object | None = None,
        event_sink: AgentEventSink | None = None,
        stream_sink: AgentStreamSink | None = None,
        tool_authorizer: ToolAuthorization | None = None,
        label: str = "agent",
        session: AgentSession | None = None,
        loop: AgentLoop | None = None,
    ) -> None:
        self._runtime = runtime
        self._llm_client = llm_client
        self._system_prompt = system_prompt
        self._tool_registry = tool_registry
        self._event_sink = event_sink
        self._stream_sink = stream_sink
        self._tool_authorizer = tool_authorizer
        self._label = label
        self._session = session or AgentSession()
        self._loop = loop or AgentLoop()
        self._active_abort: _AbortController | None = None

    @property
    def session(self) -> AgentSession:
        return self._session

    def _begin_turn(
        self,
        abort_signal: AbortSignal | None,
    ) -> tuple[AgentContext, _CombinedAbortSignal]:
        """Freeze the turn dependencies and register the active abort source."""

        if self._active_abort is not None:
            raise RuntimeError("AgentHarness is already processing")
        internal_abort = _AbortController()
        self._active_abort = internal_abort
        signal = _CombinedAbortSignal(internal_abort, abort_signal)
        context = AgentContext(
            runtime=self._runtime,
            llm_client=self._llm_client,
            system_prompt=self._system_prompt,
            tool_registry=self._tool_registry,
            abort_signal=signal,
            event_sink=self._event_sink,
            stream_sink=self._stream_sink,
            tool_authorizer=self._tool_authorizer,
            label=self._label,
        )
        return context, signal

    async def prepare_prompt(
        self,
        message: str,
        *,
        preserve_prefix: str = "",
        abort_signal: AbortSignal | None = None,
    ) -> str:
        """Compact an oversized stage handoff before its first model request."""

        context, signal = self._begin_turn(abort_signal)
        try:
            throw_if_aborted(signal)
            tools = list_tool_definitions(context.tool_registry)

            def build_messages(user_prompt: str) -> list[ChatMessage]:
                messages, _ = build_initial_turn_messages(
                    history=self._session.messages,
                    system_prompt=context.system_prompt,
                    user_prompt=user_prompt,
                    available_tools=tools,
                )
                return messages

            def estimate_context(messages: list[ChatMessage]) -> int:
                return _estimate_provider_request_context(
                    messages, tools, context.runtime
                )

            def estimate_summary_input(system_prompt: str, user_prompt: str) -> int:
                return _estimate_summary_input_context(
                    system_prompt, user_prompt, context.runtime
                )

            async def generate_summary(
                system_prompt: str,
                user_prompt: str,
                max_output_tokens: int,
            ) -> str:
                return await generate_text_output(
                    context,
                    label=f"{context.label}:stage_input_compaction",
                    system_prompt=system_prompt,
                    user_prompt=user_prompt,
                    llm_runtime=context.runtime,
                    llm_client=self._llm_client,
                    publish_stream=False,
                    max_output_tokens=max_output_tokens,
                )

            result = await compact_user_prompt(
                message,
                preserve_prefix=preserve_prefix,
                config=ContextBudgetConfig.from_runtime(context.runtime),
                message_builder=build_messages,
                context_token_estimator=estimate_context,
                summary_generator=generate_summary,
                summary_input_token_estimator=estimate_summary_input,
            )
            if result.was_compacted:
                await emit_agent_event(
                    context,
                    AgentEventType.CONTEXT_COMPACTED,
                    {
                        "label": context.label,
                        "scope": "stage_input",
                        "original_tokens": result.original_tokens,
                        "compacted_tokens": result.compacted_tokens,
                        "summarized_message_count": 1,
                    },
                )
            throw_if_aborted(signal)
            return result.user_prompt
        finally:
            self._active_abort = None

    async def prompt(
        self,
        message: str,
        *,
        abort_signal: AbortSignal | None = None,
    ) -> AgentResult:
        context, _ = self._begin_turn(abort_signal)
        try:
            result = await self._loop.run(context, message, self._session.messages)
            if result.messages and not result.session_mutations:
                raise RuntimeError(
                    "agent loop returned messages without session mutations"
                )
            self._session.commit_turn(result.session_mutations)
            return result
        finally:
            self._active_abort = None

    def abort(self) -> None:
        if self._active_abort is not None:
            self._active_abort.abort()


__all__ = ["AgentHarness"]
