"""Typed run events and agent-loop signal names.

Typed events carry a common immutable envelope and are reduced into the
persisted run trace. ``RunEventType`` names the signals the agent loop emits
through the run callback protocol; it is the production tool-loop event path.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum
from typing import Any

from backend.business.shared import utc_now


@dataclass(frozen=True, slots=True, kw_only=True)
class RunEvent:
    """Common immutable event envelope."""

    run_id: int
    occurred_at: datetime = field(default_factory=utc_now)

    def __post_init__(self) -> None:
        if self.run_id <= 0:
            raise ValueError("run event run_id must be positive")


@dataclass(frozen=True, slots=True)
class StageEntered(RunEvent):
    stage_name: str


@dataclass(frozen=True, slots=True)
class StageCompleted(RunEvent):
    stage_name: str
    summary: str | None = None


@dataclass(frozen=True, slots=True)
class StageDegraded(RunEvent):
    stage_name: str
    summary: str


@dataclass(frozen=True, slots=True)
class StageFailed(RunEvent):
    stage_name: str
    summary: str | None = None


@dataclass(frozen=True, slots=True)
class ToolCallStarted(RunEvent):
    stage_name: str
    tool_call_id: str
    tool_name: str
    arguments: dict[str, Any] | None = None
    title: str | None = None
    summary: str | None = None


@dataclass(frozen=True, slots=True)
class ToolCallFinished(RunEvent):
    stage_name: str
    tool_call_id: str
    tool_name: str
    status: str
    arguments: dict[str, Any] | None = None
    error: str | None = None
    model_content_characters: int | None = None
    title: str | None = None
    summary: str | None = None
    stock_api_calls: tuple[dict[str, Any], ...] = ()


TraceEvent = (
    StageEntered
    | StageCompleted
    | StageDegraded
    | StageFailed
    | ToolCallStarted
    | ToolCallFinished
)


class RunEventType(StrEnum):
    """Signal names used by the agent-loop callback adapter."""

    SUMMARY_GENERATION_STARTED = "SummaryGenerationStarted"
    TOOL_LOOP_STARTED = "ToolLoopStarted"
    CONTEXT_COMPACTED = "ContextCompacted"
    TOOL_CALL_REQUESTED = "ToolCallRequested"
    TOOL_CALL_COMPLETED = "ToolCallCompleted"
    TOOL_CALL_BLOCKED = "ToolCallBlocked"
    TOOL_CALL_FAILED = "ToolCallFailed"


__all__ = [
    "RunEvent",
    "RunEventType",
    "StageCompleted",
    "StageDegraded",
    "StageEntered",
    "StageFailed",
    "ToolCallFinished",
    "ToolCallStarted",
    "TraceEvent",
]
