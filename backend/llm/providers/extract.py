"""Provider stop-reason mapping and tool schema conversion."""

from __future__ import annotations

from typing import Any

from backend.llm.contracts import LLMToolDefinition, StopReason
from backend.llm.errors import invalid_response
from backend.llm.sanitize import sanitize_json, sanitize_unicode


def _mapping(value: object, message: str) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise invalid_response(message)
    return value


def _openai_stop_reason(value: object) -> StopReason:
    if value in {"stop", "end"}:
        return StopReason.STOP
    if value == "tool_calls":
        return StopReason.TOOL_USE
    if value == "length":
        return StopReason.LENGTH
    if value == "content_filter":
        raise invalid_response("llm output was blocked by the provider content filter")
    raise invalid_response(f"unsupported provider finish_reason: {value}")


def _claude_stop_reason(value: object) -> StopReason:
    if value in {"end_turn", "stop_sequence"}:
        return StopReason.STOP
    if value == "tool_use":
        return StopReason.TOOL_USE
    if value == "max_tokens":
        return StopReason.LENGTH
    if value == "model_context_window_exceeded":
        return StopReason.CONTEXT_OVERFLOW
    if value in {"refusal", "sensitive", "pause_turn"}:
        raise invalid_response(f"unsupported Claude stop_reason: {value}")
    raise invalid_response(f"unsupported Claude stop_reason: {value}")


def _openai_tool_spec(tool: LLMToolDefinition) -> dict[str, Any]:
    return {
        "type": "function",
        "function": {
            "name": sanitize_unicode(tool["name"]).strip(),
            "description": sanitize_unicode(tool["description"]).strip(),
            "parameters": sanitize_json(tool["parameters"]),
        },
    }


def _claude_tools_spec(tools: list[LLMToolDefinition]) -> list[dict[str, Any]]:
    return [
        {
            "name": sanitize_unicode(tool["name"]).strip(),
            "description": sanitize_unicode(tool["description"]).strip(),
            "input_schema": sanitize_json(tool["parameters"]),
        }
        for tool in tools
    ]


__all__ = [
    "_claude_stop_reason",
    "_claude_tools_spec",
    "_openai_stop_reason",
    "_openai_tool_spec",
]
