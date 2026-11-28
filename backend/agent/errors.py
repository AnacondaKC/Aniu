"""Failures owned by the independent agent package."""

from __future__ import annotations

from backend.llm.errors import LLMErrorCode, is_retryable

# The agent layer classifies model failures with exactly the LLM vocabulary.
AgentErrorCode = LLMErrorCode
is_retryable_agent_error = is_retryable


class AgentError(Exception):
    """Base failure raised by AgentHarness."""


class AgentConfigurationError(AgentError):
    def __init__(self, message: str, *, status_code: int | None = None) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.error_code = LLMErrorCode.CONFIGURATION


class AgentIntegrationError(AgentError):
    def __init__(
        self,
        message: str,
        *,
        status_code: int | None = None,
        error_code: LLMErrorCode = LLMErrorCode.UNKNOWN,
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.error_code = error_code


__all__ = [
    "AgentConfigurationError",
    "AgentError",
    "AgentErrorCode",
    "AgentIntegrationError",
    "is_retryable_agent_error",
]
