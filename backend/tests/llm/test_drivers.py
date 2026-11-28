"""Protocol driver registry tests."""

from __future__ import annotations

import pytest

from backend.llm.registry import default_provider_registry

get_protocol_driver = default_provider_registry().require


def test_unknown_protocol_raises() -> None:
    with pytest.raises(ValueError, match="unsupported model protocol"):
        get_protocol_driver("not-a-protocol")  # type: ignore[arg-type]
