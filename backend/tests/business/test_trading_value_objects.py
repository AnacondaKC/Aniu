"""Tests for trading domain validators."""

from __future__ import annotations

import pytest

from backend.business.shared.trading import validate_symbol


def test_validate_symbol_accepts_six_digit_code() -> None:
    assert validate_symbol("600519") == "600519"


@pytest.mark.parametrize("symbol", ["60051", "600519X", "ABC123"])
def test_validate_symbol_rejects_invalid_symbol(symbol: str) -> None:
    with pytest.raises(ValueError, match="6-digit"):
        validate_symbol(symbol)
