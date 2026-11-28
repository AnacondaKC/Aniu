"""Internal helpers shared by fixed public provider adapters."""

from __future__ import annotations

import json
import re
from collections.abc import Callable, Mapping
from typing import TypeVar
from urllib.parse import urlencode

from backend.stock_api.public.cancellation import CancellationToken as AbortSignal
from backend.stock_api.public.contracts import ProviderName, market_symbol_parts
from backend.stock_api.public.errors import UpstreamUnavailable
from backend.stock_api.public.http import PublicHttpRequest, PublicHttpTransport

_TextResult = TypeVar("_TextResult")

USER_AGENT = "Mozilla/5.0 (compatible; AniuBot/0.1)"
EASTMONEY_REFERER = "https://data.eastmoney.com/"


def build_url(origin: str, path: str, parameters: Mapping[str, object]) -> str:
    query = urlencode(
        [(key, str(value)) for key, value in parameters.items() if value is not None]
    )
    return f"{origin.rstrip('/')}/{path.lstrip('/')}" + (f"?{query}" if query else "")


def public_headers(*, referer: str | None = None, html: bool = False) -> dict[str, str]:
    headers = {
        "Accept": "text/html,application/xhtml+xml"
        if html
        else "application/json, text/plain, */*",
        "User-Agent": USER_AGENT,
    }
    if referer:
        headers["Referer"] = referer
    return headers


def provider_symbol(symbol: str) -> str:
    """Return the ``sh600519`` style code shared by the quote providers."""

    code, market = market_symbol_parts(symbol)
    return f"{market.lower()}{code}"


def eastmoney_secid(symbol: str) -> str:
    """Return EastMoney's ``1.600519`` secid for one suffixed symbol."""

    code, market = market_symbol_parts(symbol)
    return f"{1 if market == 'SH' else 0}.{code}"


def eastmoney_secucode(symbol: str) -> str:
    """Return EastMoney datacenter's ``600519.SH`` SECUCODE filter value."""

    code, market = market_symbol_parts(symbol)
    return f"{code}.{market}"


def record(value: object, label: str) -> dict[str, object]:
    if not isinstance(value, dict):
        raise UpstreamUnavailable(f"{label}响应无效。")
    return value


def field(values: list[str], index: int) -> str:
    return values[index] if index < len(values) else ""


def number_field(values: list[str], index: int) -> float | None:
    try:
        return float(field(values, index))
    except ValueError:
        return None


def parse_quotes(
    source: str,
    *,
    pattern: re.Pattern[str],
    separator: str,
    fields: tuple[tuple[str, int], ...],
    number_keys: frozenset[str],
) -> list[dict[str, object]]:
    """Parse a provider quote dump with its own line pattern and field table."""

    quotes: list[dict[str, object]] = []
    for match in pattern.finditer(source):
        encoded = match.group(2)
        try:
            values = json.loads(f'"{encoded}"').split(separator)
        except (TypeError, ValueError, json.JSONDecodeError):
            values = encoded.split(separator)
        quote: dict[str, object] = {"symbol": match.group(1)}
        for key, index in fields:
            quote[key] = (
                number_field(values, index)
                if key in number_keys
                else field(values, index)
            )
        quotes.append(quote)
    return quotes


class FixedPublicAdapter:
    """Base class that keeps network requests in provider-owned adapters."""

    provider: ProviderName

    def __init__(self, transport: PublicHttpTransport) -> None:
        self._transport = transport

    async def _json(
        self,
        *,
        operation: str,
        endpoint: str,
        url: str,
        timeout_seconds: float,
        cancellation_token: AbortSignal | None,
        headers: Mapping[str, str],
        encoding: str = "utf-8",
        lane: str | None = None,
        fallback_urls: tuple[str, ...] = (),
        method: str = "GET",
        body: str | None = None,
    ) -> object:
        return await self._transport.request_json(
            PublicHttpRequest(
                provider=self.provider,
                operation=operation,
                endpoint=endpoint,
                url=url,
                headers=headers,
                encoding=encoding,
                lane=lane,
                fallback_urls=fallback_urls,
                method=method,
                body=body,
            ),
            timeout_seconds=timeout_seconds,
            cancellation_token=cancellation_token,
        )

    async def _text(
        self,
        *,
        operation: str,
        endpoint: str,
        url: str,
        timeout_seconds: float,
        cancellation_token: AbortSignal | None,
        headers: Mapping[str, str],
        encoding: str = "utf-8",
        lane: str | None = None,
        fallback_urls: tuple[str, ...] = (),
        parser: Callable[[str], _TextResult] | None = None,
    ) -> str | _TextResult:
        return await self._transport.request_text(
            PublicHttpRequest(
                provider=self.provider,
                operation=operation,
                endpoint=endpoint,
                url=url,
                headers=headers,
                encoding=encoding,
                lane=lane,
                fallback_urls=fallback_urls,
            ),
            parser=parser,
            timeout_seconds=timeout_seconds,
            cancellation_token=cancellation_token,
        )


def parse_jsonp(value: str) -> object:
    source = value.lstrip("\ufeff").strip().rstrip(";").strip()
    assignment = re.fullmatch(r"(?:var\s+)?[A-Za-z_$][\w$.]*\s*=\s*([\s\S]+)", source)
    callback = re.fullmatch(r"[A-Za-z_$][\w$.]*\s*\(\s*([\s\S]*)\s*\)", source)
    return json.loads(
        (
            assignment.group(1)
            if assignment
            else callback.group(1)
            if callback
            else source
        ).strip()
    )


__all__ = [
    "EASTMONEY_REFERER",
    "FixedPublicAdapter",
    "USER_AGENT",
    "build_url",
    "eastmoney_secid",
    "eastmoney_secucode",
    "field",
    "number_field",
    "parse_jsonp",
    "parse_quotes",
    "provider_symbol",
    "public_headers",
    "record",
]
