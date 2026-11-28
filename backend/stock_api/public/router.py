"""Closed route registry, fallback policy, and response metadata assembly."""

from __future__ import annotations

import asyncio
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from functools import partial
from typing import Any

from backend.stock_api.public.cancellation import (
    CancellationToken as AbortSignal,
)
from backend.stock_api.public.cancellation import (
    throw_if_cancelled as throw_if_aborted,
)
from backend.stock_api.public.contracts import (
    AnnouncementsRequest,
    ConnectMoneyFlowRequest,
    FinancialsRequest,
    ForecastRequest,
    IndexKlineRequest,
    IndexQuoteRequest,
    IndustryComparisonRequest,
    IntradayRequest,
    KlineRequest,
    MarketBreadthRequest,
    MarketDataRequest,
    MarketReportsRequest,
    NewsFeedRequest,
    NewsSearchRequest,
    OperatingIndicatorsRequest,
    ProviderName,
    PublicStockRequest,
    QuoteSnapshotRequest,
    RatingsRequest,
    SectorMoneyFlowRequest,
    SectorRankingRequest,
    ShareholdersRequest,
    StockMoneyFlowHistoryRequest,
    StockMoneyFlowIntradayRequest,
    StockNewsRequest,
    StockRankingRequest,
    StockReportsRequest,
    ValuationRequest,
)
from backend.stock_api.public.errors import (
    InvalidStockRequest,
    NoStockData,
    PublicStockDataError,
    UnsupportedStockRequest,
    UpstreamUnavailable,
)
from backend.stock_api.public.normalizers.common import NormalizedData
from backend.stock_api.public.normalizers.content import (
    normalize_announcements,
    normalize_financials,
    normalize_forecast,
    normalize_industry_comparison,
    normalize_market_reports,
    normalize_news_feed,
    normalize_news_search,
    normalize_operating_indicators,
    normalize_ratings,
    normalize_shareholders,
    normalize_stock_news,
    normalize_stock_reports,
    normalize_valuation,
)
from backend.stock_api.public.normalizers.market import (
    normalize_breadth,
    normalize_connect_flow,
    normalize_index_quotes,
    normalize_intraday,
    normalize_kline,
    normalize_quotes,
    normalize_ranking,
    normalize_sector_money_flow,
    normalize_stock_money_flow,
)
from backend.stock_api.public.providers.eastmoney import EastMoneyAdapter
from backend.stock_api.public.providers.sina import SinaAdapter
from backend.stock_api.public.providers.tencent import TencentAdapter

_Operation = Callable[[float, AbortSignal | None], Awaitable[object]]
_Normalizer = Callable[[object], NormalizedData]
_NormalizeRaw = Callable[..., NormalizedData]
_Applies = Callable[[Any], bool]
# category -> (total seconds for the operation, per upstream request seconds)
_TIMEOUTS: dict[str, tuple[float, float]] = {
    "market": (8.0, 3.0),
    "quote": (8.0, 3.0),
    "chart": (12.0, 4.0),
    "ranking": (12.0, 4.0),
    "money_flow": (12.0, 4.0),
    "fundamentals": (15.0, 6.0),
    "index": (12.0, 4.0),
    "research": (25.0, 10.0),
    "news": (12.0, 4.0),
}
_PROVIDER_LABELS = {
    "eastmoney": "东方财富",
    "tencent": "腾讯财经",
    "sina": "新浪财经",
}
_RANKING_SORTS = frozenset({"price", "change_percent", "volume", "amount"})
_TENCENT_RANKING_SORTS = frozenset({"price", "volume", "amount"})
_EASTMONEY_FEEDS = frozenset({"headlines", "flash", "finance", "global"})


@dataclass(frozen=True, slots=True)
class RouteCandidate:
    provider: ProviderName
    execute: _Operation
    normalize: _Normalizer
    fallback_on_empty: bool = False


@dataclass(frozen=True, slots=True)
class _Source:
    """One declarative route row: provider, adapter method, normalizer, filter."""

    provider: ProviderName
    method: str
    normalize: _NormalizeRaw
    fallback_on_empty: bool = False
    applies: _Applies = lambda _request: True


def _src(
    provider: ProviderName,
    method: str,
    normalize: _NormalizeRaw,
    fallback: bool = False,
    applies: _Applies = lambda _request: True,
) -> _Source:
    return _Source(provider, method, normalize, fallback, applies)


def _kline(provider: ProviderName) -> _NormalizeRaw:
    return partial(normalize_kline, provider)


def _ranking(
    provider: ProviderName, *, sectors: bool, local: bool = False
) -> _NormalizeRaw:
    return partial(
        normalize_ranking,
        provider,
        sectors=sectors,
        paginate_locally=local,
    )


def _ranged(request: Any) -> bool:
    return bool(request.start_date is None and request.end_date is None)


def _not_minute(request: Any) -> bool:
    return bool(request.period != "1m")


def _index_daily(request: Any) -> bool:
    return not request.period.endswith("m")


def _index_sina_kline(request: Any) -> bool:
    return bool(request.period != "1m" and _ranged(request))


def _index_minute(request: Any) -> bool:
    return bool(request.period == "1m" and _ranged(request))


def _sina_kline(request: Any) -> bool:
    return bool(
        request.period != "1m" and request.adjust == "none" and _ranged(request)
    )


def _tencent_stock_ranking(request: Any) -> bool:
    return bool(request.market == "all_a" and request.sort in _TENCENT_RANKING_SORTS)


def _sina_sector_ranking(request: Any) -> bool:
    return bool(request.sector_type == "industry" and request.sort in _RANKING_SORTS)


# The five-tuple rows live in these two tables: provider-specific fallback chains
# and the closed set of EastMoney-only operations.
_ROUTES: dict[type[MarketDataRequest], tuple[_Source, ...]] = {
    MarketBreadthRequest: (
        _src(
            "eastmoney",
            "breadth",
            lambda raw, _request: normalize_breadth("eastmoney", raw),
        ),
    ),
    IndexQuoteRequest: tuple(
        _src(
            provider,
            "quote_snapshot",
            partial(normalize_index_quotes, provider),
            True,
        )
        for provider in ("tencent", "sina", "eastmoney")
    ),
    QuoteSnapshotRequest: tuple(
        _src(provider, "quote_snapshot", partial(normalize_quotes, provider), True)
        for provider in ("tencent", "sina", "eastmoney")
    ),
    IndexKlineRequest: (
        _src("tencent", "kline", _kline("tencent"), True, _index_daily),
        _src("sina", "kline", _kline("sina"), True, _index_sina_kline),
        _src("eastmoney", "index_kline_1m", _kline("eastmoney"), True, _index_minute),
        _src(
            "eastmoney",
            "kline",
            _kline("eastmoney"),
            True,
            lambda request: not _index_minute(request),
        ),
    ),
    KlineRequest: (
        _src("tencent", "kline", _kline("tencent"), True, _not_minute),
        _src("sina", "kline", _kline("sina"), True, _sina_kline),
        _src("eastmoney", "kline", _kline("eastmoney"), True),
    ),
    IntradayRequest: (
        _src(
            "tencent",
            "intraday",
            partial(normalize_intraday, "tencent"),
            True,
            lambda request: request.days == 1,
        ),
        _src("eastmoney", "intraday", partial(normalize_intraday, "eastmoney"), True),
    ),
    StockRankingRequest: (
        _src(
            "tencent",
            "stock_ranking",
            _ranking("tencent", sectors=False),
            True,
            _tencent_stock_ranking,
        ),
        _src(
            "sina",
            "stock_ranking",
            _ranking("sina", sectors=False),
            True,
            lambda request: request.sort in _RANKING_SORTS,
        ),
        _src("eastmoney", "stock_ranking", _ranking("eastmoney", sectors=False), True),
    ),
    SectorRankingRequest: (
        _src(
            "tencent",
            "sector_ranking",
            _ranking("tencent", sectors=True),
            True,
            lambda request: request.sort == "price",
        ),
        _src(
            "sina",
            "sector_ranking",
            _ranking("sina", sectors=True, local=True),
            True,
            _sina_sector_ranking,
        ),
        _src("eastmoney", "sector_ranking", _ranking("eastmoney", sectors=True), True),
    ),
    StockMoneyFlowHistoryRequest: tuple(
        _src(
            provider,
            "stock_money_flow_history",
            partial(normalize_stock_money_flow, provider),
            True,
        )
        for provider in ("sina", "eastmoney")
    ),
    StockMoneyFlowIntradayRequest: (
        _src(
            "eastmoney",
            "stock_money_flow_intraday",
            partial(normalize_stock_money_flow, "eastmoney"),
        ),
    ),
    NewsFeedRequest: (
        _src(
            "eastmoney",
            "feed",
            partial(normalize_news_feed, "eastmoney"),
            applies=lambda request: request.feed in _EASTMONEY_FEEDS,
        ),
        _src(
            "sina",
            "feed",
            partial(normalize_news_feed, "sina"),
            applies=lambda request: request.feed != "global",
        ),
    ),
    StockNewsRequest: tuple(
        _src(provider, "stock_news", partial(normalize_stock_news, provider))
        for provider in ("tencent", "sina")
    ),
}

_EASTMONEY_ONLY: dict[type[MarketDataRequest], tuple[str, _NormalizeRaw]] = {
    SectorMoneyFlowRequest: ("sector_money_flow", normalize_sector_money_flow),
    ConnectMoneyFlowRequest: ("connect_money_flow", normalize_connect_flow),
    FinancialsRequest: ("financials", normalize_financials),
    ShareholdersRequest: ("shareholders", normalize_shareholders),
    ValuationRequest: ("valuation", normalize_valuation),
    IndustryComparisonRequest: ("industry_comparison", normalize_industry_comparison),
    OperatingIndicatorsRequest: (
        "operating_indicators",
        normalize_operating_indicators,
    ),
    MarketReportsRequest: ("market_reports", normalize_market_reports),
    StockReportsRequest: ("stock_reports", normalize_stock_reports),
    ForecastRequest: ("forecast", normalize_forecast),
    RatingsRequest: ("ratings", normalize_ratings),
    AnnouncementsRequest: ("announcements", normalize_announcements),
    NewsSearchRequest: ("news_search", normalize_news_search),
}


@dataclass(frozen=True, slots=True)
class PublicProviderAdapters:
    eastmoney: EastMoneyAdapter
    tencent: TencentAdapter
    sina: SinaAdapter


class PublicStockRouter:
    """Routes one business request to one complete source response."""

    def __init__(self, adapters: PublicProviderAdapters) -> None:
        self._adapters = adapters

    async def execute(
        self,
        request: PublicStockRequest,
        *,
        cancellation_token: AbortSignal | None = None,
    ) -> dict[str, object]:
        throw_if_aborted(cancellation_token)
        candidates = self.candidates_for(request)
        if not candidates:
            raise UnsupportedStockRequest(f"{request.operation} 没有可用数据源。")

        category = request.operation.split(".", maxsplit=1)[0]
        total_timeout, upstream_timeout = _TIMEOUTS[category]
        deadline = time.monotonic() + total_timeout
        attempted: list[ProviderName] = []
        failures = 0
        last_error: PublicStockDataError | None = None
        previous_provider: ProviderName | None = None
        previous_empty = False

        for candidate in candidates:
            throw_if_aborted(cancellation_token)
            if candidate.provider not in attempted:
                attempted.append(candidate.provider)
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                last_error = UpstreamUnavailable("公开数据请求超过总超时。")
                break
            request_timeout = min(upstream_timeout, remaining)
            error: PublicStockDataError
            try:
                # Adapters may retry a primary URL with a fallback URL. Each HTTP
                # request gets its own timeout; only the operation total is shared.
                async with asyncio.timeout(remaining):
                    raw = await candidate.execute(request_timeout, cancellation_token)
                normalized = candidate.normalize(raw)
            except asyncio.CancelledError:
                raise
            except TimeoutError:
                error = UpstreamUnavailable("公开数据请求超过总超时。")
            except (InvalidStockRequest, UnsupportedStockRequest):
                raise
            except (NoStockData, UpstreamUnavailable) as exc:
                error = exc
            except Exception as exc:  # adapters must not leak parser internals
                if cancellation_token is not None and cancellation_token.aborted:
                    cancellation_token.throw_if_aborted()
                error = UpstreamUnavailable("公开数据源返回了无法处理的数据。")
                error.__cause__ = exc
            else:
                fallback_used = failures > 0
                warnings: list[str] = []
                if fallback_used:
                    previous = (
                        _PROVIDER_LABELS[previous_provider]
                        if previous_provider
                        else "首选数据源"
                    )
                    status = "未返回有效数据" if previous_empty else "暂时不可用"
                    warnings.append(
                        f"{previous}{status}，已使用{_PROVIDER_LABELS[candidate.provider]}。"
                    )
                warnings.extend(normalized.warnings)
                return {
                    "data": normalized.data,
                    "meta": {
                        "operation": request.operation,
                        "source": candidate.provider,
                        "attempted_sources": attempted,
                        "fallback_used": fallback_used,
                        "degraded": normalized.degraded,
                        "fetched_at": _now_iso(),
                        "warnings": warnings,
                    },
                }

            last_error = error
            if isinstance(error, NoStockData) and candidate.fallback_on_empty:
                failures += 1
                previous_provider = candidate.provider
                previous_empty = True
                continue
            if not error.retryable:
                raise error
            failures += 1
            previous_provider = candidate.provider
            previous_empty = False

        if last_error is None:
            raise UpstreamUnavailable("公开数据源暂时不可用。")
        raise last_error

    def candidates_for(self, request: PublicStockRequest) -> list[RouteCandidate]:
        request_type = type(request)
        single = _EASTMONEY_ONLY.get(request_type)
        sources = (_src("eastmoney", *single),) if single else _ROUTES.get(request_type)
        if sources is None:
            raise InvalidStockRequest("不支持的公开股票数据请求。")
        candidates: list[RouteCandidate] = []
        for source in sources:
            if not source.applies(request):
                continue
            adapter = getattr(self._adapters, source.provider)
            candidates.append(
                _candidate(
                    source.provider,
                    getattr(adapter, source.method),
                    request,
                    _normalizer(source, request),
                    fallback_on_empty=source.fallback_on_empty,
                )
            )
        return candidates


def _normalizer(source: _Source, request: PublicStockRequest) -> _Normalizer:
    def normalize(raw: object) -> NormalizedData:
        return source.normalize(raw, request)

    return normalize


def _candidate(
    provider: ProviderName,
    method: Callable[..., Awaitable[object]],
    request: PublicStockRequest,
    normalize: _Normalizer,
    *,
    fallback_on_empty: bool = False,
) -> RouteCandidate:
    async def execute(
        timeout_seconds: float, cancellation_token: AbortSignal | None
    ) -> object:
        return await method(
            request,
            timeout_seconds=timeout_seconds,
            cancellation_token=cancellation_token,
        )

    return RouteCandidate(
        provider=provider,
        execute=execute,
        normalize=normalize,
        fallback_on_empty=fallback_on_empty,
    )


def _now_iso() -> str:
    return datetime.now(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


__all__ = ["PublicProviderAdapters", "PublicStockRouter", "RouteCandidate"]
