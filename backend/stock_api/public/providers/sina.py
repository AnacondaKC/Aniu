"""Sina Finance adapter for the fixed public A-share catalog."""

from __future__ import annotations

import re

from backend.stock_api.public.cancellation import CancellationToken as AbortSignal
from backend.stock_api.public.contracts import (
    IndexKlineRequest,
    IndexQuoteRequest,
    KlineRequest,
    NewsFeedRequest,
    QuoteSnapshotRequest,
    SectorRankingRequest,
    StockMoneyFlowHistoryRequest,
    StockNewsRequest,
    StockRankingRequest,
)
from backend.stock_api.public.errors import UpstreamUnavailable
from backend.stock_api.public.providers.base import (
    FixedPublicAdapter,
    build_url,
    parse_jsonp,
    parse_quotes,
    provider_symbol,
    public_headers,
)


class SinaAdapter(FixedPublicAdapter):
    provider = "sina"

    async def quote_snapshot(
        self,
        request: QuoteSnapshotRequest | IndexQuoteRequest,
        *,
        timeout_seconds: float,
        cancellation_token: AbortSignal | None,
    ) -> object:
        symbols = ",".join(provider_symbol(item) for item in request.symbols)
        source = await self._text(
            operation=request.operation,
            endpoint="sina_realtime_quotes",
            url=f"https://hq.sinajs.cn/list={symbols}",
            timeout_seconds=timeout_seconds,
            cancellation_token=cancellation_token,
            headers=public_headers(referer="https://finance.sina.com.cn/"),
            encoding="gbk",
        )
        return {"quotes": _parse_quotes(source)}

    async def kline(
        self,
        request: KlineRequest | IndexKlineRequest,
        *,
        timeout_seconds: float,
        cancellation_token: AbortSignal | None,
    ) -> object:
        scale = {
            "5m": 5,
            "15m": 15,
            "30m": 30,
            "60m": 60,
            "day": 240,
            "week": 1200,
            "month": 7200,
        }[request.period]
        endpoint = (
            "sina_intraday_kline"
            if request.period.endswith("m")
            else "sina_price_history"
        )
        origin = (
            "https://money.finance.sina.com.cn"
            if request.period.endswith("m")
            else "https://quotes.sina.cn"
        )
        path = (
            "/quotes_service/api/json_v2.php/CN_MarketData.getKLineData"
            if request.period.endswith("m")
            else "/cn/api/json_v2.php/CN_MarketDataService.getKLineData"
        )
        params = {
            "symbol": provider_symbol(request.symbol),
            "scale": scale,
            "ma": "no",
            "datalen": request.limit,
        }
        return await self._json(
            operation=request.operation,
            endpoint=endpoint,
            url=build_url(origin, path, params),
            timeout_seconds=timeout_seconds,
            cancellation_token=cancellation_token,
            headers=public_headers(referer="https://finance.sina.com.cn/"),
        )

    async def stock_ranking(
        self,
        request: StockRankingRequest,
        *,
        timeout_seconds: float,
        cancellation_token: AbortSignal | None,
    ) -> object:
        sort = {
            "price": "trade",
            "change_percent": "changepercent",
            "volume": "volume",
            "amount": "amount",
        }.get(request.sort)
        if sort is None:
            raise UpstreamUnavailable("新浪不支持该个股排行指标。", retryable=False)
        params = {
            "page": request.page,
            "num": request.limit,
            "sort": sort,
            "asc": 1 if request.order == "asc" else 0,
            "node": {
                "all_a": "hs_a",
                "sh_a": "sh_a",
                "sz_a": "sz_a",
                "chinext": "cyb",
                "star": "kcb",
            }[request.market],
            "symbol": "",
            "_s_r_a": "init",
        }
        return await self._json(
            operation=request.operation,
            endpoint="sina_market_snapshot",
            url=build_url(
                "https://vip.stock.finance.sina.com.cn",
                "/quotes_service/api/json_v2.php/Market_Center.getHQNodeData",
                params,
            ),
            timeout_seconds=timeout_seconds,
            cancellation_token=cancellation_token,
            headers=public_headers(referer="https://finance.sina.com.cn/"),
        )

    async def sector_ranking(
        self,
        request: SectorRankingRequest,
        *,
        timeout_seconds: float,
        cancellation_token: AbortSignal | None,
    ) -> object:
        source = await self._text(
            operation=request.operation,
            endpoint="sina_industry_overview",
            url=build_url(
                "https://money.finance.sina.com.cn",
                "/q/view/newFLJK.php",
                {"param": "industry"},
            ),
            timeout_seconds=timeout_seconds,
            cancellation_token=cancellation_token,
            headers=public_headers(referer="https://finance.sina.com.cn/"),
            encoding="gbk",
            parser=parse_jsonp,
        )
        return source

    async def stock_money_flow_history(
        self,
        request: StockMoneyFlowHistoryRequest,
        *,
        timeout_seconds: float,
        cancellation_token: AbortSignal | None,
    ) -> object:
        params = {
            "page": request.page,
            "num": request.limit,
            "sort": "netamount",
            "asc": 0,
            "daima": provider_symbol(request.symbol),
        }
        return await self._json(
            operation=request.operation,
            endpoint="sina_stock_money_flow",
            url=build_url(
                "https://vip.stock.finance.sina.com.cn",
                "/quotes_service/api/json_v2.php/MoneyFlow.ssl_qsfx_zjlrqs",
                params,
            ),
            timeout_seconds=timeout_seconds,
            cancellation_token=cancellation_token,
            headers=public_headers(referer="https://finance.sina.com.cn/"),
        )

    async def feed(
        self,
        request: NewsFeedRequest,
        *,
        timeout_seconds: float,
        cancellation_token: AbortSignal | None,
    ) -> object:
        channel = (
            "finance"
            if request.feed in {"headlines", "finance"}
            else "stocks"
            if request.feed in {"flash", "stocks"}
            else "money"
        )
        params = {
            "pageid": 153,
            "lid": {"finance": 2516, "stocks": 2517, "money": 2519}[channel],
            "num": request.limit,
            "page": request.page,
        }
        return await self._json(
            operation=request.operation,
            endpoint="sina_rolling_news",
            url=build_url("https://feed.mix.sina.com.cn", "/api/roll/get", params),
            timeout_seconds=timeout_seconds,
            cancellation_token=cancellation_token,
            headers=public_headers(referer="https://finance.sina.com.cn/"),
        )

    async def stock_news(
        self,
        request: StockNewsRequest,
        *,
        timeout_seconds: float,
        cancellation_token: AbortSignal | None,
    ) -> object:
        symbol = provider_symbol(request.symbol)
        return {
            "body": await self._text(
                operation=request.operation,
                endpoint="sina_stock_news_page",
                url=f"https://vip.stock.finance.sina.com.cn/corp/go.php/vCB_AllNewsStock/symbol/{symbol}.phtml",
                timeout_seconds=timeout_seconds,
                cancellation_token=cancellation_token,
                headers=public_headers(
                    referer="https://finance.sina.com.cn/", html=True
                ),
                encoding="gbk",
            )
        }


_QUOTE_LINE = re.compile(
    r'(?:^|[\r\n])\s*var\s+hq_str_([A-Za-z0-9_]+)="((?:\\.|[^"])*)";?'
)

_SINA_QUOTE_FIELDS: tuple[tuple[str, int], ...] = (
    ("name", 0),
    ("open", 1),
    ("previous_close", 2),
    ("price", 3),
    ("high", 4),
    ("low", 5),
    ("volume_shares", 8),
    ("amount_cny", 9),
    ("date", 30),
    ("time", 31),
)
_SINA_NUMBER_FIELDS = frozenset(
    {"open", "previous_close", "price", "high", "low", "volume_shares", "amount_cny"}
)


def _parse_quotes(source: str) -> list[dict[str, object]]:
    return parse_quotes(
        source,
        pattern=_QUOTE_LINE,
        separator=",",
        fields=_SINA_QUOTE_FIELDS,
        number_keys=_SINA_NUMBER_FIELDS,
    )


__all__ = ["SinaAdapter"]
