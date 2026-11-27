"""Data 层 — 日线行情 + 复权因子 + 实时行情。"""

import time

from stock_service.data._cache import fetch_with_cache
from stock_service.data.adapters import akshare as ak
from stock_service.data.adapters import tushare as ts
from stock_service.data.store import quote as quote_store
from stock_service.models import AssetType, DataType
from stock_service.models.quote import DailyBar, FuturesBar


def get_daily(
    symbol: str, asset_type: str, start_date: str, end_date: str
) -> list[DailyBar]:
    """获取日线数据（自动缓存，按 asset_type 分派）。"""
    if asset_type == AssetType.INDEX:
        return fetch_with_cache(
            symbol, DataType.INDEX_DAILY, start_date, end_date,
            fetch_fn=lambda s, a, b: ts.get_index_daily(s, a, b),
            save_fn=quote_store.save_index_bars,
            query_fn=quote_store.get_cached_index_bars,
        )
    elif asset_type == AssetType.FUND:
        return fetch_with_cache(
            symbol, DataType.FUND_DAILY, start_date, end_date,
            fetch_fn=lambda s, a, b: ts.get_fund_daily(s, a, b),
            save_fn=quote_store.save_fund_bars,
            query_fn=quote_store.get_cached_fund_bars,
        )
    else:
        return fetch_with_cache(
            symbol, DataType.STOCK_DAILY, start_date, end_date,
            fetch_fn=lambda s, a, b: ts.get_stock_daily(s, a, b),
            save_fn=quote_store.save_stock_bars,
            query_fn=quote_store.get_cached_stock_bars,
        )


def get_realtime(code: str, asset_type: str) -> dict | None:
    """获取实时行情（不缓存，直接透传 Adapter）。

    Args:
        code: 纯代码，A股为数字如 "000001"，美股为 ticker 如 "AAPL"
        asset_type: "stock"/"fund"/"index"/"hk"/"us"
    """
    return ak.get_realtime_quote(code, asset_type)


def get_reverse_repo_quotes(catalog: list[tuple[str, str, str]]) -> list[dict]:
    """获取国债逆回购实时报价（不缓存，直接透传 Adapter）。"""
    return ak.get_reverse_repo_quotes(catalog)


def get_adj_factors(
    symbol: str, start_date: str, end_date: str, *, is_fund: bool = False
) -> dict[str, float]:
    """获取复权因子（自动缓存）。"""
    return fetch_with_cache(
        symbol, DataType.ADJ_FACTOR, start_date, end_date,
        fetch_fn=lambda s, a, b: ts.get_adj_factor(s, a, b, is_fund=is_fund),
        save_fn=quote_store.save_adj_factors,
        query_fn=quote_store.get_cached_adj_factors,
    )


def get_futures_daily(
    symbol: str, start_date: str, end_date: str
) -> list[FuturesBar]:
    """获取期货日线（自动缓存，新表 futures_daily_bar）。"""
    return fetch_with_cache(
        symbol, DataType.FUTURES_DAILY, start_date, end_date,
        fetch_fn=lambda s, a, b: ts.get_futures_daily(s, a, b),
        save_fn=quote_store.save_futures_bars,
        query_fn=quote_store.get_cached_futures_bars,
    )


# ── 港股日线（限频接口，进程内 TTL 缓存）──

_HK_DAILY_CACHE: dict[tuple[str, str, str], tuple[float, list[DailyBar]]] = {}
_HK_DAILY_TTL_SECONDS = 3600


def get_hk_daily(
    symbol: str, start_date: str, end_date: str
) -> list[DailyBar]:
    """港股日线（进程内 1 小时缓存）。

    `hk_daily` 限频 1 次/小时，**不能走 `fetch_with_cache`** —— 后者会把
    「最晚日期 = 今天」的覆盖范围降为昨天，以保证当天数据每次重拉，
    一小时内第二次调用必然撞限频。这里按 (symbol, start, end) 做 TTL 缓存，
    同参数 1 小时内只打一次上游；限频异常不写缓存，直接抛给 service 层。
    """
    key = (symbol, start_date, end_date)
    now = time.monotonic()
    hit = _HK_DAILY_CACHE.get(key)
    if hit is not None and now - hit[0] < _HK_DAILY_TTL_SECONDS:
        return hit[1]
    bars = ts.get_hk_daily(symbol, start_date, end_date)
    _HK_DAILY_CACHE[key] = (now, bars)
    return bars
