"""Service 层 — tushare 接口透传（探索用，不保证口径）。

设计要点：
- 只放行白名单内的 219 个 api_name；不在白名单一律 `api_not_authorized`，
  不把 tushare 的 40203 原文透给调用方。
- 行数上限默认 200 / 硬上限 2000；序列化后超过 256 KB 继续截断并置 `has_more`。
- 字段名原样返回（透传的意义是让人看到原始结构），不做重命名、不复权。
- **不缓存**：参数空间太大，缓存命中率不可控。
"""

import json
from concurrent.futures import ThreadPoolExecutor
from concurrent.futures import TimeoutError as FuturesTimeoutError

from stock_service.data.adapters import tushare as ts
from stock_service.data.tushare_whitelist import TUSHARE_QUERY_WHITELIST
from stock_service.models import UnsupportedReason

_MAX_LIMIT = 2000
_DEFAULT_LIMIT = 200
_MAX_BYTES = 256 * 1024
_TIMEOUT_SECONDS = 30

_DATE_FIELDS = ("trade_date", "nav_date", "end_date", "ann_date")

# 白名单里存在但**透传禁用**的接口：
# - hk_daily 是 L1 专用（3.6 港股日线，限频），走 get_daily_quote
# - 其余本就不在白名单，这里显式再挡一次，防止未来白名单误加
_BLOCKED_IN_QUERY = frozenset(
    {"hk_daily", "stk_mins", "rt_cb_k", "factor_value", "p_save", "p_delete"}
)


def _empty(api_name: str, params: dict, reason: UnsupportedReason | None) -> dict:
    return {
        "api_name": api_name,
        "params": params,
        "as_of": None,
        "rows": 0,
        "has_more": False,
        "fields": [],
        "items": [],
        "unsupported_reason": reason.value if reason else None,
    }


def _infer_as_of(records: list[dict]) -> str | None:
    """从返回行里找日期字段的最大值；找不到则 None。"""
    for field in _DATE_FIELDS:
        values = [str(r[field]) for r in records if r.get(field)]
        if values:
            return max(values)
    return None


def tushare_query(
    api_name: str,
    params: dict | None = None,
    limit: int = _DEFAULT_LIMIT,
) -> dict:
    """透传调用 tushare 接口，返回原始字段。"""
    params = dict(params or {})

    if api_name in _BLOCKED_IN_QUERY or api_name not in TUSHARE_QUERY_WHITELIST:
        return _empty(api_name, params, UnsupportedReason.API_NOT_AUTHORIZED)

    try:
        limit = int(limit)
    except (TypeError, ValueError):
        limit = _DEFAULT_LIMIT
    limit = max(1, min(limit, _MAX_LIMIT))

    api_func = getattr(ts._api(), api_name, None)
    if api_func is None:
        return _empty(api_name, params, UnsupportedReason.API_NOT_AUTHORIZED)

    executor = ThreadPoolExecutor(max_workers=1)
    try:
        future = executor.submit(lambda: api_func(**params))
        df = future.result(timeout=_TIMEOUT_SECONDS)
    except FuturesTimeoutError:
        return _empty(api_name, params, UnsupportedReason.UPSTREAM_TIMEOUT)
    except Exception as e:
        message = str(e)
        if "频率超限" in message:
            return _empty(api_name, params, UnsupportedReason.UPSTREAM_RATE_LIMITED)
        return _empty(api_name, params, UnsupportedReason.DATA_UNAVAILABLE)
    finally:
        executor.shutdown(wait=False)

    if df is None or df.empty:
        return _empty(api_name, params, None)

    records = ts._clean_nan(df.to_dict("records"))
    fields = [str(c) for c in df.columns]
    has_more = len(records) > limit
    items = records[:limit]

    result = {
        "api_name": api_name,
        "params": params,
        "as_of": _infer_as_of(items),
        "rows": len(items),
        "has_more": has_more,
        "fields": fields,
        "items": items,
        "unsupported_reason": None,
    }

    # 字节上限：行数达标但体积仍可能超限（如 fina_indicator 100+ 字段）
    while len(json.dumps(result, ensure_ascii=False).encode("utf-8")) > _MAX_BYTES:
        if len(items) <= 1:
            items = []
        else:
            items = items[: max(1, len(items) * 3 // 4)]
        result["items"] = items
        result["rows"] = len(items)
        result["has_more"] = True

    return result
