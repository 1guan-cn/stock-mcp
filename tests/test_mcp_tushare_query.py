"""tushare_query 契约测试 — 白名单、行数截断、写操作拒绝。"""

import json
from types import SimpleNamespace

import pandas as pd

from stock_service.mcp_server import tushare_query
from stock_service.services import query as query_service


def _parse(raw: str) -> dict:
    return json.loads(raw)


def test_factor_value_rejected():
    """语义混杂的接口不进白名单。"""
    data = _parse(tushare_query("factor_value"))
    assert data["unsupported_reason"] == "api_not_authorized"
    assert data["items"] == []


def test_write_ops_rejected():
    """p_save / p_delete 是写操作，必须拒绝。"""
    for name in ("p_save", "p_delete"):
        data = _parse(tushare_query(name, {"name": "x"}))
        assert data["unsupported_reason"] == "api_not_authorized"


def test_rate_limited_interfaces_rejected():
    for name in ("stk_mins", "rt_cb_k", "hk_daily"):
        data = _parse(tushare_query(name))
        assert data["unsupported_reason"] == "api_not_authorized"


def test_whitelist_contents():
    from stock_service.data.tushare_whitelist import TUSHARE_QUERY_WHITELIST

    assert len(TUSHARE_QUERY_WHITELIST) == 219
    assert "daily" in TUSHARE_QUERY_WHITELIST
    assert "fut_daily" in TUSHARE_QUERY_WHITELIST
    assert "p_get" in TUSHARE_QUERY_WHITELIST  # 只读的保留
    assert "factor_value" not in TUSHARE_QUERY_WHITELIST
    assert "p_save" not in TUSHARE_QUERY_WHITELIST
    assert "p_delete" not in TUSHARE_QUERY_WHITELIST


def test_rows_truncated_with_has_more(monkeypatch):
    """超过 limit 时截断并置 has_more=true。"""
    fake = pd.DataFrame(
        [{"trade_date": "20261126", "close": 1.0, "vol": 100.0} for _ in range(500)]
    )
    monkeypatch.setattr(
        query_service.ts, "_api", lambda: SimpleNamespace(daily=lambda **kw: fake)
    )
    data = _parse(tushare_query("daily", {"trade_date": "20261126"}, limit=200))
    assert data["rows"] == 200
    assert data["has_more"] is True
    assert data["as_of"] == "20261126"
    assert data["fields"] == ["trade_date", "close", "vol"]


def test_limit_hard_cap(monkeypatch):
    """limit 超过 2000 时按 2000 截断。"""
    fake = pd.DataFrame([{"trade_date": "20261126"} for _ in range(2500)])
    monkeypatch.setattr(
        query_service.ts, "_api", lambda: SimpleNamespace(daily=lambda **kw: fake)
    )
    data = _parse(tushare_query("daily", {}, limit=99999))
    assert data["rows"] == 2000
    assert data["has_more"] is True


def test_unknown_api_rejected():
    data = _parse(tushare_query("not_a_real_api"))
    assert data["unsupported_reason"] == "api_not_authorized"
