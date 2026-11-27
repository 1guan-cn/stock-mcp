"""get_stock_extras 契约测试 — 取最新质押、无解禁字段、子项独立失败。"""

import json

import pytest

from stock_service.data.adapters import tushare as ts
from stock_service.mcp_server import get_stock_extras
from stock_service.services import factor as factor_service


def _parse(raw: str) -> dict:
    return json.loads(raw)


@pytest.fixture
def extras_fixture(monkeypatch):
    monkeypatch.setattr(factor_service.listing_data, "ensure_data", lambda: None)
    monkeypatch.setattr(
        factor_service.listing_data,
        "resolve_symbols",
        lambda code: [("002714.SZ", "牧原股份", "stock")],
    )
    monkeypatch.setattr(
        ts,
        "get_pledge_stat",
        lambda s: [
            {"end_date": "20250101", "pledge_ratio": 45.0},
            {
                "end_date": "20261120", "pledge_ratio": 0.13, "pledge_count": 7.0,
                "unrest_pledge": 726.2, "rest_pledge": 0.0, "total_share": 546277.3,
            },
        ],
    )
    monkeypatch.setattr(
        ts,
        "get_holder_trades",
        lambda s, a, b: [
            {
                "ann_date": "20261104", "holder_name": "机构专用", "holder_type": "P",
                "in_de": "DE", "change_vol": 679600.0, "change_ratio": 0.0207,
                "avg_price": 43.13,
            },
        ],
    )
    monkeypatch.setattr(
        ts,
        "get_repurchases",
        lambda s: [
            {
                "ann_date": "20250827", "end_date": "20250826", "proc": "完成",
                "vol": 69586500.0, "amount": 3001295200.0,
                "high_limit": 56.14, "low_limit": 36.16,
            },
        ],
    )
    monkeypatch.setattr(
        ts,
        "get_holder_number",
        lambda s: [
            {"end_date": "20260930", "holder_num": 271157.0},
            {"end_date": "20260630", "holder_num": 331108.0},
        ],
    )


def test_pledge_takes_latest_not_history(extras_fixture):
    """全历史里必须取最新一期：0.13，不是三年前的 45.0。"""
    data = _parse(get_stock_extras("002714.SZ"))
    assert data["pledge"]["end_date"] == "20261120"
    assert data["pledge"]["pledge_ratio"] == 0.13


def test_all_four_blocks_present(extras_fixture):
    data = _parse(get_stock_extras("002714.SZ"))
    assert len(data["holder_trades"]) == 1
    assert len(data["repurchases"]) == 1
    assert len(data["holder_number"]) == 2
    assert data["partial_failures"] == []


def test_no_float_schedule_field(extras_fixture):
    """share_float 不提供未来解禁，返回体里不该有这个字段。"""
    data = _parse(get_stock_extras("002714.SZ"))
    assert "float_schedule" not in data


def test_partial_failure_does_not_sink_tool(extras_fixture, monkeypatch):
    """质押接口挂了，其余三项照常返回。"""

    def boom(symbol):
        raise TimeoutError("upstream timeout")

    monkeypatch.setattr(ts, "get_pledge_stat", boom)
    data = _parse(get_stock_extras("002714.SZ"))
    assert "pledge" not in data  # None 被 exclude_none 隐藏
    assert any("pledge" in f for f in data["partial_failures"])
    assert len(data["holder_trades"]) == 1
    assert len(data["repurchases"]) == 1


def test_non_stock_returns_unsupported(monkeypatch):
    monkeypatch.setattr(factor_service.listing_data, "ensure_data", lambda: None)
    monkeypatch.setattr(
        factor_service.listing_data,
        "resolve_symbols",
        lambda code: [("510300.SH", "沪深300ETF", "fund")],
    )
    data = _parse(get_stock_extras("510300.SH"))
    assert data["unsupported_reason"] == "asset_type_not_supported"
