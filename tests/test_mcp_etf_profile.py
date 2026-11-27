"""get_etf_profile 契约测试 — AUM 单位、溢价同日、失败语义。"""

import json

import pytest

from stock_service.data.adapters import akshare as ak
from stock_service.data.adapters import tushare as ts
from stock_service.mcp_server import get_etf_profile
from stock_service.services import factor as factor_service


def _parse(raw: str) -> dict:
    return json.loads(raw)


@pytest.fixture
def etf_fixture(monkeypatch):
    monkeypatch.setattr(factor_service.listing_data, "ensure_data", lambda: None)
    monkeypatch.setattr(
        factor_service.listing_data,
        "resolve_symbols",
        lambda code: [("159812.SZ", "前海开源黄金ETF", "fund")],
    )
    monkeypatch.setattr(
        ts,
        "get_etf_share_latest",
        lambda s, a, b: {
            "trade_date": "20261126",
            "ts_code": "159812.SZ",
            "total_share": 17551.3149,
            "total_size": 127176.8278,
            "nav": 7.2460,
            "close": 7.234,
        },
    )
    monkeypatch.setattr(
        ts,
        "get_fund_meta",
        lambda s: {
            "name": "前海开源黄金ETF",
            "benchmark": "上海黄金交易所Au99.99现货实盘合约收益率×100%",
            "m_fee": 0.5,
            "c_fee": 0.1,
        },
    )


def test_aum_and_premium(etf_fixture):
    """AUM = total_size / 1e4；溢价用同一行的 close 与 nav。"""
    data = _parse(get_etf_profile("159812.SZ"))
    assert data["code"] == "159812.SZ"
    assert data["aum_yi"] == pytest.approx(12.7177, abs=0.01)
    assert data["nav"] == 7.246
    assert data["shares_wan"] == 17551.3149
    assert data["trade_date"] == "20261126"
    assert data["as_of"] == "20261126"
    # (7.234 / 7.246 - 1) * 100
    assert data["premium_pct"] == pytest.approx(-0.1656, abs=0.01)
    assert data["benchmark"].startswith("上海黄金交易所")
    assert data["m_fee_pct"] == 0.5
    assert data["c_fee_pct"] == 0.1


def test_not_etf(monkeypatch):
    """股票代码 → not_etf，不返回空数组。"""
    monkeypatch.setattr(factor_service.listing_data, "ensure_data", lambda: None)
    monkeypatch.setattr(
        factor_service.listing_data,
        "resolve_symbols",
        lambda code: [("000001.SZ", "平安银行", "stock")],
    )
    data = _parse(get_etf_profile("000001.SZ"))
    assert data["unsupported_reason"] == "not_etf"


def test_symbol_not_found(monkeypatch):
    monkeypatch.setattr(factor_service.listing_data, "ensure_data", lambda: None)
    monkeypatch.setattr(factor_service.listing_data, "resolve_symbols", lambda code: [])
    data = _parse(get_etf_profile("999999.SZ"))
    assert data["unsupported_reason"] == "etf_not_found"


def test_share_unavailable_returns_null_not_zero(etf_fixture, monkeypatch):
    """有基金元数据但无份额记录 → aum_yi 为 null（被 exclude_none 隐藏），不是 0。"""
    monkeypatch.setattr(ts, "get_etf_share_latest", lambda s, a, b: None)
    data = _parse(get_etf_profile("159812.SZ"))
    assert data["unsupported_reason"] == "etf_share_unavailable"
    assert "aum_yi" not in data
    assert "nav" not in data
    assert data["benchmark"].startswith("上海黄金交易所")


def test_commodity_lh_mapping():
    """生猪映射必须存在，且走 futures 分支（单位元/吨）。"""
    assert ak._COMMODITY_MAP["LH"] == ("LH0", "futures")
