"""get_futures_quote 契约测试 — 单位换算、per_unit 回查与失败语义。"""

import json

import pytest

from stock_service.data import quote as quote_data
from stock_service.data.adapters import tushare as ts
from stock_service.mcp_server import get_futures_quote
from stock_service.models.quote import FuturesBar


def _parse(raw: str) -> dict:
    return json.loads(raw)


@pytest.fixture
def fut_fixture(monkeypatch):
    monkeypatch.setattr(
        ts,
        "get_futures_basic",
        lambda code: {
            "ts_code": "LH.DCE",
            "name": "生猪主力",
            "fut_code": "LH",
            "per_unit": 16.0,
            "trade_unit": "吨",
            "quote_unit": "人民币元/吨",
        },
    )
    monkeypatch.setattr(
        quote_data,
        "get_futures_daily",
        lambda s, a, b: [
            FuturesBar(
                date="20261126", open=9430.0, high=9510.0, low=9360.0,
                close=9495.0, settle=9450.0, volume=141519.0,
                amount_yuan=21405532400.0, open_interest=211088.0, oi_chg=2011.0,
            ),
        ],
    )


def test_quote_units(fut_fixture):
    """per_unit 取 16（不是 multiplier）；amount_yuan 是元。"""
    data = _parse(get_futures_quote("LH.DCE", "20260101", "20261126"))
    assert data["per_unit"] == 16.0
    assert data["quote_unit"] == "人民币元/吨"
    assert data["trade_unit"] == "吨"
    assert data["as_of"] == "20261126"
    bar = data["bars"][0]
    assert bar["close"] == 9495.0
    assert bar["volume"] == 141519.0
    assert bar["amount_yuan"] == 21405532400.0
    assert bar["open_interest"] == 211088.0


def test_symbol_not_found(monkeypatch):
    monkeypatch.setattr(ts, "get_futures_basic", lambda code: None)
    data = _parse(get_futures_quote("XX9999.DCE", "20260101", "20261126"))
    assert data["unsupported_reason"] == "futures_symbol_not_found"


def test_data_unavailable(fut_fixture, monkeypatch):
    """合约存在但区间内无数据 → data_unavailable，且不带 stale_days。"""
    monkeypatch.setattr(quote_data, "get_futures_daily", lambda s, a, b: [])
    data = _parse(get_futures_quote("LH.DCE", "20260101", "20261126"))
    assert data["unsupported_reason"] == "data_unavailable"
    assert data["bars"] == []
    assert "stale_days" not in data
