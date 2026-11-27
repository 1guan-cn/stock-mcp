"""Tushare 数据源适配器 — 原始数据翻译为标准模型。"""

import math
from concurrent.futures import ThreadPoolExecutor
from functools import lru_cache

import tushare as ts

from stock_service.config import settings
from stock_service.models.listing import FundInfo, IndexInfo, StockInfo
from stock_service.models.quote import DailyBar, FuturesBar


def _clean_nan(records: list[dict]) -> list[dict]:
    for row in records:
        for k, v in row.items():
            if isinstance(v, float) and math.isnan(v):
                row[k] = None
    return records


class RateLimitedError(RuntimeError):
    """上游接口限频（如 hk_daily 1 次/小时）。调用方据此给 hk_daily_rate_limited。"""


def _norm_date(value):
    """标准化 Tushare trade_date 为 YYYYMMDD。

    Tushare 大多数接口返回 YYYYMMDD，但部分基金接口（如 fund_daily 对
    某些 ETF）返回 YYYY-MM-DD。统一在 adapter 出口剥离分隔符，避免污染
    下游 DB / cache 层（_cache.calc_missing_ranges 用 strptime('%Y%m%d')）。
    """
    if value is None:
        return value
    return str(value).replace("-", "")


@lru_cache(maxsize=1)
def _api():
    pro = ts.pro_api(settings.tushare_token)
    if settings.tushare_base_url:
        pro._DataApi__http_url = settings.tushare_base_url
    return pro


# ── 股票日线 ──

def get_stock_daily(symbol: str, start_date: str, end_date: str) -> list[DailyBar]:
    with ThreadPoolExecutor(max_workers=2) as executor:
        f_daily = executor.submit(
            _api().daily, ts_code=symbol, start_date=start_date, end_date=end_date
        )
        f_basic = executor.submit(
            _api().daily_basic, ts_code=symbol, start_date=start_date, end_date=end_date
        )
        df_daily = f_daily.result()
        df_basic = f_basic.result()

    if df_daily is None or df_daily.empty:
        return []

    basic_map: dict[str, dict] = {}
    if df_basic is not None and not df_basic.empty:
        basic_map = {
            _norm_date(row["trade_date"]): row for row in df_basic.to_dict("records")
        }

    bars: list[DailyBar] = []
    for row in df_daily.to_dict("records"):
        trade_date = _norm_date(row["trade_date"])
        basic = basic_map.get(trade_date, {})
        bars.append(
            DailyBar(
                date=trade_date,
                open=row["open"],
                high=row["high"],
                low=row["low"],
                close=row["close"],
                pre_close=row.get("pre_close"),
                change=row.get("change"),
                pct_chg=row.get("pct_chg"),
                volume=row["vol"],
                amount=row.get("amount"),
                turnover_rate=basic.get("turnover_rate"),
                turnover_rate_f=basic.get("turnover_rate_f"),
                volume_ratio=basic.get("volume_ratio"),
                pe=basic.get("pe"),
                pe_ttm=basic.get("pe_ttm"),
                pb=basic.get("pb"),
                ps=basic.get("ps"),
                ps_ttm=basic.get("ps_ttm"),
                dv_ratio=basic.get("dv_ratio"),
                dv_ttm=basic.get("dv_ttm"),
                total_share=basic.get("total_share"),
                float_share=basic.get("float_share"),
                free_share=basic.get("free_share"),
                total_mv=basic.get("total_mv"),
                circ_mv=basic.get("circ_mv"),
            )
        )
    bars.sort(key=lambda b: b.date)
    return bars


# ── 基金日线 ──

def get_fund_daily(symbol: str, start_date: str, end_date: str) -> list[DailyBar]:
    df = _api().fund_daily(ts_code=symbol, start_date=start_date, end_date=end_date)
    if df is None or df.empty:
        return []
    bars = [
        DailyBar(
            date=_norm_date(row["trade_date"]),
            open=row["open"],
            high=row["high"],
            low=row["low"],
            close=row["close"],
            pre_close=row.get("pre_close"),
            change=row.get("change"),
            pct_chg=row.get("pct_chg"),
            volume=row["vol"],
            amount=row.get("amount"),
        )
        for row in df.to_dict("records")
    ]
    bars.sort(key=lambda b: b.date)
    return bars


# ── 指数日线 ──

def get_index_daily(symbol: str, start_date: str, end_date: str) -> list[DailyBar]:
    df = _api().index_daily(ts_code=symbol, start_date=start_date, end_date=end_date)
    if df is None or df.empty:
        return []
    bars = [
        DailyBar(
            date=_norm_date(row["trade_date"]),
            open=row["open"],
            high=row["high"],
            low=row["low"],
            close=row["close"],
            pre_close=row.get("pre_close"),
            change=row.get("change"),
            pct_chg=row.get("pct_chg"),
            volume=row["vol"],
            amount=row.get("amount"),
        )
        for row in df.to_dict("records")
    ]
    bars.sort(key=lambda b: b.date)
    return bars


# ── 复权因子 ──

def get_adj_factor(
    symbol: str, start_date: str, end_date: str, *, is_fund: bool = False
) -> dict[str, float]:
    if is_fund:
        df = _api().fund_adj(ts_code=symbol, start_date=start_date, end_date=end_date)
    else:
        df = _api().adj_factor(ts_code=symbol, start_date=start_date, end_date=end_date)
    if df is None or df.empty:
        return {}
    return {_norm_date(row["trade_date"]): row["adj_factor"] for row in df.to_dict("records")}


# ── 指数估值 ──

def get_index_valuation(symbol: str, start_date: str, end_date: str) -> list[dict]:
    df = _api().index_dailybasic(
        ts_code=symbol,
        start_date=start_date,
        end_date=end_date,
        fields="ts_code,trade_date,pe,pe_ttm,pb,turnover_rate,total_mv,float_mv",
    )
    if df is None or df.empty:
        return []
    records = _clean_nan(df.to_dict("records"))
    for row in records:
        if "trade_date" in row:
            row["trade_date"] = _norm_date(row["trade_date"])
    return records


# ── 列表 ──

def get_stock_list() -> list[StockInfo]:
    df = _api().stock_basic(
        exchange="",
        list_status="L",
        fields="ts_code,name,area,industry,market,list_date",
    )
    if df is None or df.empty:
        return []
    return [
        StockInfo(
            symbol=row["ts_code"],
            name=row["name"],
            area=row.get("area"),
            industry=row.get("industry"),
            market=row.get("market"),
            list_date=row.get("list_date"),
        )
        for row in _clean_nan(df.to_dict("records"))
    ]


def get_fund_list() -> list[FundInfo]:
    df = _api().fund_basic(
        market="E",
        status="L",
        fields="ts_code,name,fund_type,management,list_date",
    )
    if df is None or df.empty:
        return []
    return [
        FundInfo(
            symbol=row["ts_code"],
            name=row["name"],
            fund_type=row.get("fund_type"),
            management=row.get("management"),
            list_date=row.get("list_date"),
        )
        for row in _clean_nan(df.to_dict("records"))
    ]


def get_index_list() -> list[IndexInfo]:
    frames = []
    for market in ("SSE", "SZSE"):
        df = _api().index_basic(market=market)
        if df is not None and not df.empty:
            frames.append(df)
    if not frames:
        return []
    import pandas as pd
    combined = pd.concat(frames, ignore_index=True)
    return [
        IndexInfo(
            symbol=row["ts_code"],
            name=row["name"],
            fullname=row.get("fullname"),
            market=row.get("market"),
            publisher=row.get("publisher"),
            category=row.get("category"),
            list_date=row.get("list_date"),
        )
        for row in _clean_nan(combined.to_dict("records"))
    ]


# ── 个股主力资金流 ──

def get_fund_flow(symbol: str, start_date: str, end_date: str) -> list[dict]:
    """获取个股主力资金流（Tushare moneyflow，仅 A 股个股）。

    字段单位对齐原 AKShare 东财口径：
      - main_force_net / super_large_net / large_net: 元
      - main_force_ratio: 百分比（12.5 代表 12.5%）

    Args:
        symbol: TS 代码，如 "000001.SZ"
        start_date: 起始日期 YYYYMMDD
        end_date: 结束日期 YYYYMMDD
    """
    df = _api().moneyflow(ts_code=symbol, start_date=start_date, end_date=end_date)
    if df is None or df.empty:
        return []

    records = _clean_nan(df.to_dict("records"))
    result: list[dict] = []
    for row in records:
        trade_date = _norm_date(row.get("trade_date"))
        if trade_date is None:
            continue
        elg_net_wan = (row.get("buy_elg_amount") or 0) - (row.get("sell_elg_amount") or 0)
        lg_net_wan = (row.get("buy_lg_amount") or 0) - (row.get("sell_lg_amount") or 0)
        main_net_wan = elg_net_wan + lg_net_wan
        # 单边买入金额合计作为当日成交额近似（万元）
        total_buy_wan = sum(
            (row.get(f) or 0)
            for f in ("buy_sm_amount", "buy_md_amount", "buy_lg_amount", "buy_elg_amount")
        )
        ratio = round(main_net_wan / total_buy_wan * 100, 2) if total_buy_wan else None
        result.append({
            "date": trade_date,
            "main_force_net": round(main_net_wan * 10000, 2),
            "main_force_ratio": ratio,
            "super_large_net": round(elg_net_wan * 10000, 2),
            "large_net": round(lg_net_wan * 10000, 2),
        })
    result.sort(key=lambda r: r["date"])
    return result


# ── ETF 份额变动 ──

def get_etf_fund_flow(symbol: str, start_date: str, end_date: str) -> list[dict]:
    """获取 ETF 份额变动数据（etf_share_size 差分）。

    通过 etf_share_size 获取每日份额（万份）、规模（万元）、净值，
    相邻日期差分得到份额变动和规模变动，净流入 = 份额变动 × 净值。

    Args:
        symbol: TS 代码，如 "510300.SH"
        start_date: 起始日期 YYYYMMDD
        end_date: 结束日期 YYYYMMDD
    """
    df = _api().etf_share_size(
        ts_code=symbol, start_date=start_date, end_date=end_date,
        fields="trade_date,ts_code,total_share,total_size,nav,close",
    )
    if df is None or df.empty:
        return []

    records = _clean_nan(df.to_dict("records"))
    for row in records:
        row["trade_date"] = _norm_date(row.get("trade_date"))
    records.sort(key=lambda r: r["trade_date"])

    result: list[dict] = []
    for i in range(1, len(records)):
        curr = records[i]
        prev = records[i - 1]

        date_str = curr["trade_date"]
        share_curr = curr.get("total_share")  # 万份
        share_prev = prev.get("total_share")
        if share_curr is None or share_prev is None:
            continue

        share_change = round(share_curr - share_prev, 2)  # 万份

        # 规模变动：万元 → 亿元
        size_curr = curr.get("total_size")
        size_prev = prev.get("total_size")
        scale_change = None
        if size_curr is not None and size_prev is not None:
            scale_change = round((size_curr - size_prev) / 10000, 4)  # 亿元

        # 净流入 = 份额变动 × 净值（万元）
        nav = curr.get("nav")
        net_inflow = round(share_change * nav, 2) if nav else None

        result.append({
            "date": date_str,
            "share_change": share_change,
            "scale_change": scale_change,
            "net_inflow": net_inflow,
            "source": "tushare:etf_share_size",
        })

    return result


# ── 交易日历 ──

def is_trade_date(date: str) -> bool:
    """判断指定日期是否为 A 股交易日。

    Args:
        date: 日期，YYYYMMDD 格式
    """
    df = _api().trade_cal(exchange="SSE", start_date=date, end_date=date)
    if df is None or df.empty:
        return False
    return bool(df.iloc[0]["is_open"] == 1)


# ── 财务数据 ──

_FINANCE_API_MAP = {
    "income": "income",
    "balance_sheet": "balancesheet",
    "cashflow": "cashflow",
    "forecast": "forecast",
    "express": "express",
    "dividend": "dividend",
    "indicator": "fina_indicator",
    "audit": "fina_audit",
    "main_business": "fina_mainbz",
    "disclosure": "disclosure_date",
}


# ── 融资融券 ──

def get_margin(symbol: str, start_date: str, end_date: str) -> list[dict]:
    df = _api().margin_detail(ts_code=symbol, start_date=start_date, end_date=end_date)
    if df is None or df.empty:
        return []
    records = [
        {
            "date": _norm_date(row["trade_date"]),
            "rzye": row.get("rzye"),
            "rzmre": row.get("rzmre"),
            "rzche": row.get("rzche"),
            "rqye": row.get("rqye"),
            "rqmcl": row.get("rqmcl"),
            "rqchl": row.get("rqchl"),
            "rqyl": row.get("rqyl"),
        }
        for row in _clean_nan(df.to_dict("records"))
    ]
    records.sort(key=lambda r: r["date"])
    return records


# ── 财务数据 ──

def get_financial(symbol: str, report_type: str) -> list[dict]:
    """获取财务报表原始记录（**不在 adapter 做区间过滤**）。

    tushare 各接口对 start_date/end_date 的语义并不统一：income / balancesheet /
    cashflow / forecast / express 把它们当作**公告日期**，fina_indicator /
    fina_mainbz 当作**报告期**。把「统一按报告期过滤」的请求区间直接透传，
    会让公告日晚于区间右端的最新一期被上游静默剔除（如 2026 半年报
    ann_date=20260828，请求 end_date=20260630 时整期消失）。

    因此这里一律拉全量，报告期区间由 store 的 `period` 过滤承载
    （见 `data/store/finance.py::get_cached_reports`）。
    """
    api_func = getattr(_api(), _FINANCE_API_MAP[report_type])

    df = api_func(ts_code=symbol)
    if df is None or df.empty:
        return []

    # 上游会返回字段完全相同的重复行（实测 fina_indicator 有 44 期是两行、107 个字段
    # 零差异），先做整行去重。
    df = df.drop_duplicates()

    # income / balancesheet / cashflow 同一报告期会返回「更新前(update_flag=0)」和
    # 「更新后(1)」两行。按标记升序排列后每期只留最后一行，即更新后的版本；
    # 直接按 update_flag 过滤会丢掉大量只有旧标记的历史期（实测 000001.SZ
    # income 114 期会只剩 31 期）。
    if "update_flag" in df.columns and "end_date" in df.columns:
        df = df.sort_values("update_flag").drop_duplicates(subset="end_date", keep="last")

    if "ts_code" in df.columns:
        df = df.drop(columns=["ts_code"])

    records = _clean_nan(df.to_dict("records"))
    records.sort(key=lambda r: str(r.get("end_date") or ""))
    return records


# ── ETF 概况 ──

def get_etf_share_latest(symbol: str, start_date: str, end_date: str) -> dict | None:
    """取 etf_share_size 区间内最新一行（份额 / 规模 / 净值 / 收盘价）。

    该接口一行同时给出 total_share（万份）、total_size（万元）、nav（元/份）、
    close（元），且 `total_size = nav × total_share`（2026-11-27 实测 5 只 ETF
    逐位吻合），因此 AUM 不需要再拼 fund_nav + fund_share。
    """
    df = _api().etf_share_size(
        ts_code=symbol,
        start_date=start_date,
        end_date=end_date,
        fields="trade_date,ts_code,total_share,total_size,nav,close",
    )
    if df is None or df.empty:
        return None
    records = _clean_nan(df.to_dict("records"))
    for row in records:
        row["trade_date"] = _norm_date(row.get("trade_date"))
    records = [r for r in records if r.get("trade_date")]
    if not records:
        return None
    return max(records, key=lambda r: r["trade_date"])


def get_fund_meta(symbol: str) -> dict | None:
    """取单只基金的基础信息（名称 / 跟踪基准 / 管理费 / 托管费）。

    fund_basic 支持按 ts_code 精确查询（实测返回 1 行），不必拉全市场 2294 行。
    """
    df = _api().fund_basic(
        ts_code=symbol,
        fields="ts_code,name,management,benchmark,m_fee,c_fee,list_date,status",
    )
    if df is None or df.empty:
        return None
    return _clean_nan(df.to_dict("records"))[0]


# ── 期货 ──

def get_futures_basic(symbol: str) -> dict | None:
    """取期货合约 / 主力连续的基础信息。

    ⚠️ `multiplier` 实测恒为 `None`（DCE 3379 条合约全部如此），
    每手数量实际在 `per_unit`（生猪 16 吨/手），调用方不要用 multiplier。

    ⚠️ 主力连续（如 `LH.DCE`）与连续合约（`LHL.DCE`）在 fut_basic 里是空壳，
    `per_unit` / `trade_unit` / `quote_unit` 全为 None；此时按 `fut_code` 回查
    同品种的具体合约，取最近上市的那个补齐。
    """
    df = _api().fut_basic(ts_code=symbol)
    if df is None or df.empty:
        return None
    rec = _clean_nan(df.to_dict("records"))[0]
    if rec.get("per_unit") is not None:
        return rec

    fut_code = rec.get("fut_code")
    if not fut_code:
        return rec
    try:
        df2 = _api().fut_basic(fut_code=fut_code)
    except Exception:
        return rec
    if df2 is None or df2.empty:
        return rec
    concrete = [
        r
        for r in _clean_nan(df2.to_dict("records"))
        if r.get("per_unit") is not None and r.get("list_date")
    ]
    if not concrete:
        return rec
    latest = max(concrete, key=lambda r: str(r.get("list_date") or ""))
    rec["per_unit"] = latest.get("per_unit")
    rec["trade_unit"] = rec.get("trade_unit") or latest.get("trade_unit")
    rec["quote_unit"] = rec.get("quote_unit") or latest.get("quote_unit")
    return rec


def get_futures_daily(
    symbol: str, start_date: str, end_date: str
) -> list[FuturesBar]:
    """取期货日线。上游 `amount` 单位是万元，出口统一转成元并存 `amount_yuan`。"""
    df = _api().fut_daily(ts_code=symbol, start_date=start_date, end_date=end_date)
    if df is None or df.empty:
        return []
    bars: list[FuturesBar] = []
    for row in _clean_nan(df.to_dict("records")):
        amount_wan = row.get("amount")
        bars.append(
            FuturesBar(
                date=_norm_date(row["trade_date"]),
                open=row.get("open"),
                high=row.get("high"),
                low=row.get("low"),
                close=row.get("close"),
                settle=row.get("settle"),
                volume=row.get("vol"),
                amount_yuan=(
                    round(amount_wan * 1e4, 2) if amount_wan is not None else None
                ),
                open_interest=row.get("oi"),
                oi_chg=row.get("oi_chg"),
            )
        )
    bars.sort(key=lambda b: b.date)
    return bars


# ── 个股参考数据（价值陷阱判据）──

def get_pledge_stat(symbol: str) -> list[dict]:
    """股权质押统计（**全历史**，牧原实测 640 行；调用方按 end_date 取最新）。"""
    df = _api().pledge_stat(ts_code=symbol)
    if df is None or df.empty:
        return []
    records = _clean_nan(df.to_dict("records"))
    for row in records:
        row["end_date"] = _norm_date(row.get("end_date"))
    return records


def get_holder_trades(symbol: str, start_date: str, end_date: str) -> list[dict]:
    """股东增减持。

    ⚠️ **必须传区间**：不带 start/end 时上游只返回 200 行（实测 ann_date 横跨
    2014→2026-11，是截断的混合历史），「近 180 天」会漏掉最近记录。
    """
    df = _api().stk_holdertrade(
        ts_code=symbol, start_date=start_date, end_date=end_date
    )
    if df is None or df.empty:
        return []
    records = _clean_nan(df.to_dict("records"))
    for row in records:
        row["ann_date"] = _norm_date(row.get("ann_date"))
    return records


def get_repurchases(symbol: str) -> list[dict]:
    """股票回购记录（多条）。"""
    df = _api().repurchase(ts_code=symbol)
    if df is None or df.empty:
        return []
    records = _clean_nan(df.to_dict("records"))
    for row in records:
        row["ann_date"] = _norm_date(row.get("ann_date"))
        row["end_date"] = _norm_date(row.get("end_date"))
    return records


def get_holder_number(symbol: str) -> list[dict]:
    """股东人数（多期）。"""
    df = _api().stk_holdernumber(ts_code=symbol)
    if df is None or df.empty:
        return []
    records = _clean_nan(df.to_dict("records"))
    for row in records:
        row["end_date"] = _norm_date(row.get("end_date"))
    return records


# ── 指数成分权重 ──

def get_index_weight(
    index_code: str,
    *,
    trade_date: str | None = None,
    start_date: str | None = None,
    end_date: str | None = None,
) -> list[dict]:
    """指数成分权重（月度）。

    ⚠️ `trade_date` 必须是**实际交易日**：000300.SH 传 20261030 返回 300 条，
    传自然月末 20261031 返回 0 条。查不到时调用方应改走区间。
    """
    if trade_date:
        df = _api().index_weight(index_code=index_code, trade_date=trade_date)
    else:
        df = _api().index_weight(
            index_code=index_code, start_date=start_date, end_date=end_date
        )
    if df is None or df.empty:
        return []
    records = _clean_nan(df.to_dict("records"))
    for row in records:
        row["trade_date"] = _norm_date(row.get("trade_date"))
    return records


# ── 港股日线 ──

def get_hk_daily(
    symbol: str, start_date: str, end_date: str
) -> list[DailyBar]:
    """港股日线。

    ⚠️ 限频 **1 次/小时**，且与「无权限」同为 40203 错误码 —— 用错误文本区分，
    命中限频时抛 `RateLimitedError`，由 service 层转成 `hk_daily_rate_limited`。

    ⚠️ 单位与 A 股不同：`vol` 是**股**、`amount` 是**元**（A 股是手 / 千元）。
    港股无复权因子权限（`hk_adjfactor`），返回的是未复权价。
    """
    try:
        df = _api().hk_daily(
            ts_code=symbol, start_date=start_date, end_date=end_date
        )
    except Exception as e:
        if "频率超限" in str(e):
            raise RateLimitedError(str(e)) from e
        raise
    if df is None or df.empty:
        return []
    bars = [
        DailyBar(
            date=_norm_date(row["trade_date"]),
            open=row["open"],
            high=row["high"],
            low=row["low"],
            close=row["close"],
            pre_close=row.get("pre_close"),
            change=row.get("change"),
            pct_chg=row.get("pct_chg"),
            volume=row["vol"],
            amount=row.get("amount"),
        )
        for row in _clean_nan(df.to_dict("records"))
    ]
    bars.sort(key=lambda b: b.date)
    return bars
