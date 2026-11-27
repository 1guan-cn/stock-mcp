"""Service 层 — 多因子组合（估值 + 资金流 + 北向资金）。纯数据组合。"""

import logging
from concurrent.futures import ThreadPoolExecutor

from stock_service.data import factor as factor_data
from stock_service.data import listing as listing_data
from stock_service.data.adapters import tushare as ts
from stock_service.services._utils import n_days_ago_str, stale_days, today_str
from stock_service.models import AssetType, UnsupportedReason
from stock_service.models.factor import (
    CommodityPercentileData,
    EtfFundFlowData,
    EtfFundFlowItem,
    EtfProfile,
    FactorItem,
    FactorResponse,
    FundFlowData,
    HolderNumber,
    HolderTrade,
    MainForceFlowData,
    MainForceFlowItem,
    NorthboundData,
    PledgeInfo,
    Repurchase,
    StockExtras,
    ValuationData,
    ValuationPercentileItem,
)
from stock_service.services._utils import calc_percentile

logger = logging.getLogger(__name__)

_MAX_WORKERS = 8


def _build_fund_flow(symbol: str, asset_type: str) -> FundFlowData:
    """从 data 层获取资金流并组装。**始终返回对象**，取不到时带 unsupported_reason。

    仅 A 股个股有主力资金口径：ETF 做市商撮合不适用大单分类、指数无此口径，
    都是「不适用」而非「这次没给」，必须让消费者能区分。
    """
    if asset_type == AssetType.FUND:
        return FundFlowData(unsupported_reason=UnsupportedReason.ETF_NO_MAIN_FORCE_DATA)
    if asset_type != AssetType.STOCK:
        return FundFlowData(unsupported_reason=UnsupportedReason.INDEX_NOT_SUPPORTED)

    try:
        rows = factor_data.get_fund_flow(symbol)
    except Exception as e:
        logger.warning("_build_fund_flow(%s) failed: %s", symbol, e)
        return FundFlowData(unsupported_reason=UnsupportedReason.DATA_UNAVAILABLE)

    if not rows:
        return FundFlowData(unsupported_reason=UnsupportedReason.DATA_UNAVAILABLE)

    latest = rows[-1]
    recent_5d = rows[-5:]
    recent_5d_main = sum(r.get("main_force_net", 0) or 0 for r in recent_5d)
    data_date = latest.get("date")

    return FundFlowData(
        main_force_net=latest.get("main_force_net"),
        main_force_ratio=latest.get("main_force_ratio"),
        super_large_net=latest.get("super_large_net"),
        large_net=latest.get("large_net"),
        recent_5d_main_force=round(recent_5d_main, 2),
        data_as_of=data_date,
        stale_days=stale_days(data_date),
    )


def _build_northbound() -> NorthboundData | None:
    """从 data 层获取北向资金并组装。"""
    try:
        rows = factor_data.get_northbound()
        if not rows:
            return None

        latest = rows[-1]
        recent_5d = rows[-5:]
        net_5d = sum(r.get("north_net_buy", 0) or 0 for r in recent_5d)
        data_date = latest.get("date")

        return NorthboundData(
            north_net_buy=latest.get("north_net_buy"),
            north_net_buy_5d=round(net_5d, 2),
            data_as_of=data_date,
            stale_days=stale_days(data_date),
        )
    except Exception as e:
        logger.warning("_build_northbound failed: %s", e)
        return None


def _fill_stale(valuation: ValuationData) -> ValuationData:
    """估值块补 stale_days（data 层只负责给数据与 data_as_of）。"""
    if not valuation.data_as_of:
        return valuation
    return valuation.model_copy(update={"stale_days": stale_days(valuation.data_as_of)})


def _actual_as_of(*blocks) -> str | None:
    """顶层 as_of = 各因子块里最新的实际数据日期；全无数据时 None。"""
    dates = [b.data_as_of for b in blocks if b is not None and getattr(b, "data_as_of", None)]
    return max(dates) if dates else None


def get_factor(
    code: str,
    date: str | None = None,
) -> FactorItem:
    listing_data.ensure_data()
    requested = date or today_str()
    symbols = listing_data.resolve_symbols(code=code)
    if not symbols:
        return FactorItem(
            code=code, name="", asset_type=None,
            requested_date=requested,
            unsupported_reason=UnsupportedReason.SYMBOL_NOT_FOUND,
        )
    symbol, name, asset_type = symbols[0]
    asset = AssetType(asset_type)

    with ThreadPoolExecutor(max_workers=3) as executor:
        f_val = executor.submit(factor_data.get_valuation, symbol, asset)
        f_flow = executor.submit(_build_fund_flow, symbol, asset)
        f_north = executor.submit(_build_northbound)

        valuation = _fill_stale(f_val.result())
        fund_flow = f_flow.result()
        northbound = f_north.result()

    return FactorItem(
        code=symbol,
        name=name,
        asset_type=asset,
        as_of=_actual_as_of(valuation, fund_flow, northbound),
        requested_date=requested,
        valuation=valuation,
        fund_flow=fund_flow,
        northbound=northbound,
    )


# ── P0: ETF 申购赎回 ──

def get_etf_fund_flow(code: str, date: str | None = None) -> EtfFundFlowItem:
    """获取ETF申购赎回份额变动数据。"""
    listing_data.ensure_data()
    symbols = listing_data.resolve_symbols(code=code)
    if not symbols:
        return EtfFundFlowItem(symbol=code, name="", as_of=date or today_str())
    symbol, name, asset_type = symbols[0]
    asset = AssetType(asset_type)

    # 仅对基金（ETF）执行申购赎回逻辑；股票/指数直接返回空结果
    if asset != AssetType.FUND:
        return EtfFundFlowItem(
            symbol=symbol, name=name, as_of=date or today_str(),
            unsupported_reason=UnsupportedReason.NOT_ETF,
        )

    try:
        rows = factor_data.get_etf_fund_flow(symbol)
    except Exception as e:
        logger.warning("get_etf_fund_flow(%s) failed: %s", code, e)
        rows = []

    if not rows:
        return EtfFundFlowItem(symbol=symbol, name=name, as_of=date or today_str())

    if date:
        # 显式 date 语义：调用方在问"X 日当天怎么样"。当日无数据 → 返回 net_inflow=null + 溯源标注，
        # **不做日期替换**（silent rollback 是契约说谎，与 feedback_data_layer_no_proxy_fallback 冲突）。
        matched = [r for r in rows if r.get("date") == date]
        if not matched or matched[0].get("net_inflow") is None:
            last_avail = next(
                (r for r in reversed(rows) if r.get("net_inflow") is not None),
                None,
            )
            flow = EtfFundFlowData(
                net_inflow=None,
                share_change=None,
                scale_change=None,
                recent_5d_inflow=None,
                recent_5d_inflow_series=None,
                source=last_avail.get("source") if last_avail else None,
                data_as_of=last_avail["date"] if last_avail else None,
                stale_days=stale_days(last_avail["date"], date) if last_avail else None,
            )
            return EtfFundFlowItem(symbol=symbol, name=name, as_of=date, fund_flow=flow)
        latest = matched[0]
        idx = rows.index(latest)
        start_idx = max(0, idx - 4)
        recent_5d = rows[start_idx : idx + 1]
    else:
        # date=None 默认语义：调用方要"最新的"，取最近非 null 行是合法语义，不是 rollback。
        eligible = [r for r in rows if r.get("net_inflow") is not None]
        if not eligible:
            return EtfFundFlowItem(symbol=symbol, name=name, as_of=today_str())
        latest = eligible[-1]
        idx = rows.index(latest)
        start_idx = max(0, idx - 4)
        recent_5d = rows[start_idx : idx + 1]

    # 老字段 recent_5d_inflow（deprecated）：去掉 `or 0` silent fallback；任一日 null → 整体 null
    _inflow_vals = [r.get("net_inflow") for r in recent_5d]
    recent_5d_inflow = (
        round(sum(_inflow_vals), 2)
        if all(v is not None for v in _inflow_vals)
        else None
    )
    # 新字段 recent_5d_inflow_series：暴露每日 (date, net_inflow)，由消费者自决聚合
    recent_5d_inflow_series = [
        {"date": r["date"], "net_inflow": r.get("net_inflow")}
        for r in recent_5d
    ]

    data_date = latest["date"]
    flow = EtfFundFlowData(
        net_inflow=latest.get("net_inflow"),
        share_change=latest.get("share_change"),
        scale_change=latest.get("scale_change"),
        recent_5d_inflow=recent_5d_inflow,
        recent_5d_inflow_series=recent_5d_inflow_series,
        source=latest.get("source"),
        data_as_of=data_date,
        stale_days=stale_days(data_date, date),
    )
    return EtfFundFlowItem(symbol=symbol, name=name, as_of=data_date, fund_flow=flow)


# ── P1: 主力资金结构 ──

def get_etf_main_force_flow(code: str, date: str | None = None) -> MainForceFlowItem:
    """获取主力资金结构（大单/超大单净流入）。"""
    listing_data.ensure_data()
    symbols = listing_data.resolve_symbols(code=code)
    if not symbols:
        return MainForceFlowItem(symbol=code, name="", as_of=date or today_str())
    symbol, name, asset_type = symbols[0]
    asset = AssetType(asset_type)

    # 指数无主力资金数据
    if asset == AssetType.INDEX:
        return MainForceFlowItem(
            symbol=symbol, name=name, as_of=date or today_str(),
            unsupported_reason=UnsupportedReason.INDEX_NOT_SUPPORTED,
        )

    # ETF 的"主力资金"在 A 股市场无干净数据源（做市商撮合不适用大单分类）
    if asset == AssetType.FUND:
        return MainForceFlowItem(
            symbol=symbol, name=name, as_of=date or today_str(),
            unsupported_reason=UnsupportedReason.ETF_NO_MAIN_FORCE_DATA,
        )

    try:
        rows = factor_data.get_fund_flow(symbol)
    except Exception as e:
        logger.warning("get_etf_main_force_flow(%s) failed: %s", code, e)
        rows = []

    if not rows:
        return MainForceFlowItem(symbol=symbol, name=name, as_of=date or today_str())

    if date:
        # 取 <= date 的最近一条记录；若不存在则返回 main_force=None 且 as_of=date
        eligible = [r for r in rows if r.get("date") and r["date"] <= date]
        if not eligible:
            return MainForceFlowItem(symbol=symbol, name=name, as_of=date, main_force=None)
        latest = max(eligible, key=lambda r: r["date"])
    else:
        latest = rows[-1]

    data_date = latest["date"]
    flow = MainForceFlowData(
        large_order_net=latest.get("large_net"),
        super_large_net=latest.get("super_large_net"),
        main_force_net=latest.get("main_force_net"),
        main_force_ratio=latest.get("main_force_ratio"),
        data_as_of=data_date,
        stale_days=stale_days(data_date, date),
    )
    return MainForceFlowItem(symbol=symbol, name=name, as_of=data_date, main_force=flow)


# ── P2: 指数估值分位 ──

def get_index_valuation_percentile(code: str) -> ValuationPercentileItem:
    """获取指数/ETF的PE/PB在3年历史中的百分位。"""
    listing_data.ensure_data()
    symbols = listing_data.resolve_symbols(code=code)
    if not symbols:
        return ValuationPercentileItem(
            symbol=code, name="", asset_type=AssetType.INDEX,
            unsupported_reason=UnsupportedReason.SYMBOL_NOT_FOUND,
        )
    symbol, name, asset_type_str = symbols[0]
    asset = AssetType(asset_type_str)

    index_symbol = symbol
    if asset == AssetType.FUND:
        index_symbol = factor_data.get_index_for_etf(symbol)
        if not index_symbol:
            return ValuationPercentileItem(
                symbol=symbol, name=name, asset_type=asset,
                unsupported_reason=UnsupportedReason.INDEX_NOT_IN_REGISTRY,
            )

    try:
        rows = factor_data.get_index_valuation_history(index_symbol)
    except Exception as e:
        logger.warning("get_index_valuation_percentile(%s) failed: %s", code, e)
        rows = []

    if not rows:
        return ValuationPercentileItem(
            symbol=symbol, name=name, asset_type=asset,
            unsupported_reason=UnsupportedReason.INDEX_DATA_UNAVAILABLE,
        )

    latest = rows[-1]
    pe_ttm = latest.get("pe_ttm")
    pb = latest.get("pb")
    as_of = latest.get("date")

    pe_ttms = [r["pe_ttm"] for r in rows if r.get("pe_ttm") and r["pe_ttm"] > 0]
    pe_pct = calc_percentile(pe_ttms, pe_ttm) if len(pe_ttms) >= 2 and pe_ttm and pe_ttm > 0 else None

    pbs = [r["pb"] for r in rows if r.get("pb") and r["pb"] > 0]
    pb_pct = calc_percentile(pbs, pb) if len(pbs) >= 2 and pb and pb > 0 else None

    return ValuationPercentileItem(
        symbol=symbol,
        name=name,
        asset_type=asset,
        pe_ttm=round(pe_ttm, 2) if pe_ttm else None,
        pe_percentile_3y=pe_pct,
        pb=round(pb, 2) if pb else None,
        pb_percentile_3y=pb_pct,
        as_of=as_of,
    )


# ── P3: 商品价格分位 ──

def get_commodity_price_percentile(
    commodity_code: str, date: str | None = None
) -> CommodityPercentileData:
    """获取商品（黄金/铜/原油等）价格在历史区间中的百分位。"""
    try:
        rows = factor_data.get_commodity_price(commodity_code)
    except Exception as e:
        logger.warning("get_commodity_price_percentile(%s) failed: %s", commodity_code, e)
        rows = []

    if not rows:
        return CommodityPercentileData(commodity_code=commodity_code.upper())

    if date:
        rows = [r for r in rows if r["date"] <= date]
    if not rows:
        return CommodityPercentileData(commodity_code=commodity_code.upper())

    latest = rows[-1]
    current_price = latest["price"]
    as_of = latest["date"]

    def _pct(n_rows: int) -> float | None:
        period = rows[-n_rows:] if len(rows) >= n_rows else rows
        prices = [r["price"] for r in period]
        if len(prices) < 2:
            return None
        return calc_percentile(prices, current_price)

    return CommodityPercentileData(
        commodity_code=commodity_code.upper(),
        current_price=round(current_price, 4),
        percentile_52w=_pct(260),   # 52周 ≈ 260 交易日
        percentile_1y=_pct(252),    # 1年 ≈ 252 交易日
        percentile_3y=_pct(756),    # 3年 ≈ 756 交易日
        as_of=as_of,
    )


def get_factor_batch(
    codes: list[str],
    date: str | None = None,
) -> FactorResponse:
    listing_data.ensure_data()

    requested = date or today_str()
    northbound = _build_northbound()

    def _build_item(symbol: str, name: str, asset_type_str: str) -> FactorItem:
        asset = AssetType(asset_type_str)
        valuation = _fill_stale(factor_data.get_valuation(symbol, asset))
        fund_flow = _build_fund_flow(symbol, asset)
        return FactorItem(
            code=symbol,
            name=name,
            asset_type=asset,
            as_of=_actual_as_of(valuation, fund_flow, northbound),
            requested_date=requested,
            valuation=valuation,
            fund_flow=fund_flow,
            northbound=northbound,
        )

    # 每个请求的 code 至少产出一条 item：解析不到时给占位项（symbol_not_found），
    # 不静默丢弃 —— 否则消费者不主动数 total 就发现不了少拿了标的。
    flat: list[tuple[tuple[str, str, str] | None, str]] = []
    for code in codes:
        resolved = listing_data.resolve_symbols(code=code)
        if resolved:
            flat.extend((r, code) for r in resolved)
        else:
            flat.append((None, code))  # 占位，保留原始 code 供报错

    def _build_one(task: tuple[str, str, str] | None, code: str) -> FactorItem:
        if task is None:
            return FactorItem(
                code=code, name="", asset_type=None, requested_date=requested,
                unsupported_reason=UnsupportedReason.SYMBOL_NOT_FOUND,
            )
        symbol, name, asset_type_str = task
        return _build_item(symbol, name, asset_type_str)

    with ThreadPoolExecutor(max_workers=_MAX_WORKERS) as executor:
        futures = [executor.submit(_build_one, t, c) for t, c in flat]
        items = [f.result() for f in futures]

    return FactorResponse(total=len(items), items=items)


# ── P3: ETF 概况 ──

def get_etf_profile(code: str) -> EtfProfile:
    """获取 ETF 概况：规模（AUM）/ 净值 / 份额 / 溢价 / 跟踪基准 / 费率。

    数据同源于 etf_share_size（与 etf_fund_flow 一致），AUM = total_size / 1e4。
    close 与 nav 取自同一行，避免跨日拼溢价。
    """
    listing_data.ensure_data()
    symbols = listing_data.resolve_symbols(code=code)
    if not symbols:
        return EtfProfile(
            code=code, name="", as_of=today_str(),
            unsupported_reason=UnsupportedReason.ETF_NOT_FOUND,
        )
    symbol, name, asset_type = symbols[0]
    if AssetType(asset_type) != AssetType.FUND:
        return EtfProfile(
            code=symbol, name=name, as_of=today_str(),
            unsupported_reason=UnsupportedReason.NOT_ETF,
        )

    try:
        share = ts.get_etf_share_latest(symbol, n_days_ago_str(10), today_str())
    except Exception as e:
        logger.warning("get_etf_profile(%s) share failed: %s", code, e)
        share = None
    try:
        meta = ts.get_fund_meta(symbol)
    except Exception as e:
        logger.warning("get_etf_profile(%s) meta failed: %s", code, e)
        meta = None

    meta = meta or {}
    display_name = meta.get("name") or name

    if share is None:
        # 新发 ETF 可能 fund_basic 有记录但 etf_share_size 无数据 → 显式给原因，不返回 0
        return EtfProfile(
            code=symbol,
            name=display_name,
            as_of=today_str(),
            benchmark=meta.get("benchmark"),
            m_fee_pct=meta.get("m_fee"),
            c_fee_pct=meta.get("c_fee"),
            unsupported_reason=UnsupportedReason.ETF_SHARE_UNAVAILABLE,
        )

    nav = share.get("nav")
    close = share.get("close")
    total_size = share.get("total_size")
    trade_date = share["trade_date"]
    premium_pct = round((close / nav - 1) * 100, 4) if nav and close else None

    return EtfProfile(
        code=symbol,
        name=display_name,
        as_of=trade_date,
        stale_days=stale_days(trade_date),
        nav=nav,
        trade_date=trade_date,
        shares_wan=share.get("total_share"),
        aum_yi=round(total_size / 1e4, 4) if total_size is not None else None,
        close=close,
        premium_pct=premium_pct,
        benchmark=meta.get("benchmark"),
        m_fee_pct=meta.get("m_fee"),
        c_fee_pct=meta.get("c_fee"),
    )


# ── P4: 个股风险补充 ──

_EXTRAS_HOLDER_TRADE_DAYS = 180
_EXTRAS_REPURCHASE_LIMIT = 3
_EXTRAS_HOLDER_NUMBER_LIMIT = 2


def get_stock_extras(code: str) -> StockExtras:
    """获取个股风险补充：质押 / 增减持 / 回购 / 股东人数。

    四个子项**独立失败**：任一接口报错只记入 `partial_failures`，其余照常返回。
    `share_float` 未接入 —— 实测该接口不提供未来解禁（全市场未来 0 行）。
    """
    listing_data.ensure_data()
    symbols = listing_data.resolve_symbols(code=code)
    if not symbols:
        return StockExtras(
            code=code, as_of=today_str(),
            unsupported_reason=UnsupportedReason.SYMBOL_NOT_FOUND,
        )
    symbol, _name, asset_type = symbols[0]
    if AssetType(asset_type) != AssetType.STOCK:
        return StockExtras(
            code=symbol, as_of=today_str(),
            unsupported_reason=UnsupportedReason.ASSET_TYPE_NOT_SUPPORTED,
        )

    partial: list[str] = []

    pledge = None
    try:
        rows = ts.get_pledge_stat(symbol)
        if rows:
            latest = max(rows, key=lambda r: str(r.get("end_date") or ""))
            pledge = PledgeInfo(
                end_date=latest["end_date"],
                pledge_ratio=latest.get("pledge_ratio"),
                pledge_count=latest.get("pledge_count"),
                unrest_pledge=latest.get("unrest_pledge"),
                rest_pledge=latest.get("rest_pledge"),
                total_share=latest.get("total_share"),
            )
    except Exception as e:
        logger.warning("get_stock_extras(%s) pledge failed: %s", code, e)
        partial.append(f"pledge: {type(e).__name__}")

    holder_trades: list[HolderTrade] = []
    try:
        rows = ts.get_holder_trades(
            symbol, n_days_ago_str(_EXTRAS_HOLDER_TRADE_DAYS), today_str()
        )
        holder_trades = [
            HolderTrade(
                ann_date=r["ann_date"],
                holder_name=r.get("holder_name"),
                holder_type=r.get("holder_type"),
                in_de=r.get("in_de"),
                change_vol=r.get("change_vol"),
                change_ratio=r.get("change_ratio"),
                avg_price=r.get("avg_price"),
            )
            for r in rows
            if r.get("ann_date")
        ]
        holder_trades.sort(key=lambda x: x.ann_date, reverse=True)
    except Exception as e:
        logger.warning("get_stock_extras(%s) holder_trades failed: %s", code, e)
        partial.append(f"holder_trades: {type(e).__name__}")

    repurchases: list[Repurchase] = []
    try:
        rows = sorted(
            ts.get_repurchases(symbol),
            key=lambda r: str(r.get("ann_date") or ""),
            reverse=True,
        )
        repurchases = [
            Repurchase(
                ann_date=r["ann_date"],
                end_date=r.get("end_date"),
                proc=r.get("proc"),
                vol=r.get("vol"),
                amount=r.get("amount"),
                high_limit=r.get("high_limit"),
                low_limit=r.get("low_limit"),
            )
            for r in rows[:_EXTRAS_REPURCHASE_LIMIT]
            if r.get("ann_date")
        ]
    except Exception as e:
        logger.warning("get_stock_extras(%s) repurchase failed: %s", code, e)
        partial.append(f"repurchase: {type(e).__name__}")

    holder_number: list[HolderNumber] = []
    try:
        rows = sorted(
            ts.get_holder_number(symbol),
            key=lambda r: str(r.get("end_date") or ""),
            reverse=True,
        )
        holder_number = [
            HolderNumber(end_date=r["end_date"], holder_num=r.get("holder_num"))
            for r in rows[:_EXTRAS_HOLDER_NUMBER_LIMIT]
            if r.get("end_date")
        ]
    except Exception as e:
        logger.warning("get_stock_extras(%s) holder_number failed: %s", code, e)
        partial.append(f"holder_number: {type(e).__name__}")

    dates = [
        d
        for d in (
            pledge.end_date if pledge else None,
            holder_trades[0].ann_date if holder_trades else None,
            repurchases[0].ann_date if repurchases else None,
            holder_number[0].end_date if holder_number else None,
        )
        if d
    ]
    as_of = max(dates) if dates else today_str()

    return StockExtras(
        code=symbol,
        as_of=as_of,
        stale_days=stale_days(as_of),
        pledge=pledge,
        holder_trades=holder_trades,
        repurchases=repurchases,
        holder_number=holder_number,
        partial_failures=partial,
    )
