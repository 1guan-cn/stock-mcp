from pydantic import BaseModel

from stock_service.models import AssetType, UnsupportedReason


class ValuationData(BaseModel):
    pe_ttm: float | None = None
    pb: float | None = None
    # 自算 TTM 股息率（%）= 近 365 天已实施派息之和 / 序列末日收盘价。
    # 不用 daily_basic.dv_ttm：它对半年派息标的是按除息事件阶梯式累加，两次除息
    # 之间会系统性低估约一半（实测中国移动 600941：2.26% vs 真实约 4.8%）。
    dividend_yield: float | None = None
    dividend_per_share_ttm: float | None = None  # 近 365 天已实施派息每股合计（税前，元），供核对
    data_as_of: str | None = None          # 估值数据实际日期（YYYYMMDD），取自序列末日
    stale_days: int | None = None          # 自然日差：今天 - data_as_of
    # 该块**始终存在**：取不到值时显式给原因，而不是让字段从返回体里消失
    unsupported_reason: UnsupportedReason | None = None


class FundFlowData(BaseModel):
    main_force_net: float | None = None
    main_force_ratio: float | None = None
    super_large_net: float | None = None
    large_net: float | None = None
    recent_5d_main_force: float | None = None
    data_as_of: str | None = None          # 数据真实日期（YYYYMMDD），可能早于顶层 as_of
    stale_days: int | None = None          # 自然日差：今天 - data_as_of；>1 视为陈旧
    # 该块**始终存在**：ETF/指数本就没有这个口径、或个股上游无数据时显式给原因
    unsupported_reason: UnsupportedReason | None = None


class NorthboundData(BaseModel):
    north_net_buy: float | None = None
    north_net_buy_5d: float | None = None
    data_as_of: str | None = None
    stale_days: int | None = None


class FactorItem(BaseModel):
    code: str
    name: str
    asset_type: AssetType | None = None    # 标的解析不到时为 None
    # 顶层 as_of = **实际数据日期**（估值/资金流/北向里最新的 data_as_of），
    # 全库统一语义；调用意图日期看 requested_date。
    as_of: str | None = None
    requested_date: str | None = None      # 调用方意图日期（入参 date 或今天），非数据日期
    valuation: ValuationData | None = None
    fund_flow: FundFlowData | None = None
    northbound: NorthboundData | None = None
    # 仅在**标的本身解析不到**时填（symbol_not_found）；各因子块缺失的原因在块内
    unsupported_reason: UnsupportedReason | None = None


class FactorResponse(BaseModel):
    total: int
    items: list[FactorItem]


# ── F 因子：ETF 申购赎回 ──

class EtfFundFlowData(BaseModel):
    net_subscription: float | None = None   # 净申购额（万元），数据源不支持时为 None
    net_redemption: float | None = None     # 净赎回额（万元），数据源不支持时为 None
    net_inflow: float | None = None         # 净流入估算（万元）≈ share_change × nav
    share_change: float | None = None       # 份额变动（万份）
    scale_change: float | None = None       # 规模变动（亿元）
    # [DEPRECATED] 近5日累计净流入（万元）。任一日 net_inflow=null → 整体 null（已修去原 `or 0` silent fallback）。
    # 标量丢失「哪些日缺失」信息，预聚合数对 LLM 消费者会误导；新接入请用 recent_5d_inflow_series 自行聚合。
    recent_5d_inflow: float | None = None
    # 近5日序列 [{"date": YYYYMMDD, "net_inflow": 万元 or null}]。消费者自决聚合策略（sum/avg/count valid days）。
    recent_5d_inflow_series: list[dict] | None = None
    source: str | None = None              # 数据口径来源
    data_as_of: str | None = None          # 数据真实日期（YYYYMMDD）
    stale_days: int | None = None          # 自然日差：今天 - data_as_of


class EtfFundFlowItem(BaseModel):
    symbol: str
    name: str
    as_of: str
    fund_flow: EtfFundFlowData | None = None
    unsupported_reason: UnsupportedReason | None = None  # 不支持时说明原因


# ── I 因子：主力资金结构 ──

class MainForceFlowData(BaseModel):
    large_order_net: float | None = None    # 大单净流入（万元）
    super_large_net: float | None = None    # 超大单净流入（万元）
    main_force_net: float | None = None     # 主力净流入（大单+超大单）（万元）
    main_force_ratio: float | None = None   # 主力净流入占成交额比例
    data_as_of: str | None = None           # 数据真实日期（YYYYMMDD）
    stale_days: int | None = None           # 自然日差：今天 - data_as_of


class MainForceFlowItem(BaseModel):
    symbol: str
    name: str
    as_of: str
    main_force: MainForceFlowData | None = None
    unsupported_reason: UnsupportedReason | None = None  # 不支持时说明原因


# ── V 因子：指数估值分位 ──

class ValuationPercentileItem(BaseModel):
    symbol: str
    name: str
    asset_type: AssetType
    pe_ttm: float | None = None
    pe_percentile_3y: float | None = None
    pb: float | None = None
    pb_percentile_3y: float | None = None
    dividend_yield: float | None = None
    as_of: str | None = None
    unsupported_reason: UnsupportedReason | None = None  # 数据缺失原因（symbol_not_found / index_not_in_registry / index_data_unavailable）


# ── V 因子：商品价格分位 ──

class CommodityPercentileData(BaseModel):
    commodity_code: str
    current_price: float | None = None
    percentile_52w: float | None = None     # 近52周价格分位
    percentile_1y: float | None = None      # 近1年价格分位
    percentile_3y: float | None = None      # 近3年价格分位
    as_of: str | None = None


# ── ETF 概况 ──

class EtfProfile(BaseModel):
    code: str
    name: str
    # as_of = 数据实际日期（etf_share_size.trade_date）；取不到数据时 = 今天，表示调用意图
    as_of: str
    stale_days: int | None = None
    nav: float | None = None            # 单位净值，元/份（etf_share_size.nav）
    trade_date: str | None = None       # 数据实际日期
    shares_wan: float | None = None     # 总份额（万份，etf_share_size.total_share）
    aum_yi: float | None = None         # 规模（亿元）= total_size / 1e4
    close: float | None = None          # 同 trade_date 收盘价
    premium_pct: float | None = None    # (close / nav - 1) * 100，close 与 nav 必须同一行
    benchmark: str | None = None        # 跟踪基准（fund_basic.benchmark）
    m_fee_pct: float | None = None      # 管理费，%
    c_fee_pct: float | None = None      # 托管费，%
    unsupported_reason: UnsupportedReason | None = None


# ── 个股风险补充（价值陷阱判据）──

class PledgeInfo(BaseModel):
    end_date: str
    pledge_ratio: float | None = None    # 质押比例（百分数，0.13 = 0.13%）
    pledge_count: float | None = None
    unrest_pledge: float | None = None   # 无限售质押（万股）
    rest_pledge: float | None = None     # 有限售质押（万股）
    total_share: float | None = None     # 总股本（万股）


class HolderTrade(BaseModel):
    ann_date: str
    holder_name: str | None = None
    holder_type: str | None = None       # G 高管 / P 个人 / C 公司
    in_de: str | None = None             # IN 增持 / DE 减持
    change_vol: float | None = None
    change_ratio: float | None = None
    avg_price: float | None = None


class Repurchase(BaseModel):
    ann_date: str
    end_date: str | None = None
    proc: str | None = None              # 实施进度
    vol: float | None = None
    amount: float | None = None
    high_limit: float | None = None
    low_limit: float | None = None


class HolderNumber(BaseModel):
    end_date: str
    holder_num: float | None = None


class StockExtras(BaseModel):
    code: str
    as_of: str
    stale_days: int | None = None
    pledge: PledgeInfo | None = None            # 最新 end_date 那一行
    holder_trades: list[HolderTrade] = []       # 近 180 天，按 ann_date 降序
    repurchases: list[Repurchase] = []          # 最近 3 条
    holder_number: list[HolderNumber] = []      # 最近 2 期（供算环比）
    # 四个子项独立失败：哪个挂了记在这里，其余照常返回
    partial_failures: list[str] = []
    unsupported_reason: UnsupportedReason | None = None
