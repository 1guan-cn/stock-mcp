from enum import StrEnum


class AssetType(StrEnum):
    STOCK = "stock"
    FUND = "fund"
    INDEX = "index"
    HK = "hk"
    US = "us"
    GLOBAL_INDEX = "global_index"


class AdjustType(StrEnum):
    QFQ = "qfq"
    HFQ = "hfq"
    NONE = "none"


class DetailLevel(StrEnum):
    SIMPLE = "simple"
    ALL = "all"


class DataType(StrEnum):
    STOCK_DAILY = "stock_daily"
    FUND_DAILY = "fund_daily"
    INDEX_DAILY = "index_daily"
    ADJ_FACTOR = "adj_factor"
    INDEX_VALUATION = "index_valuation"
    FUND_FLOW = "fund_flow"
    NORTHBOUND = "northbound"
    ETF_SUBSCRIPTION = "etf_subscription"
    MARGIN = "margin"
    FUTURES_DAILY = "futures_daily"


class UnsupportedReason(StrEnum):
    NOT_ETF = "not_etf"
    INDEX_NOT_SUPPORTED = "index_not_supported"
    ETF_NO_MAIN_FORCE_DATA = "etf_no_main_force_data"
    SYMBOL_NOT_FOUND = "symbol_not_found"
    INDEX_NOT_IN_REGISTRY = "index_not_in_registry"
    INDEX_DATA_UNAVAILABLE = "index_data_unavailable"
    DATA_UNAVAILABLE = "data_unavailable"  # 该标的适用此口径，但请求区间内没有数据
    ASSET_TYPE_NOT_SUPPORTED = "asset_type_not_supported"  # 该资产类型不支持此口径（如港股无日线）
    # 2026-11-27 能力扩展新增
    ETF_NOT_FOUND = "etf_not_found"                          # 代码解析不到任何 ETF
    FUTURES_SYMBOL_NOT_FOUND = "futures_symbol_not_found"    # 期货合约代码解析不到
    ETF_SHARE_UNAVAILABLE = "etf_share_unavailable"          # ETF 有基础信息但 etf_share_size 无记录
    INDEX_WEIGHT_UNAVAILABLE = "index_weight_unavailable"    # index_weight 按交易日与区间都查不到
    API_NOT_AUTHORIZED = "api_not_authorized"                # tushare_query 的 api_name 不在白名单
    UPSTREAM_TIMEOUT = "upstream_timeout"                    # 上游超时
    UPSTREAM_RATE_LIMITED = "upstream_rate_limited"          # 上游限频（非 hk_daily 专用场景）
    HK_DAILY_RATE_LIMITED = "hk_daily_rate_limited"          # hk_daily 命中限频


class FinanceReportType(StrEnum):
    INCOME = "income"
    BALANCE_SHEET = "balance_sheet"
    CASHFLOW = "cashflow"
    FORECAST = "forecast"
    EXPRESS = "express"
    DIVIDEND = "dividend"
    INDICATOR = "indicator"
    AUDIT = "audit"
    MAIN_BUSINESS = "main_business"
    DISCLOSURE = "disclosure"
