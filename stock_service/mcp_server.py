import json

from mcp.server.fastmcp import FastMCP
from mcp.server.transport_security import TransportSecuritySettings

from stock_service.database import init_pool
from stock_service.models import AdjustType, DetailLevel, FinanceReportType
from stock_service.data.adapters.tushare import is_trade_date
from stock_service.services import factor as factor_service
from stock_service.services import finance as finance_service
from stock_service.services import listing as listing_service
from stock_service.services import margin as margin_service
from stock_service.services import query as query_service
from stock_service.services import quote as quote_service

mcp = FastMCP(
    "stock-service",
    streamable_http_path="/",
    stateless_http=True,
    transport_security=TransportSecuritySettings(
        enable_dns_rebinding_protection=True,
        allowed_hosts=["127.0.0.1:*", "localhost:*", "[::1]:*", "1guan.cn", "www.1guan.cn"],
        allowed_origins=["http://127.0.0.1:*", "http://localhost:*", "http://[::1]:*", "https://1guan.cn", "https://www.1guan.cn"],
    ),
)


def _to_json(data, *, exclude_none: bool = True) -> str:
    if isinstance(data, list):
        return json.dumps([d.model_dump(mode="json", exclude_none=exclude_none) for d in data], ensure_ascii=False)
    return json.dumps(data.model_dump(mode="json", exclude_none=exclude_none), ensure_ascii=False)


@mcp.tool()
def get_daily_quote(
    code: str,
    start_date: str,
    end_date: str,
    adjust: str = "qfq",
    detail: str = "simple",
) -> str:
    """[tushare] 查询股票/基金/指数日线行情数据。

    **覆盖范围**：A 股个股 / ETF 基金 / A 股指数 / **港股**。美股、全球指数不支持日线
    （只有 get_realtime_quote 支持）。

    **港股特殊说明**：
    - 数据源 `hk_daily`，**限频 1 次/小时**，第二次调用返回 `hk_daily_rate_limited`
    - **不复权**（`hk_adjfactor` 无权限），`adjust` 参数对港股无效，恒为 none
    - **单位与 A 股不同**：`volume` 是股、`amount` 是元（A 股 `volume` 手、`amount` 千元）

    **失败语义**：指定 `code` 时返回体里**至少有一条 item**，取不到数据不静默返回空数组，
    而是 item 内带 `unsupported_reason`：
    - `asset_type_not_supported`：该资产类型不支持日线（美股/全球指数）
    - `hk_daily_rate_limited`：港股日线命中 1 次/小时限频
    - `symbol_not_found`：代码解析不到
    - `data_unavailable`：标的适用，但请求区间内没有数据（区间内无交易日或上游无数据）
    `total` 反映返回的 item 数。

    Args:
        code: 证券代码（带交易所后缀），如 "000001.SZ"（平安银行）、"510300.SH"（沪深300ETF）、"000001.SH"（上证指数）、"399001.SZ"（深证成指）、"399006.SZ"（创业板指）
        start_date: 开始日期，YYYYMMDD 格式，如 "20240101"
        end_date: 结束日期，YYYYMMDD 格式，如 "20240131"
        adjust: 复权类型 - "qfq"(前复权，默认)、"hfq"(后复权)、"none"(不复权)。指数数据不受复权影响。
        detail: 详情级别 - "simple"(基础字段，默认)、"all"(全部字段)
    """
    result = quote_service.get_daily(
        start_date,
        end_date,
        AdjustType(adjust),
        DetailLevel(detail),
        code=code,
    )
    return _to_json(result)


@mcp.tool()
def search_stock(keyword: str) -> str:
    """[tushare] 搜索股票、基金或指数，按名称或代码模糊匹配。

    Args:
        keyword: 搜索关键词，如 "平安"、"银行"、"000001"、"沪深300"、"上证"、"创业板"
    """
    items = listing_service.search(keyword)
    return _to_json(items)


@mcp.tool()
def list_stocks(
    market: str | None = None,
    industry: str | None = None,
    area: str | None = None,
    keyword: str | None = None,
) -> str:
    """[tushare] 按条件筛选股票列表。所有参数均可选，不传则返回全部。

    Args:
        market: 市场类别，可选值："主板"、"创业板"、"科创板"、"CDR"、"北交所"
        industry: 所属行业，如 "银行"、"医药生物"、"电子"
        area: 地域，如 "深圳"、"北京"、"上海"
        keyword: 关键词搜索（名称或代码）
    """
    items = listing_service.get_stock_list(
        market=market, industry=industry, area=area, keyword=keyword
    )
    return _to_json(items)


@mcp.tool()
def list_funds(
    fund_type: str | None = None,
    management: str | None = None,
    keyword: str | None = None,
) -> str:
    """[tushare] 按条件筛选基金/ETF列表。所有参数均可选，不传则返回全部。

    Args:
        fund_type: 基金类型，如 "ETF"、"LOF"
        management: 管理人/基金公司名称
        keyword: 关键词搜索（名称或代码）
    """
    items = listing_service.get_fund_list(
        fund_type=fund_type, management=management, keyword=keyword
    )
    return _to_json(items)


@mcp.tool()
def list_indexes(
    keyword: str | None = None,
) -> str:
    """[tushare] 按条件筛选指数列表。参数可选，不传则返回全部。

    Args:
        keyword: 关键词搜索（名称或代码），如 "上证"、"沪深300"、"000001.SH"
    """
    items = listing_service.get_index_list(keyword=keyword)
    return _to_json(items)


@mcp.tool()
def get_financial(
    code: str,
    report_type: str,
    start_period: str,
    end_period: str,
) -> str:
    """[tushare] 查询上市公司财务报表数据。

    Args:
        code: 股票代码（带交易所后缀），如 "000001.SZ"（平安银行）
        report_type: 报表类型 - "income"(利润表)、"balance_sheet"(资产负债表)、"cashflow"(现金流量表)、"indicator"(财务指标)、"forecast"(业绩预告)、"express"(业绩快报)、"dividend"(分红送股)、"audit"(审计意见)、"main_business"(主营业务构成)、"disclosure"(财报披露计划)
        start_period: 起始**报告期**（不是公告日期），YYYYMMDD 格式，如 "20230101"
        end_period: 截止**报告期**（不是公告日期），YYYYMMDD 格式，如 "20231231"

    注意：区间按报告期过滤，与公告日期无关，因此报告期在区间内的最新一期
    即使公告日晚于 `end_period` 也会返回。
    """
    result = finance_service.get_financial(
        code,
        FinanceReportType(report_type),
        start_period,
        end_period,
    )
    return _to_json(result, exclude_none=False)


@mcp.tool()
def get_technical(
    code: str,
    period: int = 60,
) -> str:
    """[tushare] 查询股票/基金/指数的技术指标（均线、量能、涨跌幅、高低点等）。

    返回 MA5/MA10/MA20/MA60、MA20偏离度、均线状态(bullish/bearish/tangled)、
    5日/20日量比、5日/20日涨跌幅、区间高低点及百分位、从高点回撤幅度、连续下跌天数。

    顶层 `as_of` 字段暴露序列最末日（YYYYMMDD），与 `index_valuation_percentile.as_of` 对齐，
    供 consumer 检测 stale；`stale_days` 是 as_of 与调用日的自然日差，明显大于 0
    （如 > 3）说明该标的数据陈旧/缺失，技术面不可判。

    **失败语义**：恒返回一条 item，取不到数据时 `technical` 为 null 且 item 内带
    `unsupported_reason`（`asset_type_not_supported` 港股/美股/全球指数无日线 /
    `symbol_not_found` / `data_unavailable`），不再靠「total 变小」表达失败。
    日线只覆盖 A 股/ETF/指数。

    Args:
        code: 证券代码（带交易所后缀），如 "000001.SZ"（平安银行）、"510300.SH"（沪深300ETF）、"000001.SH"（上证指数）
        period: 计算区间天数，默认 60
    """
    result = quote_service.get_technical(code=code, period=period)
    return _to_json(result)


@mcp.tool()
def get_technical_batch(
    codes: list[str],
    period: int = 60,
) -> str:
    """[tushare] 批量查询多个股票/基金/指数的技术指标。

    一次性获取多个标的的 MA、量能、涨跌幅、高低点等技术指标，减少多次调用开销。
    每个 item 顶层 `as_of` 字段暴露序列最末日（YYYYMMDD）；`stale_days` 是 as_of 与
    调用日的自然日差，明显大于 0（如 > 3）说明数据陈旧/缺失。

    **失败语义**：每个请求的 code **至少返回一条 item**（`total` = 返回 item 数），
    解析不到或取不到数据的 item 带 `unsupported_reason`，不会静默少一条。

    Args:
        codes: 证券代码列表，如 ["000001.SH", "399001.SZ", "399006.SZ"]
        period: 计算区间天数，默认 60
    """
    result = quote_service.get_technical_batch(codes=codes, period=period)
    return _to_json(result)


@mcp.tool()
def get_percentile_batch(
    codes: list[str],
) -> str:
    """[tushare] 批量查询多个股票/基金/指数当前价格在历史区间中的百分位。

    一次性获取多个标的在 6个月/1年/2年/3年四个时间窗口的**价格**百分位（0-100），
    字段名 `price_percentile`（越低表示当前价格越接近历史低位）。使用前复权价格计算。
    股票还会额外返回 PE-TTM 百分位（`pe_ttm_percentile`）和 PB 百分位（`pb_percentile`），
    基金/指数不返回 —— 注意 **`price_percentile` 是价格分位，不能用来判断估值高低**。

    PE/PB 的当前值（`current_pe_ttm`/`current_pb`）取自序列末日 daily_basic，
    **不随窗口重算**，只有对应的百分位随窗口变化。

    每个 item 的 `as_of` 是序列最末日（YYYYMMDD），`stale_days` 是它与调用日的
    自然日差；`stale_days` 明显大于 0（如 > 3）说明该标的数据陈旧，分位不可用。

    **失败语义**：每个请求的 code **至少返回一条 item**（`total` = 返回 item 数），
    解析不到或取不到数据的 item 带 `unsupported_reason`，不会静默少一条。

    Args:
        codes: 证券代码列表，如 ["510300.SH", "510500.SH", "512010.SH"]
    """
    result = quote_service.get_percentile_batch(codes=codes)
    return _to_json(result)


@mcp.tool()
def get_percentile(
    code: str,
) -> str:
    """[tushare] 查询股票/基金/指数当前价格在历史区间中的百分位。

    返回最近 6 个月、1 年、2 年、3 年四个时间窗口的**价格**百分位（0-100），
    字段名 `price_percentile`，越低表示当前价格越接近历史低位。使用前复权价格计算。
    股票还会额外返回 PE-TTM 百分位（`pe_ttm_percentile`）和 PB 百分位（`pb_percentile`），
    基金/指数不返回 —— 注意 **`price_percentile` 是价格分位，不能用来判断估值高低**。
    两者可能给出相反结论（如长江电力曾出现价格分位 91 而 PE-TTM 分位 15）。

    PE/PB 的当前值（`current_pe_ttm`/`current_pb`）取自序列末日 daily_basic，
    **不随窗口重算**，只有对应的百分位随窗口变化。

    `as_of` 是序列最末日（YYYYMMDD），`stale_days` 是它与调用日的自然日差；
    `stale_days` 明显大于 0（如 > 3）说明该标的数据陈旧，分位不可用。

    **失败语义**：恒返回一条 item，取不到数据时 `percentiles` 为空且 item 内带
    `unsupported_reason`（`asset_type_not_supported` / `symbol_not_found` /
    `data_unavailable`）。日线只覆盖 A 股/ETF/指数。

    Args:
        code: 证券代码（带交易所后缀），如 "000001.SZ"（平安银行）、"510300.SH"（沪深300ETF）、"000001.SH"（上证指数）
    """
    result = quote_service.get_percentile(code=code)
    return _to_json(result)


@mcp.tool()
def get_percentile_history(
    code: str,
    window: str = "1y",
    freq: str = "weekly",
    periods: int = 8,
) -> str:
    """[tushare] 查询单只标的的历史分位序列（滚动窗口，用于「读数是否同侧」等隔期确认）。

    返回最近 `periods` 个采样点的价格 / PE-TTM / PB 分位（0-100），不是只有当前时点。
    每个采样点都是「该日往前 `window`」的滚动窗口分位：

    - `series[-1]` 恒为最新交易日，且与 `get_percentile(code)` 同窗口的值一致
      （共用同一分位算法；最新点的窗口基准日为调用日，与 `get_percentile` 完全对齐）。
    - `freq="weekly"`：以最新交易日为锚，**每 5 个交易日**取一个采样点
      （按该标的的日线序列计，停牌日不占位），因此 `series[-2]` 恰为
      5 个交易日前（不是自然周的「上周最后一个交易日」，避免周中调用时
      两点只差 1-3 个交易日）。
    - `freq="daily"`：每个交易日一个采样点，`periods` 即最近 N 个交易日。

    结果按日期升序。`window` 只接受 6m / 1y / 2y / 3y。

    **PE/PB 分位的数据源**：
    - 股票：日线自带的 daily_basic 字段（与 `get_percentile` 同源）
    - ETF / 指数：`index_dailybasic`（ETF 先经 `_registry` 映射到跟踪指数）。
      宽基 ETF/指数可拿到 3 年 PB 历史分位；主题指数套餐不支持、或 ETF 不在映射表时
      对应分位为 null，不报错（`price_percentile` 仍照给）。

    `as_of` 是 `series` 最末日（最新交易日），`stale_days` 是它与调用日的自然日差。

    **失败语义**：恒返回一个对象，取不到日线时 `series` 为空且带
    `unsupported_reason`（`asset_type_not_supported` 港股/美股/全球指数 /
    `symbol_not_found` / `data_unavailable`），不静默返回空数组。

    Args:
        code: 证券代码（带交易所后缀），如 "600366.SH"（宁波韵升）、"510300.SH"（沪深300ETF）
        window: 分位窗口 - "6m" / "1y"(默认) / "2y" / "3y"
        freq: 采样粒度 - "weekly"(默认，每 5 个交易日) / "daily"(每交易日)
        periods: 返回最近 N 个采样点，默认 8；需在 1..260 之间
    """
    result = quote_service.get_percentile_history(
        code, window=window, freq=freq, periods=periods,
    )
    return _to_json(result)


@mcp.tool()
def get_factor(
    code: str,
    date: str | None = None,
) -> str:
    """查询股票/基金/指数的多因子数据（估值V + 资金流F + 北向资金I）。

    数据源混合：估值与 A 股主力资金来自 Tushare，北向资金来自 AKShare。

    返回三类因子：
    - valuation: PE-TTM、PB、股息率（当前值，百分位请用 get_percentile）
    - fund_flow: 主力净流入（净额/占比）、超大单/大单净流入、近5日累计
    - northbound: 北向资金当日净买入、近5日累计

    **股息率口径**：`valuation.dividend_yield` 是**自算 TTM**（近 365 天已实施派息
    之和 ÷ 序列末日收盘价），并附 `dividend_per_share_ttm` 供核对。不用 tushare
    daily_basic 的 dv_ttm —— 它按除息事件阶梯式累加，半年派息标的在两次除息之间
    会系统性低估约一半（实测中国移动 600941：2.26% vs 真实约 4.8%）。

    **字段契约**：
    - `valuation` / `fund_flow` 块**始终存在**（不再出现「整块消失」）。取不到值时
      块内给 `unsupported_reason`：
        - `etf_no_main_force_data`（ETF 无大单分类口径）
        - `index_not_supported`（指数无此口径）
        - `not_etf` / `index_not_in_registry`（估值需映射到跟踪指数但不在映射表内）
        - `index_data_unavailable`（上游套餐不含该指数估值）
        - `data_unavailable`（标的口径适用，但上游这段时间没有数据）
    - 顶层 `unsupported_reason` 只表示**标的解析不到**（`symbol_not_found`）
    - `as_of` = **实际数据日期**（各因子块里最新的 data_as_of），全库统一语义；
      调用意图日期看 `requested_date`
    - 各块内 `data_as_of` 是该块自己的数据日期，`stale_days` 是它与调用日的自然
      日差（>1 通常意味着上游数据陈旧）

    估值百分位请用 get_percentile；指数/ETF 的 PE-PB 3 年分位请用
    index_valuation_percentile。

    Args:
        code: 证券代码（带交易所后缀），如 "510300.SH"（沪深300ETF）、"000001.SZ"（平安银行）、"000300.SH"（沪深300指数）
        date: 可选，指定日期 YYYYMMDD 格式。不传则使用最新数据
    """
    result = factor_service.get_factor(code, date)
    return _to_json(result)


@mcp.tool()
def get_factor_batch(
    codes: list[str],
    date: str | None = None,
) -> str:
    """批量查询多个股票/基金/指数的多因子数据（估值V + 资金流F + 北向资金I）。

    数据源混合：估值与 A 股主力资金来自 Tushare，北向资金来自 AKShare。

    一次性获取多个标的的估值（当前值）、资金流、北向资金因子，减少多次调用开销。
    字段契约与 get_factor 一致：`valuation` / `fund_flow` 块始终存在，取不到值时块内
    带 `unsupported_reason`；item 的 `as_of` = 实际数据日期，`requested_date` = 调用
    意图日期。
    估值百分位请用 get_percentile_batch。

    Args:
        codes: 证券代码列表，如 ["510300.SH", "510500.SH", "000001.SZ"]
        date: 可选，指定日期 YYYYMMDD 格式。不传则使用最新数据
    """
    result = factor_service.get_factor_batch(codes, date)
    return _to_json(result)


@mcp.tool()
def etf_fund_flow(
    code: str,
    date: str | None = None,
) -> str:
    """[tushare] 查询ETF申购赎回资金流数据（F因子）。

    返回ETF净申购/赎回情况：
    - net_inflow: 净流入估算（万元）= 份额变动 × 当日净值
    - share_change: 份额变动（万份），正数为净申购，负数为净赎回
    - scale_change: 规模变动（亿元）
    - recent_5d_inflow: [DEPRECATED] 近5日累计净流入（万元），任一日 null → 整体 null
    - recent_5d_inflow_series: 近5日序列 [{"date", "net_inflow"}]，新接入请用此字段
    - source: 数据口径来源说明
    - data_as_of: 实际数据日期（YYYYMMDD）
    - stale_days: 与调用日的自然日差；NAV 通常 T+1 发布，最近 1-2 个交易日可能 stale_days>0

    **契约保证**（消费者无需任何 fallback / 回溯 / 字段存在性判断）：
    1. `fund_flow` 字段始终存在（除非 ETF 不支持），所有子字段始终在，缺数据为 `null`
    2. `net_inflow` 为 `null` 时表示该日 NAV 未发布或显式 `date` 当日无数据，调用方应直接用 `null`，**不要再回溯**
    3. **`as_of` 语义**：
       - 不传 `date`（默认）：返回最近 `net_inflow` 非 null 行；`as_of` = 该行日期；`data_as_of` = 同值
       - 显式传 `date` 且当日有数据：`as_of` = `date`；`data_as_of` = `date`；`stale_days` = 0
       - 显式传 `date` 但当日无数据：`as_of` = `date`（**不替换**），`net_inflow=null`，`data_as_of` = 最近可得日（仅溯源用），`stale_days` = `date` 与最近可得日的自然日差
    4. `recent_5d_inflow_series` 中单日 `net_inflow` 仍可能为 null（窗口里夹了 NAV 未发布日），由调用方决定如何聚合（sum/avg/count valid days）。显式 `date` 当日无数据时整个 `recent_5d_inflow_series` = `null`（无可锚定的窗口）
    5. `recent_5d_inflow` deprecated：标量丢失「哪些日缺失」信息，预聚合数对 LLM 消费者会误导；本字段未来版本将移除，请改用 `recent_5d_inflow_series`

    注意：净申购/净赎回分开数据暂不支持，net_inflow 为份额变动代理估算值。
    数据来源：Tushare fund_share（ETF份额变动）。

    Args:
        code: ETF代码（带交易所后缀），如 "510300.SH"（沪深300ETF）、"159915.SZ"（创业板ETF）
        date: 可选，指定日期 YYYYMMDD 格式。不传则返回最新一日数据
    """
    result = factor_service.get_etf_fund_flow(code, date)
    return _to_json(result, exclude_none=False)


@mcp.tool()
def etf_main_force_flow(
    code: str,
    date: str | None = None,
) -> str:
    """[tushare] 查询股票主力资金结构数据（I因子）。

    返回主力资金构成：
    - large_order_net: 大单净流入（元）
    - super_large_net: 超大单净流入（元）
    - main_force_net: 主力净流入 = 大单 + 超大单（元）
    - main_force_ratio: 主力净流入占当日成交额比例（百分比）
    - data_as_of: 实际数据日期（YYYYMMDD）
    - stale_days: 与调用日的自然日差；>1 通常意味着上游数据陈旧

    覆盖范围：
    - **仅 A 股个股** 提供主力资金数据（数据源：Tushare moneyflow）
    - ETF 固定返回 unsupported_reason=etf_no_main_force_data
      （做市商撮合不适用大单分类，A 股市场无 ETF 主力资金口径）
    - 指数固定返回 unsupported_reason=index_not_supported

    Args:
        code: 证券代码（带交易所后缀），如 "000001.SZ"（平安银行）
        date: 可选，指定日期 YYYYMMDD 格式。不传则返回最新一日数据
    """
    result = factor_service.get_etf_main_force_flow(code, date)
    return _to_json(result)


@mcp.tool()
def index_valuation_percentile(
    code: str,
) -> str:
    """[tushare] 查询指数/ETF的PE-TTM和PB在3年历史中的分位（V因子）。

    返回真实估值分位（相对于3年历史），精度优于价格代理分位：
    - pe_ttm: 当前PE-TTM
    - pe_percentile_3y: PE在3年历史中的百分位（0-100，越低越便宜）
    - pb: 当前PB
    - pb_percentile_3y: PB在3年历史中的百分位
    - as_of: 数据日期
    - unsupported_reason: 数据缺失原因枚举（仅在数据缺失时填）

    覆盖范围（由 Tushare `index_dailybasic` 的实际数据覆盖决定）：

    - ✅ **已验证宽基指数**，包括沪深300、中证500、上证50、创业板指、中证1000（000852.SH）、科创50（000688.SH）
    - ✅ 已登记的对应 **ETF**，如 510300 / 510500 / 510050 / 159915 / 159919 / 512100 / 159845 / 588000，通过 `_registry` 映射回实际跟踪指数
    - **主题/行业指数**的跟踪映射不保证估值可用；没有可用历史时返回 `unsupported_reason=index_data_unavailable`。该原因不单独证明套餐或权限不足
    - ❌ **未在 `_registry` 内的 ETF** → `unsupported_reason=index_not_in_registry`
    - ❌ 海外指数 / 非 A 股标的 → 在 `_registry` 显式标 None
    - ❌ symbol 解析不到 → `unsupported_reason=symbol_not_found`

    consumer 收到 unsupported_reason 时应走自身降级链（如价格代理、外部估值数据源）。

    Args:
        code: 证券代码（带交易所后缀），如 "000300.SH"（沪深300）、"510300.SH"（沪深300ETF）、"399006.SZ"（创业板指）
    """
    result = factor_service.get_index_valuation_percentile(code)
    return _to_json(result)


@mcp.tool()
def commodity_price_percentile(
    commodity_code: str,
    date: str | None = None,
) -> str:
    """查询商品（黄金/铜/原油等）价格在历史区间中的百分位（V因子补充）。

    数据源：AKShare 商品行情接口。

    返回商品价格百分位：
    - current_price: 当前价格
    - percentile_52w: 近52周价格分位（0-100）
    - percentile_1y: 近1年价格分位
    - percentile_3y: 近3年价格分位

    支持的商品代码：
    - "AU": 黄金（上海黄金交易所 Au99.99 现货）
    - "AG": 白银（上海黄金交易所 Ag99.99 现货）
    - "CU": 铜（上期所主力合约）
    - "AL": 铝（上期所主力合约）
    - "SC": 原油（上海国际能源中心主力合约）
    - "LH": 生猪（大商所主力连续，**单位是元/吨**）

    Args:
        commodity_code: 商品代码，如 "AU"（黄金）、"CU"（铜）、"SC"（原油）
        date: 可选，截止日期 YYYYMMDD 格式。不传则使用最新数据
    """
    result = factor_service.get_commodity_price_percentile(commodity_code, date)
    return _to_json(result)


@mcp.tool()
def get_etf_profile(code: str) -> str:
    """[tushare] 查询 ETF 概况：规模（AUM）、净值、份额、溢价、跟踪基准、费率。

    回答「这只 ETF 有多大、跟踪什么、费率多少、现在溢价多少」。

    返回字段：
    - aum_yi: 规模（亿元），= etf_share_size.total_size / 1e4
    - nav: 单位净值（元/份）
    - shares_wan: 总份额（万份）
    - close: 与 nav 同一交易日的收盘价
    - premium_pct: 溢价率 %，= (close / nav - 1) * 100，close 与 nav 取自同一行
    - benchmark: 跟踪基准，如「中证军工龙头指数收益率×100%」
    - m_fee_pct / c_fee_pct: 管理费 / 托管费（%）
    - trade_date: 数据实际日期；as_of 同值
    - stale_days: 与调用日的自然日差

    **数据源**：etf_share_size（与 etf_fund_flow 同源）+ fund_basic。
    实测 total_size 恰等于 nav × total_share，故不需要再拼 fund_nav + fund_share。

    **失败语义**：恒返回一个对象，不返回空数组：
    - `not_etf`：代码是股票/指数，不是基金
    - `etf_not_found`：代码解析不到
    - `etf_share_unavailable`：基金有基础信息但 etf_share_size 无数据（常见于新发 ETF），
      此时 aum_yi / nav 为 null，**不是 0**

    Args:
        code: ETF 代码（带交易所后缀），如 "510300.SH"（沪深300ETF）、"159812.SZ"（黄金ETF）
    """
    result = factor_service.get_etf_profile(code)
    return _to_json(result)


@mcp.tool()
def get_futures_quote(
    code: str,
    start_date: str,
    end_date: str,
) -> str:
    """[tushare] 查询期货（主力连续 / 具体合约）日线行情。

    用于猪周期等「市场预期」判据。**期货价拿得到，现货价拿不到** —— 本工具给的是期货价。

    code 格式：
    - 主力连续：`LH.DCE`（品种代码 + 交易所后缀）
    - 具体合约：`LH2601.DCE`
    - 交易所后缀：`.DCE` 大商所 / `.SHF` 上期所 / `.INE` 能源中心 / `.CZC` 郑商所 / `.GFE` 广期所

    返回字段：
    - per_unit: 每手数量（生猪 16 吨/手）。⚠️ **不是 `multiplier`** —— 该字段实测恒为 None
    - trade_unit / quote_unit: 如「吨」/「人民币元/吨」
    - bars: date / open / high / low / close / settle / volume（手）/
      amount_yuan（**元**，已从上游万元转换）/ open_interest（手）/ oi_chg
    - as_of / stale_days: 数据实际日期与陈旧度

    **单位**：close / settle 是元/吨。

    **失败语义**：恒返回一个对象，不返回空数组：
    - `futures_symbol_not_found`：合约代码解析不到
    - `data_unavailable`：合约存在，但请求区间内无数据

    Args:
        code: 期货代码，如 "LH.DCE"（生猪主力连续）、"LH2601.DCE"（生猪 2601 合约）
        start_date: 开始日期 YYYYMMDD，如 "20260101"
        end_date: 结束日期 YYYYMMDD，如 "20261126"
    """
    result = quote_service.get_futures_quote(code, start_date, end_date)
    return _to_json(result)


@mcp.tool()
def get_stock_extras(code: str) -> str:
    """[tushare] 查询个股风险补充数据（价值陷阱判据）。

    覆盖四项：
    - pledge: 股权质押（**最新一期**），`pledge_ratio` 是百分数（0.13 = 0.13%）
    - holder_trades: 近 180 天股东增减持
      （`in_de`：IN 增持 / DE 减持；`holder_type`：G 高管 / P 个人 / C 公司）
    - repurchases: 最近 3 条回购
    - holder_number: 最近 2 期股东人数（供算环比）

    **不含限售解禁**：实测 tushare `share_float` 不提供未来解禁（全市场未来 0 行），
    故本工具不设 `float_schedule` 字段，避免返回永远为空的字段误导调用方。

    **独立失败**：四个子项任一接口报错只记入 `partial_failures`
    （如 `"pledge: TimeoutError"`），其余照常返回，不因单项失败拖垮整个工具。

    **失败语义**：恒返回一个对象：
    - `symbol_not_found`：代码解析不到
    - `asset_type_not_supported`：非个股（ETF / 指数）

    Args:
        code: 股票代码（带交易所后缀），如 "002714.SZ"（牧原股份）、"600900.SH"（长江电力）
    """
    result = factor_service.get_stock_extras(code)
    return _to_json(result)


@mcp.tool()
def get_index_weight(
    index_code: str,
    trade_date: str | None = None,
) -> str:
    """[tushare] 查询指数成分和权重（月度）。

    用于验证「跟踪的指数是不是你要表达的那个环节」。

    **trade_date 语义**：该接口按**实际交易日**索引（月末最后一个交易日），
    传自然月末（如 20261031）会查空 —— 本工具会自动按区间兜底取最近一期，
    不会因为日期不是交易日就误报「无数据」。

    返回：
    - trade_date: 实际数据日期（月度）
    - total_weight: 本期权重合计（正常约 100，供核对）
    - items: con_code + weight（百分数），按权重降序

    **失败语义**：恒返回一个对象；按交易日与区间都查不到时给
    `unsupported_reason=index_weight_unavailable`，不要当成「该指数无成分」。

    Args:
        index_code: 指数代码（带交易所后缀），如 "000300.SH"（沪深300）、"399967.SZ"（中证军工）
        trade_date: 可选，目标日期 YYYYMMDD。不传则取最近一期
    """
    result = quote_service.get_index_weight(index_code, trade_date)
    return _to_json(result)


@mcp.tool()
def tushare_query(
    api_name: str,
    params: dict | None = None,
    limit: int = 200,
) -> str:
    """[tushare] 透传调用 tushare 接口，返回原始字段（探索与一次性查询用）。

    ⚠️ **正式判据请走对应的契约工具**（`get_etf_profile` / `get_stock_extras` /
    `get_futures_quote` 等），因为本工具返回原始字段，**不保证单位、不复权、
    不与本仓库其他工具口径一致**。

    **白名单**：只允许 219 个已实测可用的 `api_name`。不在白名单返回
    `unsupported_reason=api_not_authorized`。

    **返回契约**：
    - `items`: 原始记录，字段名与 tushare 一致（不重命名）
    - `fields`: 字段列表
    - `rows` / `has_more`: 行数与是否截断（默认 200，硬上限 2000）
    - `as_of`: 从 `trade_date` / `nav_date` / `end_date` / `ann_date` 推断的最大日期
    - `unsupported_reason`: `api_not_authorized` / `upstream_timeout` /
      `upstream_rate_limited` / `data_unavailable`

    **限制**：不缓存；单次 30s 超时；响应超过 256 KB 会继续截断。

    Args:
        api_name: tushare 接口名，如 "fut_wsr"、"shibor"、"index_classify"
        params: 接口参数 dict，如 {"trade_date": "20261126"}
        limit: 返回行数上限，默认 200，最大 2000
    """
    result = query_service.tushare_query(api_name, params, limit)
    return json.dumps(result, ensure_ascii=False)


@mcp.tool()
def get_realtime_quote(
    code: str,
) -> str:
    """获取股票/ETF/指数/港股/美股的实时行情（含五档盘口）。

    数据源：腾讯财经优先，东方财富 fallback。

    返回当前价格、涨跌幅、涨跌额、今开、最高、最低、昨收、成交量、成交额，
    股票和ETF还返回五档买卖盘口（asks/bids）、换手率、量比。
    指数无盘口数据。

    注意：此接口返回的是盘中实时数据，非交易时段返回的是最近一个交易日的收盘数据。

    Args:
        code: 证券代码，支持 A 股/港股/美股/全球指数：
            - A 股: "000001.SZ"（平安银行）、"510300.SH"（沪深300ETF）、"000001.SH"（上证指数）
            - 港股: "00700.HK"（腾讯）、"09988.HK"（阿里巴巴）
            - 美股: "AAPL.US"（苹果）、"TSLA.US"（特斯拉）
            - 全球指数: "SPX.GI"（标普500）、"NDX.GI"（纳斯达克100）、"DJIA.GI"（道琼斯）、"HSI.GI"（恒生指数）、"FTSE.GI"（富时100）、"N225.GI"（日经225）
    """
    result = quote_service.get_realtime(code=code)
    return _to_json(result)


@mcp.tool()
def get_reverse_repo_rate(
    codes: list[str] | None = None,
) -> str:
    """查询国债逆回购实时年化收益率（沪市 GC 系列 + 深市 R- 系列）。

    国债逆回购是 T+0 短期借贷品种，**报价即年化收益率（百分比）**，
    rate=1.41 表示 当前 1.41% 的年化利率。数据来源：腾讯财经（盘后返回当日最后撮合）。

    返回字段：
    - rate: 当前年化收益率 %
    - pre_close: 昨日加权 %
    - change: 收益率绝对变化（百分点，= rate - pre_close）
    - pct_chg: 相对昨收的百分比变化 %（对逆回购参考意义较低，因昨收基数小）
    - open / high / low: 今开 / 最高 / 最低（单位均为年化收益率 %）
    - amount: 成交额（元）

    Args:
        codes: 可选品种列表，支持三种格式（大小写均可）：
            - 标准名："GC001"、"GC007"、"R-001"、"R-007"
            - 纯代码："204001"、"131810"
            - 完整代码："204001.SH"、"131810.SZ"
            不传则返回全部 18 个常用品种：
              沪市 GC001/GC002/GC003/GC004/GC007/GC014/GC028/GC091/GC182
              深市 R-001/R-002/R-003/R-004/R-007/R-014/R-028/R-091/R-182
    """
    result = quote_service.get_reverse_repo_quotes(codes=codes)
    return _to_json(result)


@mcp.tool()
def get_margin_detail(
    code: str,
    date: str | None = None,
    n_days: int = 1,
) -> str:
    """[tushare] 查询股票/ETF的融资融券数据。

    返回字段：
    - rzye:  融资余额（元）
    - rzmre: 融资买入额（元）
    - rzche: 融资偿还额（元）
    - rqye:  融券余额（元）
    - rqmcl: 融券卖出量（股）
    - rqchl: 融券偿还量（股）
    - rqyl:  融券余量（股）

    融资余额趋势可通过 n_days 参数获取近N日历史数据（用于判断融资盘是否持续加仓或撤退）。
    数据来源：Tushare margin_detail（上交所/深交所两融明细）。

    Args:
        code: 证券代码（带交易所后缀），如 "000001.SZ"（平安银行）、"510300.SH"（沪深300ETF）
        date: 可选，截止日期 YYYYMMDD 格式。不传则返回最新数据
        n_days: 返回近N个交易日数据，默认1（仅最新一日）。可传 10/20/60 等查看趋势
    """
    result = margin_service.get_margin(code, date, n_days)
    return _to_json(result)


@mcp.tool()
def check_trade_date(date: str) -> str:
    """[tushare] 判断指定日期是否为 A 股交易日。

    Args:
        date: 日期，YYYYMMDD 格式，如 "20240101"
    """
    result = is_trade_date(date)
    return json.dumps({"date": date, "is_trade_date": result})


if __name__ == "__main__":
    init_pool()
    mcp.run(transport="streamable-http")
