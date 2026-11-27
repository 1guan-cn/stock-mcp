# Tushare 能力扩展规格

> 版本 **2026-11-27** · 面向本仓库开发
> 所有字段名、单位、行数均来自当天用生产 token 的实测，不是转抄 tushare 文档。
> 文档与实测冲突时，**以实测为准**。
>
> **修订 2026-11-27（第二轮实测）**：修正 6 处与数据源不符的设计 ——
> `share_float` 不提供未来解禁（`float_schedule` 删除）、`fut_basic.multiplier` 恒为 None（改 `per_unit`）、
> `index_weight` 的 `trade_date` 必须是实际交易日、`unsupported_reason` 补 7 个枚举、工具数 21→26、
> `stk_holdertrade` 默认 200 行截断；`get_etf_profile` 改用 `etf_share_size` 单接口（少接 2 个）；
> 白名单剔除写操作 `p_save`/`p_delete`（221→219）；证伪「`adjust=qfq` 不生效」的旧结论。

---

## 0 一页概览

本仓库当前注册 **21 个 MCP 工具**，实际只用到 **24 个 tushare 接口**。
实测生产 token 可调用 **224 个**接口（另有 46 个因需单独购买权限而不可用）。

本次要交付：

| 交付物 | 类型 | 新增工具数 | 覆盖 tushare 接口 |
|---|---|---|---|
| 6 个契约工具 | L1 | +4，另扩 2 个 | 10 个 |
| `tushare_query` 透传 | L2 | +1 | 219 个（白名单） |

完成后工具数 **21 → 26**。

**不做的事**（明确排除，避免开发时误加）：

- 不把 224 个接口逐个包成工具。单工具 docstring 约 300 字，224 个会把工具层描述撑到 6 万字，模型选工具会失焦。
- 不重写 tushare 已有数据（`daily`、`fund_daily` 等已在用，不重复接）。
- 不做任何业务判定（哪个便宜、该不该买）。工具只交数据 + 口径。

---

## 1 背景：权限实测结论

| 项 | 值 |
|---|---|
| 账号积分 | 8638 分，档位 **8000**（7 档制：120 / 2000 / 3000 / 5000 / 8000 / 10000 / 15000） |
| 可调用接口 | 224 个 |
| 无权限接口 | 46 个（全部属于「单独购买」类：分钟 / 新闻 / 研报 / 公告 / 港美股财报 / 集合竞价 / e互动 / `factor_list`） |
| 已接入 | 24 个（`daily` `daily_basic` `adj_factor` `stock_basic` `trade_cal` `moneyflow` `margin_detail` `index_daily` `index_dailybasic` `index_basic` `fund_daily` `fund_basic` `fund_adj` `etf_share_size` + 财务 10 个） |

⚠️ **tushare 官方文档 `document/1?doc_id=290` 的积分档位表已过时**，缺 3000 / 8000 两档。档位以权限中心页面为准，不要引那张表。

---

## 2 分层设计

```
L1 契约层（6 个工具）   → 有 as_of / stale_days / unsupported_reason，进缓存
L2 透传层（tushare_query）→ 白名单 + 行数上限，不缓存，明示「探索用」
```

**为什么不是全 L1**：工具数 × 描述长度会压垮上下文，且 187 个纯透传接口里大量是打板 / 韩基 / 美债这类与「价格 + 逻辑」无关的数据。它们需要「能取到」，不需要「有契约」。

**为什么不是全 L2**：透传没有口径保证，返回原始英文字段和 tushare 单位。日常判据必须走 L1，否则同一指标会因调用路径不同得出两个数。

---

## 3 L1 工具规格

### 3.0 通用约定（所有 L1 工具必须遵守）

延续本仓库既有契约，**不得例外**：

- 取不到数据**不返回空数组**，返回一条 item 并在其中给出 `unsupported_reason`
- 每个 item 必须带 `as_of`（数据实际日期，YYYYMMDD）与 `stale_days`（与调用日的自然日差）
- 单位在字段名里体现（`_yi` = 亿元、`_wan` = 万、`_pct` = 百分数），不靠注释
- 不做判据、不给结论、不输出「贵 / 便宜 / 可买」

`unsupported_reason` 取值沿用现有 `UnsupportedReason(StrEnum)`，新增八个：
`etf_not_found`、`futures_symbol_not_found`、`etf_share_unavailable`、
`index_weight_unavailable`、`api_not_authorized`、`upstream_timeout`、
`upstream_rate_limited`、`hk_daily_rate_limited`。

---

### 3.1 `get_etf_profile(code) -> EtfProfile`

**用途**：回答「这只 ETF 有多大、跟踪什么、贵不贵（费率）、现在溢价多少」。
现有 21 个工具里没有任何一个能给出 ETF 的 AUM，是当前最大的口径空洞。

**依赖接口**

| 接口 | 取什么 | 备注 |
|---|---|---|
| `etf_share_size` | `total_share` `total_size` `nav` `close` `trade_date` | 已接（与 `etf_fund_flow` 同源，缓存表 `etf_subscription` 已在） |
| `fund_basic` | `name` `management` `benchmark` `m_fee` `c_fee` `list_date` `status` | 已接 |

> **为什么不用 `fund_nav` + `fund_share`**：2026-11-27 实测 5 只 ETF（159812 / 518850 / 510300 / 588000 / 512710），
> `etf_share_size` 的 `total_share` 与 `fund_share.fd_share` 逐位相同，`nav` 与 `fund_nav.unit_nav` 逐位相同，
> `total_size` 恰等于 `nav × total_share`。一个接口覆盖全部所需字段，且不限交易所（深市 159812、沪市 518850 都返回）。
> 少接 2 个接口、复用现有缓存，并保证与 `etf_fund_flow` 的规模口径同源。

**返回字段**

```python
class EtfProfile(BaseModel):
    code: str
    name: str
    as_of: str                 # = trade_date（etf_share_size 最新一行）
    stale_days: int
    nav: float                 # 单位净值，元/份（etf_share_size.nav）
    trade_date: str            # 数据日期
    shares_wan: float          # 总份额，单位「万份」（etf_share_size.total_share）
    aum_yi: float              # AUM，亿元（total_size / 1e4）
    close: float | None        # 同 trade_date 收盘价（etf_share_size.close）
    premium_pct: float | None  # (close / nav - 1) * 100
    benchmark: str | None      # fund_basic.benchmark，如「中证军工龙头指数收益率×100%」
    m_fee_pct: float | None    # 管理费，%
    c_fee_pct: float | None    # 托管费，%
    unsupported_reason: str | None = None
```

**关键计算（写死在 service 层，不要在工具里算）**

```
aum_yi = total_size / 1e4
```

推导：`etf_share_size.total_size` 单位是**万元**，实测 `total_size = nav × total_share` 在 5 只 ETF 上精确吻合。
万元 ÷ 1e4 = 亿元。

**实测校验**（2026-11-26 收盘，必须能复现）：

| 代码 | nav | total_share（万份） | total_size（万元） | AUM（亿） |
|---|---|---|---|---|
| 512710.SH | 0.5171 | 1,318,365.84 | 681,726.98 | 68.17 |
| 518850.SH | 7.3576 | 205,987.87 | 1,515,576.35 | 151.56 |
| 588000.SH | 1.2380 | 10,551,566.82 | 13,062,839.72 | 1306.28 |
| 510300.SH | 3.9741 | 5,610,288.77 | 22,295,848.60 | 2229.58 |
| **159812.SZ** | 7.2460 | **17,551.31** | **127,176.83** | **12.72**（低于 `selection.md` 的 20 亿门槛） |

**坑**

1. `etf_share_size` 不带日期参数时返回最近若干条，需按 `trade_date` 降序取第一条。
2. `close` 与 `nav` 必须**同一行**（同一 trade_date），否则算出来的溢价是假的（日内指数波动 2% 时会完全失真）。
3. 黄金 ETF 的「1 份」不等于「1 克」。518850 净值 7.35 元/份，上海金 900+ 元/克。**不要做份与克的换算假设**。
4. 新发 ETF 可能 `fund_basic` 有记录但 `etf_share_size` 无数据 → 返回 `aum_yi=None` + `unsupported_reason="etf_share_unavailable"`，不要返回 0。

---

### 3.2 `get_stock_extras(code) -> StockExtras`

**用途**：补齐 `valuation.md` 价值陷阱清单里个股风险项。目前清单里「大股东质押 > 50%」这条**完全无法判**。

**依赖接口（4 个，全部新增）**

| 接口 | 取什么 | 实测行数（牧原 002714.SZ） |
|---|---|---|
| `pledge_stat` | `end_date` `pledge_ratio` `pledge_count` `unrest_pledge` `rest_pledge` `total_share` | 640（**全历史，需取最新**） |
| `stk_holdertrade` | `ann_date` `holder_name` `holder_type` `in_de` `change_vol` `change_ratio` `avg_price` | 默认 200 行（**截断**，必须传区间） |
| `repurchase` | `ann_date` `end_date` `proc` `vol` `amount` `high_limit` `low_limit` | 56 |
| `stk_holdernumber` | `end_date` `holder_num` | 68 |

> **`share_float` 已砍掉**：2026-11-27 实测该接口不提供未来解禁 —— 牧原 106 行全部是历史
> （最大 `float_date=20240624`）；全市场 20261101–20261127 共 6000 行，`float_date` 最大值
> 就是当天，大于当天 0 行；直接传未来 `float_date` / 未来区间均返回 0 行。
> 因此「未来 90 天解禁日程」在本数据源上不可实现，`float_schedule` 字段整个删除，
> 不留一个永远为空的字段误导调用方。

**返回结构**

```python
class StockExtras(BaseModel):
    code: str
    as_of: str
    stale_days: int
    pledge: PledgeInfo | None            # 最新 end_date 那一行
    holder_trades: list[HolderTrade]     # 近 180 天，按 ann_date 降序
    repurchases: list[Repurchase]        # 最近 3 条
    holder_number: list[HolderNumber]    # 最近 2 期（供算环比）
    partial_failures: list[str]          # 哪个子项挂了，如 ["pledge: timeout"]
    unsupported_reason: str | None = None
```

**坑**

1. **`pledge_stat` 返回全历史**（实测 640 行）。必须 `end_date` 降序取 1 条，否则会把三年前的低质押率当现在。
2. `pledge_ratio` 单位是**百分数**（牧原 0.13 表示 0.13%），不是小数。
3. `stk_holdertrade` **不带区间时默认只返回 200 行**（实测 ann_date 横跨 2014→2026-11，是截断的混合历史）。「近 180 天」必须显式传 `start_date/end_date`，否则会漏掉最近记录。
4. `stk_holdertrade.in_de`：`IN` = 增持，`DE` = 减持。`holder_type`：`G` 高管 / `P` 个人 / `C` 公司。
5. 四个子项**独立失败**，任一接口报错不能拖垮整个工具 —— 用 `partial_failures` 记录，其余照常返回。

---

### 3.3 `get_futures_quote(code, start_date, end_date) -> FuturesQuote`

**用途**：拿生猪期货（LH）等主力连续行情。`MEMORY` 里「猪肉 / 生猪价格拿不到」的说法需要区分：
**期货价拿得到（市场预期），现货价拿不到（养殖利润分子）。**

**依赖接口（2 个，新增）**

| 接口 | 取什么 |
|---|---|
| `fut_basic` | `name` `per_unit` `trade_unit` `quote_unit` `list_date` `delist_date` |
| `fut_daily` | `trade_date` `open` `high` `low` `close` `settle` `vol` `amount` `oi` `oi_chg` |

**code 格式**

- 主力连续：`LH.DCE`（品种代码 + `.DCE`），实测 2026 全年 217 条
- 具体合约：`LH2601.DCE`
- 交易所后缀：`.DCE` 大商所 / `.SHF` 上期所 / `.INE` 能源中心 / `.CZC` 郑商所 / `.GFE` 广期所

**返回字段**

```python
class FuturesQuote(BaseModel):
    code: str
    name: str
    as_of: str
    stale_days: int
    per_unit: float | None        # 每手数量，生猪 16（吨/手）。⚠️ 不是 multiplier
    trade_unit: str | None        # 「吨」
    quote_unit: str | None        # 「人民币元/吨」
    bars: list[FuturesBar]        # date/open/high/low/close/settle/vol/amount_yuan/oi
    unsupported_reason: str | None = None
```

> ⚠️ **`fut_basic.multiplier` 恒为 `None`**：实测 `LH2601.DCE` 的 `multiplier=None`，
> 乘数实际在 `per_unit=16.0`（配 `trade_unit=吨`、`quote_unit=人民币元/吨`）；
> `fut_basic(exchange="DCE")` 3379 条合约全部 `multiplier=None`。
> 按 `multiplier` 取会永远拿到 null。

**单位（实测确认）**

| 字段 | 单位 | 校验方式 |
|---|---|---|
| `close` / `settle` | 元/吨 | 生猪 2026-11-26 收 9495 |
| `vol` | 手 | 141,519 |
| `amount` | **万元** | 141519 手 × 16 吨 × 9495 元 ≈ 215 亿；原始值 2,140,553.24 → 万元 ✅ |
| `oi` | 手 | 211,088 |

⚠️ `amount` 出厂是万元，返回时统一乘 1e4 转成元并改名 `amount_yuan`，避免和 `get_daily_quote` 的 `amount`（千元）混用（见 5.3）。

---

### 3.4 `get_index_weight(index_code, trade_date=None) -> IndexWeightList`

**用途**：验 `selection.md` 判据 4「跟踪的指数必须就是你要表达的那个环节」。

**依赖接口（1 个，新增）**

| 接口 | 字段 |
|---|---|
| `index_weight` | `index_code` `con_code` `trade_date` `weight` |

**坑**

1. 数据是**月度**的，`trade_date` 只到月末。传月中日期会返回空。
2. **`trade_date` 必须是实际交易日，不是自然月末**。实测 `000300.SH` + `20261031` → 0 条，
   但 + `20261030` → 300 条；`399967.SZ` 同样。传 `start_date/end_date` 区间 → 两期共 600 条。
   实现顺序：先按 `trade_date` 查，空则按区间取最新一期（`max(trade_date)`），两者都空才返回
   `unsupported_reason="index_weight_unavailable"` —— 不要因为自然月末查空就误报「无数据」。
3. `weight` 单位是百分数，各行相加约 100。

---

### 3.5 `commodity_price_percentile` 增加 `LH`

**改动量：1 行。**

`stock_service/data/adapters/akshare.py` 的 `_COMMODITY_MAP`：

```python
_COMMODITY_MAP: dict[str, tuple[str, str]] = {
    "AU": ("Au99.99", "sge"),
    "AG": ("Ag99.99", "sge"),
    "CU": ("CU0", "futures"),
    "AL": ("AL0", "futures"),
    "SC": ("SC0", "futures"),
    "LH": ("LH0", "futures"),   # ← 新增：生猪（大商所主力连续）
}
```

实测 `ak.futures_main_sina("LH0")` 返回 **1426 行**，起始 2021-01-08（生猪期货上市日），列名 `日期 / 开盘价 / 最高价 / 最低价 / 收盘价 / 成交量 / 持仓量 / 动态结算价`，与现有 `futures` 分支完全兼容。

改完 `commodity_price_percentile("LH")` 直接返回当前价 + 52 周 / 1 年 / 3 年分位。

**同时要改的三处文字**（否则会误导后续调用方）：

1. 该工具 docstring 里「支持的商品代码：AU/AG/CU/AL/SC」加上 `LH`，并注明**单位是元/吨**
2. `services/factor.py` 里 `CommodityPercentileData` 的注释
3. 工具描述里删掉「生猪不支持」之类若有表述

---

### 3.6 `get_daily_quote` 支持港股

**现状**：港股一律返回 `unsupported_reason=asset_type_not_supported`。注意真正拦截的位置不是
`data/quote.py` 的分派，而是 `services/quote.py::_unsupported_item` —— 港股在
`_resolve_or_placeholder` 阶段就被判成「资产类型不支持」，根本没进 `_get_single_daily`。
改动要同时动这两处：先让 `asset_type == "hk"` 进入正常流程，再在 `data/quote.py::get_daily` 加分派。

| 项 | 值 |
|---|---|
| 接口 | `hk_daily`（新增） |
| 权限 | **有**，但限频：2026-11-27 实测报错文本为 **5 次/天**（另有一次报 1 次/分钟）；旧文档写「1 次/小时」不准确 |
| 参数 | `ts_code`（如 `01810.HK`）、`start_date`、`end_date` |
| 字段 | `trade_date open high low close pre_close change pct_chg vol amount`（官方文档确认） |
| 单位 | **`vol` 是股、`amount` 是元** —— 与 A 股 `vol` 手、`amount` 千元不同，不能混用 |
| 复权 | `hk_adjfactor` 无权限 ⇒ `adjust` 对港股只能强制 `none`，忽略调用方传入的 qfq/hfq |

⚠️ **必须做**：工具描述里写明港股日线的限频（实测 5 次/天），并给明确的错误码
`hk_daily_rate_limited`，把上游「频率超限」原文带上，方便定位。否则使用方会当 bug 反复重试。

⚠️ **限频与增量缓存冲突（已按以下方案实现）**：`fetch_with_cache` 把「最晚日期 = 今天」的覆盖范围
降为昨天，以保证当天数据每次重拉 —— 对限频接口会导致一小时内第二次调用必然撞限频。
因此港股日线**不走** `fetch_with_cache`，改用 `data/quote.py` 里的进程内 TTL 缓存
（按 `(symbol, start, end)` 缓存 1 小时，限频异常不写缓存、直接上抛）。

**连带影响**：港股一旦有日线，`get_technical` / `get_percentile` 的港股分支才有可能打开。但那是第二步，本次不做。

---

## 4 L2 透传工具规格

### 4.1 `tushare_query(api_name, params=None, limit=200) -> str`

**用途**：覆盖 219 个接口中未进 L1 的 182 个。

**签名**

```python
@mcp.tool()
def tushare_query(
    api_name: str,
    params: dict | None = None,
    limit: int = 200,
) -> str:
```

**返回契约**

```json
{
  "api_name": "fut_wsr",
  "params": {"trade_date": "20261126"},
  "as_of": "20261126",
  "rows": 37,
  "has_more": false,
  "fields": ["trade_date", "symbol", "..."],
  "items": [{"trade_date": "...", "symbol": "..."}],
  "unsupported_reason": null
}
```

**必须实现的行为**

| 规则 | 说明 |
|---|---|
| 白名单 | 只允许第 7 节列出的 219 个 `api_name`。不在白名单 → 返回 `unsupported_reason="api_not_authorized"`，**不要把 tushare 的 40203 原文透出去** |
| 行数上限 | 默认 `limit=200`，硬上限 `2000`。超出时截断并置 `has_more=true` |
| 字节上限 | 单次响应序列化后超过 **256 KB** 时，继续截断 `items` 并置 `has_more=true`。`fina_indicator` 这类 100+ 字段的接口，200 行可达数 MB，仅限行数不够 |
| `as_of` 推断 | 从返回行里找 `trade_date` / `nav_date` / `end_date` / `ann_date` 任一字段的最大值；找不到则置 `null` |
| 字段名 | 原样返回 tushare 的英文字段，**不做重命名**（这是透传的意义：让人看到原始结构） |
| 缓存 | **不缓存**。参数空间太大，缓存收益低于命中率失控的风险 |
| 超时 | 单次 30s，超时返回 `unsupported_reason="upstream_timeout"` |

**工具描述必须包含这段话**（防滥用，是设计的一部分）：

> 探索与一次性查询用。正式判据请走对应的契约工具（`get_etf_profile` / `get_stock_extras` 等），
> 因为本工具返回原始字段，**不保证单位、不复权、不与本仓库其他工具口径一致**。

**禁用的 api_name（即使有权限也不放进白名单）**

| api_name | 原因 |
|---|---|
| `factor_value` | 同一字段混着「截面百分位」和「原始值」，语义随因子名变化，透传会直接产出错误口径 |
| `stk_mins` / `rt_cb_k` / `hk_daily` | 限频（实测 `hk_daily` 为 5 次/天），不适合当通用透传（`hk_daily` 单独走 3.6） |
| `p_save` / `p_delete` | **写操作**。透传给 AI 等于允许删改用户 tushare 账号里的自选组合，不可逆。只保留只读的 `p_get` / `p_list` |

---

## 5 实现约定

### 5.1 分层（沿用现有结构，不新开层）

```
mcp_server.py  → @mcp.tool() 只做参数校验 + _to_json
services/      → 契约组装：as_of / stale_days / unsupported_reason / 单位换算
data/          → 缓存 + store 读写
data/adapters/tushare.py → 只做 tushare 原始字段 → 标准模型翻译
```

### 5.2 缓存

⚠️ **`fetch_with_cache` 是区间增量缓存，不是 TTL 缓存**：它读 DB 实际日期跨度 → 补缺口，
要求数据形态是「按日期连续的序列」。现有代码里没有 TTL 机制，本节按数据形态分流：

| 工具 | 数据形态 | 缓存策略 |
|---|---|---|
| `get_futures_quote` | 连续日线序列 | 进 `fetch_with_cache`（新表 `futures_daily_bar` + `DataType.FUTURES_DAILY`） |
| `get_etf_profile` | 最新快照（单行） | 不进。直接调 `etf_share_size` 取最新一行；若要复用缓存，走 `etf_subscription` 表按日期查 |
| `get_stock_extras` | 多表快照（最新/近 N 期） | 不进。四个子项都是「取最新」，增量缓存无意义 |
| `get_index_weight` | 月度快照 | 不进。按 `trade_date` 或区间直接查 |
| `tushare_query` | 任意 | **不缓存** |

### 5.3 单位速查表（本次新增数据的坑都在这里）

| 接口.字段 | 单位 | 易错点 |
|---|---|---|
| `etf_share_size.total_share` | **万份** | 与 `fund_share.fd_share` 同值 |
| `etf_share_size.total_size` | **万元** | `= nav × total_share`，÷1e4 得亿元 |
| `etf_share_size.nav` | 元/份 | 与 `fund_nav.unit_nav` 同值 |
| `fut_daily.amount` | **万元** | 与 `get_daily_quote.amount` 刻度不同（后者千元），两者不能混用 |
| `fut_daily.vol` / `oi` | 手 | |
| `fut_basic.per_unit` | 吨/手（生猪 16） | ⚠️ `multiplier` 恒为 None，不要用 |
| `pledge_stat.pledge_ratio` | **百分数** | 0.13 = 0.13% |
| `index_weight.weight` | 百分数 | 单期合计约 100 |
| `get_daily_quote.amount` | **千元** | 2026-11-27 实测确认：518850 的 `vol 1,146,089.97 手 × 100 × 7.348 = 8.42 亿`，`amount 846,063.186 千元 = 8.46 亿`；512710 的 `268,092.887 千元 = 2.68 亿` 与推算 2.65 亿吻合。**现有工具返回的 amount 就是千元，但字段名没标注** |
| `hk_daily.vol` | **股** | 与 A 股 `vol`（手）不同，差 100 倍 |
| `hk_daily.amount` | **元** | 与 A 股 `amount`（千元）不同，差 1000 倍 |

---

## 6 已知坑（开发必读，全部有实测依据）

### 6.1 上游接口层

| 坑 | 表现 | 规避 |
|---|---|---|
| `hk_daily` / `stk_mins` / `rt_cb_k` 限频 | 返回「频率超限(5次/天)」或「(1次/分钟)」，且与「无权限」同为 40203 错误码 | 用错误信息文本区分，不要只看 code |
| `pledge_stat` 返回全历史 | 牧原 640 行 | 按 `end_date` 降序取 1 |
| `stk_holdertrade` 默认截断 | 不带区间只返回 200 行，ann_date 横跨 2014→2026 | 必须显式传 `start_date/end_date` |
| `share_float` 无未来解禁 | 全市场 `float_date` 最大值 = 当天，未来 0 行 | 已从规格砍掉，不要试图过滤「未来 90 天」 |
| `fut_basic.multiplier` 恒为 None | DCE 3379 条合约全为 None | 用 `per_unit`（生猪 16） |
| `index_weight` 需实际交易日 | `000300.SH` + `20261031` → 0 条，+ `20261030` → 300 条 | 先按 trade_date，空则按区间取最新一期 |
| `factor_value` 语义混杂 | 6 个因子实测：`dividend_yield_3y_avg` `gpm_ttm` 返回 **0–1 截面百分位**；`book_to_market` `roe_ttm` `amount_ma_20d` 返回**原始值** | 判别式：同日全市场拉取，`min≈0 / max=1.0000 / p50≈0.5001` → 是排名。**因此不放进透传白名单** |
| `fina_indicator` 长区间截断 | 一次拉 23 期 × 100+ 字段会静默漏掉最新期 | 已在本仓库规避（按 period 精确查），新代码不要回退 |

### 6.2 本仓库既有 bug（本次不修，但新代码别踩）

| 问题 | 影响 |
|---|---|
| `get_factor(date=X)` 的 date 不生效 | `as_of` 恒为当天，不能用于取历史 PB / PE / 股息率序列 |
| `dividend_per_share_ttm` 系统性偏低约 4% | 只作下限用 |

> **已证伪，不要再当 bug 绕**：文档旧版说「`get_daily_quote(adjust="qfq")` 不生效，qfq 与 none 相同」。
> 2026-11-27 实测：20240102–20240710 跨除权区间，qfq=8.596 vs none=9.21，比值恰为
> `116.713 / 125.049`，前复权**正常生效**。短区间（如 20240102–20240110）看起来相同，
> 是因为区间内无除权事件、因子恒定，本来就不该改价。

---

## 7 白名单（219 个）

> 打 ⭐ 的是 L1 已覆盖（本次**新增**），打 ✅ 的是仓库**已接入**，其余为纯透传。
>
> **数字对照**：实测可用 224 → 本表 219。
> 差额 5 个是刻意不进透传的：`factor_value`（语义混杂）、`stk_mins` / `rt_cb_k`（限频）、
> `p_save` / `p_delete`（写操作，可删改用户自选组合）。
> 另有 1 个 `stk_account_old` 实测返回「接口名不存在」，属文档站残留，已排除。
> 219 里 L1 覆盖 32 个（24 已接入 + 8 新增），纯透传 187 个。


### 股票 · 基础（11）

| api_name | 中文名 | 状态 | 备注 |
|---|---|---|---|
| `stock_basic` | 股票列表 | ✅ |  |
| `trade_cal` | 交易日历 | ✅ |  |
| `bak_basic` | 股票历史列表 |  |  |
| `bse_mapping` | 北交所新旧代码对照 |  |  |
| `namechange` | 股票曾用名 |  |  |
| `new_share` | IPO新股上市 |  |  |
| `stk_managers` | 上市公司管理层 |  |  |
| `stk_rewards` | 管理层薪酬和持股 |  |  |
| `stock_company` | 上市公司基本信息 |  |  |
| `stock_hsgt` | 沪深港通股票列表 |  |  |
| `stock_st` | ST股票列表 |  |  |

### 股票 · 行情（12）

| api_name | 中文名 | 状态 | 备注 |
|---|---|---|---|
| `adj_factor` | 复权因子 | ✅ |  |
| `daily` | 历史日线 | ✅ |  |
| `daily_basic` | 每日指标 | ✅ |  |
| `bak_daily` | 备用行情 |  |  |
| `hsgt_top10` | 沪深股通十大成交股 |  |  |
| `monthly` | 月线行情 |  |  |
| `rt_min` | 实时分钟 |  |  |
| `stk_limit` | 每日涨跌停价格 |  |  |
| `stk_week_month_adj` | 周/月线复权行情(每日更新) |  |  |
| `stk_weekly_monthly` | 周/月线行情(每日更新) |  |  |
| `suspend_d` | 每日停复牌信息 |  |  |
| `weekly` | 周线行情 |  |  |

### 股票 · 财务（10）

| api_name | 中文名 | 状态 | 备注 |
|---|---|---|---|
| `balancesheet` | 资产负债表 | ✅ |  |
| `cashflow` | 现金流量表 | ✅ |  |
| `disclosure_date` | 财报披露日期表 | ✅ |  |
| `dividend` | 分红送股数据 | ✅ |  |
| `express` | 业绩快报 | ✅ |  |
| `fina_audit` | 财务审计意见 | ✅ |  |
| `fina_indicator` | 财务指标数据 | ✅ |  |
| `fina_mainbz` | 主营业务构成 | ✅ |  |
| `forecast` | 业绩预告 | ✅ |  |
| `income` | 利润表 | ✅ |  |

### 股票 · 参考（14）

| api_name | 中文名 | 状态 | 备注 |
|---|---|---|---|
| `pledge_stat` | 股权质押统计数据 | ⭐ |  |
| `repurchase` | 股票回购 | ⭐ |  |
| `share_float` | 限售股解禁 |  |  |
| `stk_holdernumber` | 股东人数 | ⭐ |  |
| `stk_holdertrade` | 股东增减持 | ⭐ |  |
| `block_trade` | 大宗交易 |  |  |
| `pledge_detail` | 股权质押明细数据 |  |  |
| `stk_account` | 股票开户数据（停） |  |  |
| `stk_alert` | 交易所重点提示证券 |  |  |
| `stk_high_shock` | 个股严重异常波动 |  |  |
| `stk_seasoned` | 股票增发 |  |  |
| `stk_shock` | 个股异常波动 |  |  |
| `top10_floatholders` | 前十大流通股东 |  |  |
| `top10_holders` | 前十大股东 |  |  |

### 股票 · 特色 / 筹码（9）

| api_name | 中文名 | 状态 | 备注 |
|---|---|---|---|
| `broker_recommend` | 券商月度金股 |  |  |
| `cyq_chips` | 每日筹码分布 |  |  |
| `cyq_perf` | 每日筹码及胜率 |  |  |
| `report_rc` | 券商盈利预测数据 |  |  |
| `stk_ah_comparison` | AH股比价 |  |  |
| `stk_factor` | 股票技术面因子 |  |  |
| `stk_factor_pro` | 股票技术面因子(专业版） |  |  |
| `stk_nineturn` | 神奇九转指标 |  |  |
| `stk_surv` | 机构调研数据 |  |  |

### 股票 · 两融（7）

| api_name | 中文名 | 状态 | 备注 |
|---|---|---|---|
| `margin_detail` | 融资融券交易明细 | ✅ |  |
| `margin` | 融资融券交易汇总 |  |  |
| `margin_secs` | 融资融券标的（盘前） |  |  |
| `slb_len` | 转融资交易汇总 |  |  |
| `slb_len_mm` | 做市借券交易汇总(停） |  |  |
| `slb_sec` | 转融券交易汇总(停） |  |  |
| `slb_sec_detail` | 转融券交易明细(停） |  |  |

### 股票 · 资金流（7）

| api_name | 中文名 | 状态 | 备注 |
|---|---|---|---|
| `moneyflow` | 个股资金流向 | ✅ |  |
| `moneyflow_cnt_ths` | 板块资金流向（THS) |  |  |
| `moneyflow_dc` | 个股资金流向（DC） |  |  |
| `moneyflow_ind_dc` | 板块资金流向（DC） |  |  |
| `moneyflow_ind_ths` | 行业资金流向（THS） |  |  |
| `moneyflow_mkt_dc` | 大盘资金流向（DC） |  |  |
| `moneyflow_ths` | 个股资金流向（THS） |  |  |

### 股票 · 打板 / 榜单（20）

| api_name | 中文名 | 状态 | 备注 |
|---|---|---|---|
| `dc_daily` | DC概念板块行情 |  |  |
| `dc_hot` | DC热榜 |  |  |
| `dc_index` | DC概念板块分类 |  |  |
| `dc_member` | DC概念板块成分 |  |  |
| `hm_list` | 市场游资最全名录 |  |  |
| `kpl_concept_cons` | 题材成分（KP） |  |  |
| `kpl_list` | 榜单数据（KP） |  |  |
| `limit_cpt_list` | 涨停最强板块统计 |  |  |
| `limit_list_d` | 涨跌停和炸板数据 |  |  |
| `limit_list_ths` | THS涨跌停榜单 |  |  |
| `limit_step` | 涨停股票连板天梯 |  |  |
| `tdx_daily` | TDX概念板块行情 |  |  |
| `tdx_index` | TDX概念板块分类 |  |  |
| `tdx_member` | TDX概念板块成分 |  |  |
| `ths_daily` | THS概念板块行情 |  |  |
| `ths_hot` | THS热榜 |  |  |
| `ths_index` | THS概念板块分类 |  |  |
| `ths_member` | THS概念板块成分 |  |  |
| `top_inst` | 龙虎榜机构交易单 |  |  |
| `top_list` | 龙虎榜每日统计单 |  |  |

### ETF（11）

| api_name | 中文名 | 状态 | 备注 |
|---|---|---|---|
| `etf_bs_sh_detail` | ETF申赎清单明细(沪市) |  |  |
| `etf_bs_sz_detail` | ETF申赎清单明细(深市) |  |  |
| `etf_share_size` | ETF份额规模 | ✅ |  |
| `fund_adj` | ETF复权因子 | ✅ |  |
| `fund_daily` | ETF日线行情 | ✅ |  |
| `etf_basic` | ETF基本信息 |  |  |
| `etf_index` | ETF跟踪指数 |  |  |
| `etf_limit` | ETF每日涨跌停价格 |  |  |
| `etf_sh_cons` | 每日篮子组合(沪市PCF） |  |  |
| `etf_sz_cons` | 每日篮子组合(深市PCF） |  |  |
| `fund_factor_pro` | 技术面因子(专业版) |  |  |

### 指数（17）

| api_name | 中文名 | 状态 | 备注 |
|---|---|---|---|
| `index_basic` | 指数基本信息 | ✅ |  |
| `index_daily` | 指数日线行情 | ✅ |  |
| `index_dailybasic` | 大盘指数每日指标 | ✅ |  |
| `index_weight` | 指数成分和权重 | ⭐ |  |
| `ci_daily` | 中信行业指数日行情 |  |  |
| `ci_index_member` | 中信行业成分 |  |  |
| `daily_info` | 沪深市场每日交易统计 |  |  |
| `idx_anns` | 指数公司公告 |  |  |
| `idx_factor_pro` | 指数技术面因子(专业版) |  |  |
| `index_classify` | 申万行业分类 |  |  |
| `index_global` | 国际主要指数 |  |  |
| `index_member_all` | 申万行业成分（分级） |  |  |
| `index_monthly` | 指数月线行情 |  |  |
| `index_weekly` | 指数周线行情 |  |  |
| `sw_daily` | 申万日线行情 |  |  |
| `sz_daily_info` | 深圳市场每日交易情况 |  |  |
| `vix_index` | 美股恐慌指数行情 |  |  |

### 公募基金（9）

| api_name | 中文名 | 状态 | 备注 |
|---|---|---|---|
| `fund_basic` | 基金列表 | ✅ |  |
| `fund_nav` | 基金净值 |  |  |
| `fund_share` | 基金规模 |  |  |
| `csrc_fund_new` | 新发基金申报数据 |  |  |
| `fund_company` | 基金管理人 |  |  |
| `fund_div` | 基金分红 |  |  |
| `fund_manager` | 基金经理 |  |  |
| `fund_portfolio` | 基金持仓 |  |  |
| `mkt_idx_bmk` | 基金业绩基准 |  |  |

### 期货（19）

| api_name | 中文名 | 状态 | 备注 |
|---|---|---|---|
| `fut_basic` | 合约信息 | ⭐ |  |
| `fut_daily` | 期货日线行情 | ⭐ |  |
| `ft_limit` | 期货合约涨跌停价格 |  |  |
| `fut_adjfactor` | 期货复权因子 |  |  |
| `fut_daily_adj` | 期货复权行情 |  |  |
| `fut_holding` | 每日持仓排名 |  |  |
| `fut_index_daily` | 南华期货指数日线行情 |  |  |
| `fut_inv_weekly` | 期货交易所库存周报 |  |  |
| `fut_mapping` | 期货主力与连续合约 |  |  |
| `fut_rcpt_mat` | 标准仓单到期数量 |  |  |
| `fut_settle` | 每日结算参数 |  |  |
| `fut_trade_cal` | 期货交易日历 |  |  |
| `fut_trade_param` | 郑商所期货交易参数 |  |  |
| `fut_trade_param_cfx` | 中金期货交易参数 |  |  |
| `fut_trade_param_dce` | 大连商品交易所交易参数 |  |  |
| `fut_trade_param_gfe` | 广州期货交易参数 |  |  |
| `fut_weekly_detail` | 期货主要品种交易周报 |  |  |
| `fut_weekly_monthly` | 期货周/月线行情(每日更新) |  |  |
| `fut_wsr` | 仓单日报 |  |  |

### 现货（2）

| api_name | 中文名 | 状态 | 备注 |
|---|---|---|---|
| `sge_basic` | 上海黄金基础信息 |  |  |
| `sge_daily` | 上海黄金现货日行情 |  |  |

### 期权（2）

| api_name | 中文名 | 状态 | 备注 |
|---|---|---|---|
| `opt_basic` | 期权合约信息 |  |  |
| `opt_daily` | 期权日线行情 |  |  |

### 债券（15）

| api_name | 中文名 | 状态 | 备注 |
|---|---|---|---|
| `bc_bestotcqt` | 柜台流通式债券最优报价 |  |  |
| `bc_otcqt` | 柜台流通式债券报价 |  |  |
| `bond_blk` | 大宗交易 |  |  |
| `bond_blk_detail` | 大宗交易明细 |  |  |
| `cb_basic` | 可转债基础信息 |  |  |
| `cb_call` | 可转债赎回信息 |  |  |
| `cb_daily` | 可转债历史日线 |  |  |
| `cb_factor_pro` | 可转债技术面因子(专业版) |  |  |
| `cb_issue` | 可转债发行 |  |  |
| `cb_rate` | 可转债票面利率 |  |  |
| `cb_rating` | 可转债债券评级 |  |  |
| `cb_share` | 可转债转股结果 |  |  |
| `eco_cal` | 全球财经事件 |  |  |
| `repo_daily` | 债券回购日行情 |  |  |
| `top10_cb_holders` | 可转债十大持有人 |  |  |

### 外汇（6）

| api_name | 中文名 | 状态 | 备注 |
|---|---|---|---|
| `fx_daily` | 外汇日线行情 |  |  |
| `fx_midrate` | 人民币汇率中间价 |  |  |
| `fx_obasic` | 外汇基础信息（海外） |  |  |
| `fx_reserves` | 外汇储备 |  |  |
| `gold_reserves` | 黄金储备 |  |  |
| `sdr_reserves` | 特别提款权 |  |  |

### 港股（4）

| api_name | 中文名 | 状态 | 备注 |
|---|---|---|---|
| `hk_daily` | 港股日线行情 | ⭐ | ⚠️限频 5次/天 |
| `hk_basic` | 港股基础信息 |  |  |
| `hk_tradecal` | 港股交易日历 |  |  |
| `rt_hk_k` | 港股实时日线 |  |  |

### 美股（5）

| api_name | 中文名 | 状态 | 备注 |
|---|---|---|---|
| `us_basic` | 美股基础信息 |  |  |
| `us_daily` | 美股日线行情 |  | ⚠️限频 1次/小时 |
| `us_etf_basic` | 美股ETF列表 |  |  |
| `us_etf_daily` | 美股ETF日行情表 |  | ⚠️限频 1次/小时 |
| `us_tradecal` | 美股交易日历 |  |  |

### 宏观（35）

| api_name | 中文名 | 状态 | 备注 |
|---|---|---|---|
| `cn_cpi` | 居民消费价格指数（CPI） |  |  |
| `cn_gdp` | 国内生产总值（GDP） |  |  |
| `cn_m` | 货币供应量（月） |  |  |
| `cn_pmi` | 采购经理指数（PMI） |  |  |
| `cn_ppi` | 工业生产者出厂价格指数（PPI） |  |  |
| `cn_schedule` | 中国经济数据发布日程 |  |  |
| `fund_aum_amc_kofia` | 韩国资产管理公司的AUM |  |  |
| `fund_aum_type_kofia` | 韩国投资资产类型的基金AUM |  |  |
| `fund_flow_kofia` | 韩国基金资金流 |  |  |
| `fund_mmf_kofia` | 韩国货币市场基金MMF |  |  |
| `fund_overseas_kofia` | 韩国海外投资基金规模 |  |  |
| `fund_sales_kofia` | 韩国分销渠道划分的销售余额 |  |  |
| `gz_index` | 广州民间借贷利率 |  |  |
| `hibor` | Hibor利率 |  |  |
| `libor` | Libor利率 |  |  |
| `sf_month` | 社融增量（月度） |  |  |
| `shibor` | Shibor利率 |  |  |
| `shibor_lpr` | LPR贷款基础利率 |  |  |
| `shibor_quote` | Shibor报价数据 |  |  |
| `stk_funding_kofia` | 韩国股票市场资金详情 |  |  |
| `stk_trend_kofia` | 韩国股票市场趋势 |  |  |
| `us_bp` | 美国新发建筑许可 |  |  |
| `us_hs` | 美国新房开工数量 |  |  |
| `us_job_offers` | 美国职位空缺与劳动力流动调查 |  |  |
| `us_pce` | 美国核心 PCE 物价指数 |  |  |
| `us_pmi` | 采购经理人指数 |  |  |
| `us_ppi` | 美国生产者价格指数 |  |  |
| `us_rs` | 美国零售销售月度变化 |  |  |
| `us_tbr` | 短期国债利率 |  |  |
| `us_tltr` | 国债长期利率 |  |  |
| `us_trltr` | 国债长期利率平均值 |  |  |
| `us_trycr` | 国债实际收益率曲线利率 |  |  |
| `us_tycr` | 国债收益率曲线利率 |  |  |
| `us_unemployment` | 美国劳工统计局BLS |  |  |
| `wz_index` | 温州民间借贷利率 |  |  |

### 大模型语料（2）

| api_name | 中文名 | 状态 | 备注 |
|---|---|---|---|
| `fintech_award` | 金融科技发展奖获奖 |  |  |
| `major_news` | 新闻通讯（长篇） |  |  |

### 自选组合（2）

| api_name | 中文名 | 状态 | 备注 |
|---|---|---|---|
| `p_get` | 成分查询 |  |  |
| `p_list` | 组合列表 |  |  |

---

## 8 验收标准

**必须全部通过才算交付：**

| # | 项 | 判据 |
|---|---|---|
| 1 | `uv run pytest` | 全绿，且新增工具各有一条测试 |
| 2 | AUM 复算 | `get_etf_profile("159812.SZ")` 返回 `aum_yi ≈ 12.72`（±0.5），`get_etf_profile("518850.SH")` ≈ 151.56。两个数对不上说明单位错 |
| 3 | 生猪 | `commodity_price_percentile("LH")` 返回 `current_price` 约 9,000–10,000 元/吨，且 3 年分位非 null |
| 4 | 期货 | `get_futures_quote("LH.DCE", "20260101", "20261126")` 返回 217 根 bar，且 `per_unit == 16`（不是 `multiplier`） |
| 5 | 质押 | `get_stock_extras("002714.SZ")` 的 `pledge.pledge_ratio` ≈ 0.13（取到的是最新一期，不是历史） |
| 6 | 解禁已砍 | `get_stock_extras` 的返回体里**不存在** `float_schedule` 字段 |
| 7 | 指数权重 | `get_index_weight("000300.SH", "20261030")` 返回 300 条；传 `20261031` 时按区间兜底取到最新一期，不报 `unavailable` |
| 8 | 透传白名单 | `tushare_query("factor_value")` 必须被拒 |
| 9 | 写操作 | `tushare_query("p_save", {...})` 与 `tushare_query("p_delete", {...})` 必须被拒（`api_not_authorized`） |
| 10 | 透传行数 | `tushare_query("daily", {"trade_date": "20261126"})` 的 `rows` ≤ 200 且 `has_more=true` |
| 11 | 港股限频 | 连调两次 `get_daily_quote("01810.HK", ...)`：第二次命中缓存正常返回，或返回 `hk_daily_rate_limited`；不得抛 500 |

**不做验收**：任何工具都不得返回「贵 / 便宜 / 建议买入」之类的判断文字。

---

## 9 附：本次不接的 46 个无权限接口

全部属于「单独购买」类别，与积分无关，**不要尝试接入**：

`anns_d` `cb_price_chg` `cctv_news` `ci_index_weight_d` `etf_auction` `etf_mins` `factor_list` `ft_mins` `hk_adjfactor` `hk_balancesheet` `hk_cashflow` `hk_daily_adj` `hk_fina_indicator` `hk_income` `hk_mins` `hm_detail` `idx_mins` `irm_qa_sh` `irm_qa_sz` `monetary_policy` `news` `npr` `opt_mins` `research_report` `rt_etf_k` `rt_etf_min` `rt_etf_min_daily` `rt_etf_sz_iopv` `rt_fut_min` `rt_idx_k` `rt_idx_min` `rt_k` `rt_min_daily` `rt_sw_k` `stk_auction` `stk_auction_c` `stk_auction_o` `stk_premarket` `sw_mins` `us_adjfactor` `us_balancesheet` `us_cashflow` `us_daily_adj` `us_fina_indicator` `us_income` `yc_cb`

其中值得单独说明的：
- `yc_cb`（国债收益率曲线）—— 不可用 ⇒ 10 年国债利率仍然只能拿 `shibor_lpr` 或外部数据
- `factor_list`（因子描述表）—— 需另付 2000 元/年；`factor_value` 数据本身可用，但因语义混杂未进透传
- `hk_income` / `hk_balancesheet` / `hk_cashflow` —— 港股财报需 500 元/年，因此港股仍无法建完整模型
