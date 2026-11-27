# 能力扩展决策

## 口径

- Tushare 能力扩展的规格在 `docs/tushare-capability-expansion.md`（2026-11-27 修订版），是开发依据。文档与实测冲突时**以实测为准**。
- tushare 账号 8000 档（8638 分），实测 224 个接口可用，46 个需单独购买（分钟 / 新闻 / 研报 / 公告 / 港美股财报 / 集合竞价 / e互动 / `factor_list`）。**积分不是瓶颈，升档没有可验证增量。**

## 已定结论

- 2026-11-27 用户拍板 4 项：
  1. `share_float` 拿不到未来解禁 → 砍掉 `float_schedule` 字段，不换替代数据源。
  2. `tushare_query` 白名单剔除 `p_save` / `p_delete`（写操作，AI 可借此删改用户 tushare 自选组合）。
  3. `get_etf_profile` 用 `etf_share_size` 单接口 + `fund_basic`，不用 `fund_nav` / `fund_share` / `fund_daily` 四接口方案。
  4. 按 3 批全做：批 1（commodity+LH、etf_profile）→ 批 2（futures_quote、stock_extras）→ 批 3（index_weight、港股日线、tushare_query）。
- 2026-11-27 **已全部实现**（3 批一次交付）：工具 26 个、全量 146 测试通过。
- 2026-11-27 交付规模：工具 **21 → 26**（+4 新、+2 扩、+1 透传）；白名单 **219** = 32 覆盖（24 已接 + 8 新增）+ 187 纯透传。
- 2026-11-27 **不引入 GraphQL 到 MCP 工具层**。理由：MCP 是 JSON 参数模型、无 introspection，AI 生成 query 字符串的出错率高于填 JSON；自由字段组合会破坏口径契约（`premium_pct` 必须同日、单位固化在字段名里）。21 个工具 docstring 合计 11,545 字符 ≈ 4.7% 上下文，**不是瓶颈**；真正瓶颈是 `get_percentile` / `get_percentile_batch` / `get_percentile_history` / `index_valuation_percentile` 四个变体的命名区分度。
- 2026-11-27 若后续要省 token，顺序是：先给 `get_daily_quote` / `get_financial` / `get_stock_extras` 加 `fields` 参数（半天），再考虑合并 `get_percentile*` 为一个带 `mode` 参数的工具（一天）。GraphQL 只适合 invest-tao 的 Python 采集器，不适合 AI 工具层。

## 事故与教训

- 2026-11-27 规格首版有 6 处与数据源不符：工具数算成 27、`unsupported_reason` 枚举少 5 个、`multiplier` 字段名错、`index_weight` 归因错、`share_float` 未来解禁不可实现、`stk_holdertrade` 截断未提。→ 写规格前先用生产 token 把每个字段跑一遍，再动笔。
