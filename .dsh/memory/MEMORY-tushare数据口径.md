# tushare 数据口径

## 口径

- `get_daily_quote.amount` 单位是**千元**，不是元。2026-11-27 实测：518850 `vol 1,146,089.97 手 × 100 × 7.348 = 8.42 亿`，`amount 846,063.186 千元 = 8.46 亿`；512710 的 `268,092.887 千元 = 2.68 亿` 与推算 2.65 亿吻合。
- `hk_daily` 的 `vol` 单位是**股**、`amount` 单位是**元**，与 A 股（手 / 千元）不同，差 100 倍 / 1000 倍，不能混用。
- `etf_share_size.total_size` 单位是**万元**，且 `total_size = nav × total_share`；`total_share` 与 `fund_share.fd_share`、`nav` 与 `fund_nav.unit_nav` 逐位相同（2026-11-27 核对 5 只 ETF）。AUM(亿) = `total_size / 1e4`。
- `fut_daily.amount` 单位是**万元**；`vol` / `oi` 是手。
- `pledge_stat.pledge_ratio`、`index_weight.weight` 都是百分数（0.13 = 0.13%）。

## 已定结论

- 2026-11-27 `fut_basic.multiplier` 恒为 `None`（DCE 3379 条合约全为 None），乘数实际在 `per_unit`（生猪 16.0，配 `trade_unit=吨`、`quote_unit=人民币元/吨`）。按 `multiplier` 取会永远拿到 null。
- 2026-11-27 `share_float` **不提供未来解禁**：全市场 `float_date` 最大值 = 当天，未来 0 行；牧原 106 行全为历史（最大 20240624）；传未来 `float_date` / 未来区间均 0 行。不要设计「未来 90 天解禁」字段。
- 2026-11-27 `index_weight` 的 `trade_date` 必须是**实际交易日**：`000300.SH` + `20261030` 返回 300 条，+ `20261031` 返回 0 条；传区间可兜底取最新一期。
- 2026-11-27 `stk_holdertrade` 不带区间默认只返回 200 行（ann_date 横跨 2014→2026-11，是截断的混合历史），必须显式传 `start_date/end_date`。
- 2026-11-27 `pledge_stat` 返回全历史（牧原 640 行），必须按 `end_date` 降序取最新一条。
- 2026-11-27 `hk_daily` 实测限频是 **5 次/天**（另有 1 次/分钟），不是文档旧版写的 1 次/小时；报错文本含「频率超限」，与「无权限」同为 40203，必须按文本区分。
- 2026-11-27 `get_daily_quote(adjust="qfq")` **正常生效**：20240102–20240710 跨除权区间，qfq=8.596 vs none=9.21，比值恰为 `116.713 / 125.049`。短区间（20240102–20240110）看起来相同，是因为区间内无除权事件、因子恒定。旧结论「qfq 不生效、跨期失真 27%」作废。

## 事故与教训

- 2026-11-27 规格首版把 `index_weight` 传自然月末查空归因为「库里没数据」，实际是传错日期（该接口按实际交易日索引）。→ 用 tushare 的日期类参数前，先确认它要交易日还是自然日。
- 2026-11-27 规格首版转抄了 tushare 文档的 `multiplier` 字段，没实测 → 字段恒 None。→ 规格里的每个字段名、单位、行数都必须用生产 token 复测。
