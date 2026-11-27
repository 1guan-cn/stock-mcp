# .dsh/memory

项目记忆语料目录（DSH 原生）。约定：

- **一个主题一个文件**，命名 `MEMORY-<主题>.md`（例：`MEMORY-口径.md`）。
- **常驻核心不在这里**：必须每轮都知道的短规则写在项目 `AGENTS.md`。
- 检索：`memory-search` skill（SQLite FTS5 + bm25，中文按字分词）。
- 改了语料不用手动重建 —— `query` 会自检并重建；也可显式跑 `memory_index.py build`。
- `.index.db` 是派生物，不进 git（见同目录 `.gitignore`）。
- 本文件不进索引（说明文档，不是语料）。

## 第一个主题文件长这样

    # <主题名>

    ## 口径
    - 一句话结论 + 日期

    ## 已定结论
    - YYYY-MM-DD 结论 + 依据

    ## 事故与教训
    - YYYY-MM-DD 出错经过 → 根因 → 防复发规则
