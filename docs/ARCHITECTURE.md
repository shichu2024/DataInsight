# DataInsight — Architecture

> 本文描述 v1.5 单服务 Demo 的代码架构。生产分层目标（ChatBI / OneQuery / Compute Engine）见 [DESIGN.md v2.0](../DESIGN.md)，ChatBI 逻辑 DAG 规范见 [LOGICAL_PIPELINE.md](LOGICAL_PIPELINE.md)。

## 1. 设计约束

DataInsight 的目标不是把聊天框和 SQL 拼在一起，而是验证一套可复用的数据分析 Agent 架构：

1. 多个子 Agent 各自拥有能力边界，通过统一编排协作。
2. 知识检索、表列检索、数据查询是公共基础服务，不属于某个 Agent。
3. 每次运行都可观察：计划、步骤、产物、耗时、失败都能回到事件流。
4. 数字必须可追溯；模型负责解释与规划，不直接“编数”。
5. 数据规模变化时，执行引擎可以动态切换（本地 / Mock Spark）。
6. 报告是交付物，不是一段 Markdown；必须可下载、可编辑、可校验。

## 2. 与 DSH Agent SDK 的映射

DeepSeek Harness 的公开 SDK 把 Agent 拆成 loop、session、tool、skill、subagent 与事件。DataInsight 保留这些边界，用 Python 做独立实现：

| DSH 概念 | DataInsight 实现 | 说明 |
|---|---|---|
| `dsh-agent-loop` | `agent/loop.py` | 每个 Agent 一轮：plan → skill → observation → reflect |
| `dsh-skill` | `agent/registry.py` + `@skill` | 统一 skill 目录，任何 Agent 可引用 |
| `dsh-subagent` | `agents/*.py` + Orchestrator | 三个独立子 Agent，依赖顺序执行 |
| SDK `session/event` | `/api/chat` NDJSON | `plan` / `step_start` / `artifact` / `done` |
| Host service | `server/knowledge.py`, `server/schema.py`, `server/warehouse.py` | 共享基础能力 |
| Model adapter | `agent/llm.py` | 可选 DeepSeek，失败自动回退 |
| Persistence | `server/store.py` | 会话、消息、artifacts、报告 URL |

这个实现不依赖桌面端进程，便于离线演示；它保留了未来封装为 DSH plugin/preset 的接口形状。

## 3. 运行序列

```mermaid
sequenceDiagram
    participant UI as Web UI
    participant API as "/api/chat"
    participant O as Orchestrator
    participant L as AgentLoop
    participant S as Skill Registry
    participant W as Warehouse
    participant P as PPT Engine

    UI->>API: POST {message, agents}
    API->>API: create/load conversation, append user message
    API->>O: run_turn(...)
    O-->>UI: plan(tasks, reasoning)
    loop Query Agent
        O->>L: plan 6 skills
        L->>S: intent / knowledge / schema / SQL / execute / present
        S->>W: read-only SQL
        W-->>S: rows
        S-->>UI: artifacts (intent, knowledge, schema, SQL, table, chart, KPI)
    end
    loop Insight Agent
        O->>L: 11 skills
        L->>S: scale probe / load / quality / anomaly / trend / threshold / contribution / forecast / synthesize
        S-->>UI: engine, dataset, anomaly, trend, threshold, contribution, forecast, insights
    end
    loop Report Agent
        O->>L: collect / design / render / verify
        L->>P: native PPTX
        P-->>UI: report artifact + download URL
    end
    O-->>UI: message + done
    API->>API: persist assistant message + artifacts
```

## 4. Agent 边界

### Query Agent

```
intent_parse
  → knowledge_search
  → schema_search
  → sql_generate
  → sql_execute
  → present_result
```

- 只负责“把问题变成可信的查询和可读的呈现”。
- 输出 `intent`、`knowledge`、`schema`、`sql`、`table`、`kpi`、`chart`、`narrative`。
- 指标、维度、时间、过滤器全部显式化，便于用户审查。
- v1.4 起 `intent_parse` 在规则解析后调用模型复核，支持 `query_type=rows`（查询 N 个客户/商品/订单），避免把明细问题误判成 GMV。
- v1.3 起 `sql_generate` 使用 LLM 推理 NL2SQL：模型拿到表列、指标口径、窗口与真实枚举值，返回 SQL + 指标/维度/图表；随后做 SQL Guard、表白名单、窗口合规、别名与维度校验。任一步失败回退确定性模板，并在 SQL 卡标注来源与原因。
- v1.5 起 Pipeline 设计改为“模型选分支 + 确定性构建”：模型只决定 monthly/daily/category/contribution/forecast，构建器保证 DAG 与列语义正确；报告 `deck_design` 也会由模型生成 7 页结论式标题。

### Insight Agent

```
intent_parse
  → knowledge_search
  → analysis_plan          # v1.2: 自适应计划（窗口/算子/是否 pipeline）
  → [scale_probe → load_analysis_data]      # 仅在需要分析时
  → 计划选中的算子（quality/anomaly/trend/threshold/contribution/forecast）
  → [pipeline_design → pipeline_validate → pipeline_execute → pipeline_sink_view]
  → insight_synthesize
```

- 自己加载分析数据，不强依赖 Query Agent。
- 先探测扫描量，再决定 local / spark。
- 所有统计量由 numpy/pandas 计算，模型只在计划与综合阶段可选参与。
- 每个算子独立注册，可单独运行、替换或组合。
- v1.1 起，算子同时以 Pipeline 插件形式暴露，任务流可独立执行、回放与扩展；见 [PIPELINE.md](PIPELINE.md) 与 [DESIGN.md](../DESIGN.md) 第 20 章。
- v1.2 起，步骤由 `agent/planning.py` 生成：显式时间窗口不会被扩大，取数类问题不会强行分析。
- v1.5 起，“查询 N 个客户/商品/订单”在见解 Agent 内走明细分支：`sql_generate → sql_execute → present_result`，跳过聚合算子与 Pipeline。

### Report Agent

```
report_collect
  → deck_design
  → render_pptx
  → deck_verify
```

- 如果上游没有 Query/Insight 产物，Orchestrator 自动补齐（marked `supporting`）。
- `report_collect` 以“用户请求周期”计算 KPI，以“分析窗口”计算趋势，避免 24 个月基线与 2026 年 KPI 混用。
- `deck_design` 生成网页预览规格，`render_pptx` 渲染同一份数据，避免预览与文件不一致。
- `deck_verify` 检查页数、文件、口径来源。

## 5. 事件协议

所有事件通过 NDJSON 逐行输出：

```json
{"type":"plan","seq":1,"tasks":[{"agent":"query","role":"primary"}]}
{"type":"agent_start","agent":"query","title":"智能数据查询"}
{"type":"agent_plan","agent":"query","steps":[...]}
{"type":"step_start","agent":"query","step_id":"intent","title":"识别查询意图"}
{"type":"artifact","agent":"query","artifact":{"kind":"intent","data":{...}}}
{"type":"step_end","agent":"query","step_id":"intent","status":"done","duration_ms":2}
{"type":"agent_summary","agent":"query","content":"..."}
{"type":"agent_end","agent":"query","duration_ms":...}
{"type":"message","content":"最终 Markdown"}
{"type":"done","conversation_id":"conv_x","title":"...","message_id":"msg_x"}
```

设计原则：

- **先 artifact，后结论**：用户在等待最终文字前已经能看到 SQL、表格和图表。
- **步骤可回放**：历史会话保存 artifacts + plan，重新打开仍能看到产物。
- **前端无业务逻辑**：KPI、图表、表格都来自 artifact spec，前端只负责渲染。

## 6. 数据路径

```
dim_product ─┐
dim_customer ─┼─ fact_orders (171,026 rows) ─ marketing_spend
dim_region ──┘
```

关键字段：

- `order_month` 已预计算，避免每次 `strftime`。
- `status` 与 `is_refund` 分离，GMV 与退款率口径不混。
- `revenue` 为折后收入，`profit` 已扣成本、履约与支付手续费。
- 索引覆盖日期、月份、品类、区域、渠道、客户、商品。

## 7. 动态算力路由

`skills/analytics.py::scale_probe`：

```text
scan_rows = COUNT(*) FROM fact_orders WHERE <time + filters>
if scan_rows >= 120,000:
    engine = "spark"
    partitions = max(4, ceil(scan_rows / 26,000))
    stages = Scan → Partial Aggregate → Shuffle → Collect
else:
    engine = "local"
    stages = Index Scan → Vectorized Aggregate
```

Spark 是本地 Mock：分区、阶段、Executor 数量、Shuffle 描述都是真实计算的展示，底层仍由 pandas 完成，保证单机可演示。

## 8. 分析算子

| 算子 | 方法 | 产物 |
|---|---|---|
| 异常 | 同星期基线残差 + MAD Z + IQR + 水平偏移 | `anomaly` + chart |
| 趋势 | 最小二乘、同比、年化趋势、动量、季节指数 | `trend` + chart |
| 动态阈值 | 前 28 天滚动均值 ± 2.2σ | `threshold` + chart |
| 贡献 | 前后半段品类增量 / 净增量 | `contribution` + chart |
| 预测 | 趋势 × 月度季节因子 ± 1.5σ | `forecast` + chart |
| 综合 | 证据链 + 建议，可选 DeepSeek 反思 | `insight` / `insight_board` |

## 9. 报告引擎

- `skills/ppt_master_engine.py` 只依赖 `python-pptx`。
- 使用 16:9 画布、Ink & Jade 色彩、原生 Line/Bar 图表、圆角卡片、脚注与页码。
- 每页标题是结论，不是“趋势分析”这种栏目名。
- 文件保存到 `data/reports/`，通过白名单 URL 下载。
- 设计参考：[ppt-master](https://github.com/hugohe3/ppt-master)。

## 10. 失败与降级

| 失败点 | 降级 |
|---|---|
| DeepSeek API 不可用 | 本地确定性推理继续 |
| 知识检索无命中 | 返回索引文档 + 低分提示 |
| SQL 校验失败 | 步骤标记 error，下游跳过呈现 |
| 分析样本不足 | 跳过该算子，返回 `ok=False` |
| Pipeline 校验失败 | 任务流标记 error，不执行；详细 issues 进入 artifact |
| Pipeline 节点失败 | 该节点 error，下游 skipped，其余继续；`pipeline_run.ok=false` |
| Python 插件超时/违规 | 节点 error，返回原因；不影响其他节点 |
| 自定义插件代码非法 | 注册返回 400，或执行时节点 error |
| 报告渲染失败 | 报告 Agent 标记错误，保留前序产物 |
| SSE 客户端断开 | 服务端继续完成并保存，用户可回看历史 |

## 11. 可扩展点

- 新增 Skill：`@skill` + Agent plan 插槽。
- 新增 Pipeline 插件：`@plugin` + `ParamSpec`，自动进入目录与设计器。
- 注册自定义插件：`POST /api/pipeline/custom`，无需改代码。
- 新增 Agent：实现 `BaseAgent` 并注册；Orchestrator 会按 `DEFAULT_ORDER` 编排。
- 新增数据源：替换 `server/warehouse.py`，保留 `query()` 接口即可。
- 接入真实 Spark：把 `scale_probe` 的 `stages`、`load_analysis_data` 或 Pipeline 执行器替换为远端客户端，事件协议不变。
- 封装 DSH plugin：将 `server/` 作为 host service，将 `skills/` 注册为 DSH skill provider，将 `pipeline/` 注册为插件提供方，将三个 Agent 注册为 preset。
