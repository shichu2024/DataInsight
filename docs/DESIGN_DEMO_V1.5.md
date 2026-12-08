> 本文为 v1.5 单服务 Demo 的完整设计存档，保留算法、接口与实现细节。
> 生产分层目标架构见 [DESIGN.md v2.0](../DESIGN.md)，ChatBI 逻辑 DAG 规范见 [LOGICAL_PIPELINE.md](LOGICAL_PIPELINE.md)。

# DataInsight 完整设计文档

| 项目 | 内容 |
|---|---|
| 文档版本 | v1.5 |
| 日期 | 2026-11-11 |
| 状态 | 已实现 / 可运行 Demo |
| 代码位置 | `DataInsight` |
| 运行地址 | `http://127.0.0.1:8765` |
| 读者 | 产品、数据平台、算法、后端、前端、运维与安全评审 |

### 版本历史

| 版本 | 日期 | 主要变更 |
|---|---|---|
| v1.0 | 2026-11-08 | 多 Agent 对话入口、NL2SQL、深度洞察、PPT 报告、知识/Schema 注入 |
| v1.1 | 2026-11-10 | 新增 **Pipeline 插件运行时**：任务流生成、33 个插件、Python 代码执行、自定义插件、sink 写出与查看、Pipeline API 与 UI |
| v1.2 | 2026-11-10 | 复用 Harness 已配置模型；自适应分析计划，严格遵守用户时间窗口；滚动日志与日志查看 |
| v1.3 | 2026-11-11 | NL2SQL 改为 LLM 推理：表列/口径/窗口注入、SQL 校验与窗口合规检查、执行失败回退模板 |
| v1.4 | 2026-11-11 | 意图由模型复核；“查询 N 个客户/商品/订单”走明细模式，不再误判为 GMV 聚合 |
| v1.5 | 2026-11-11 | 全链路 LLM：见解支持明细链路；Pipeline 改为模型选分支 + 确定性构建；报告由模型生成叙事标题 |

---

## 0. 摘要

DataInsight 是一个面向零售经营分析的多智能体数据分析工作台。用户用自然语言提出经营问题，系统自动完成：

```text
问题理解 → 知识检索 → 表列召回 → 只读 SQL → 数据查询
        → KPI/图表/表格 → 异常/趋势/动态阈值/贡献/预测
        → 洞察综合 → PPT 报告
```

v1.1 起，Insight Agent 会把分析意图编译成一条**可执行的插件任务流（Pipeline）**：

```text
读取插件 → 标准算子 → Python 代码 → 写出插件（表格/图表/文件/报告数据源）
```

v1.2 起，Insight Agent 先做**自适应规划**再执行：

```text
真实意图 + 用户时间窗口 + 真实数据资产
  → 分析计划（算子 / 窗口 / 是否生成任务流）
  → 按计划生成步骤 → 执行 → 结论
```

模型可直接复用 DeepSeek Harness 已配置的账号与默认模型（`$DSH_HOME`），无需再配 API Key；不可用时自动回退本地规则。运行日志写入 `logs/` 并可通过 API/UI 查看。

系统由三个独立子 Agent 组成：

- **Query Agent**：NL2SQL 与可视化呈现。
- **Insight Agent**：多算子深度分析 + Pipeline 任务流编排。
- **Report Agent**：将对话上下文生成原生可编辑 PPTX。

三个 Agent 共享知识检索、表列检索、只读查询网关与指标口径；Pipeline 的 33 个插件（5 读取 / 20 算子 / 1 Python / 2 自定义 / 5 写出）同样是共享能力。整体遵循 DeepSeek Harness 的 **Agent Loop / Skill / Subagent / Event** 设计语义，在 Python 中独立实现，既可离线演示，也可通过环境变量接入远程 DeepSeek API。

---

## 1. 目标、范围与成功标准

### 1.1 产品目标

1. 业务人员无需写 SQL 即可完成取数、诊断和汇报。
2. 分析过程可解释：意图、知识、表列、SQL、统计方法、异常事件、建议全部可见。
3. 分析能力可复用：公共能力不绑定某个 Agent，新 Agent 可直接调用。
4. 结果可交付：洞察可生成原生 PPT，而不是停留在聊天文本。
5. 架构可扩展：新增算子、Agent、数据源、报表模板时不需要改主流程。
6. 可离线演示：没有模型 API Key 时仍能完整跑通，避免 Demo 依赖网络。
7. **分析可编排**（v1.1）：分析意图可编译成插件 DAG，逐节点回放参数、行数、耗时与指标。
8. **代码可执行**（v1.1）：支持执行生成的 Python 代码，并以“自定义插件”形式暴露名称与参数。

### 1.2 非目标（当前版本）

- 不做通用 BI 拖拽式报表设计器。
- 不做写操作、数据回写、审批流。
- 不直接承载生产级多租户权限系统。
- 不追求替代 Spark/Flink 等真实集群；当前 Spark 为本地 Mock。
- 不在浏览器端保存模型 Key 或数据库密码。

### 1.3 成功标准

| 维度 | 标准 |
|---|---|
| 功能 | 三类 Agent 均可独立运行，且可组合运行 |
| 查询 | 自然语言 → 只读 SQL → 图表/表格全链路可演示 |
| 洞察 | 至少覆盖异常、趋势、动态阈值、贡献度、预测 5 类算子 |
| Pipeline | 意图可生成 10+ 节点任务流，覆盖读取/算子/Python/自定义/写出五类插件，全节点可回放 |
| 插件 | ≥ 30 个插件，均声明标准参数；自定义插件可注册、可删除、可被任务流引用 |
| 报告 | 7 页原生 PPTX，可下载、可编辑、有口径附录 |
| 性能 | 17 万行 Demo 数据，普通查询 < 1s，完整洞察（含 Pipeline）< 2.5s，报告 < 2s |
| 可解释 | 每一步都有事件、摘要与 artifact；Pipeline 每节点有参数、行数、耗时、指标 |
| 可运维 | 健康检查、历史回放、失败降级、只读安全边界、插件目录 API |

---

## 2. 角色与典型场景

### 2.1 角色

| 角色 | 关注点 | 主要操作 |
|---|---|---|
| 业务分析师 | 快速取数、解释变化、做汇报 | 提问、选择 Agent、查看图表、下载报告 |
| 数据工程师 | 口径、表列、数据规模、性能 | 维护 schema/knowledge、接入数据源、扩展插件 |
| 数据科学家 | 算子、统计方法、可复现性 | 新增 skill/插件、替换模型、校验结果 |
| 平台管理员 | 权限、密钥、审计、容量 | 配置远程 API、租户、限流、监控、插件治理 |
| 汇报者 | PPT 叙事、结论、可编辑性 | 预览报告、下载、二次编辑 |

### 2.2 典型场景

1. **临时取数**：查询 2026 年各品类销售额，按 GMV 排序。
2. **经营诊断**：为什么华东大区 3 月 GMV 下滑？
3. **深度复盘**：分析近 24 个月异常、趋势、动态阈值，并预测未来 3 个月。
4. **自动汇报**：基于当前对话生成 7 页经营复盘 PPT。
5. **知识运营**：新增“会员复购率”口径，所有 Agent 立即受益。
6. **Schema 运营**：接入 `fact_inventory` 库存表，Query Agent 可查询库存周转。
7. **任务流编排**（v1.1）：把“异常 + 趋势 + 预测 + 写出”生成一条插件 DAG，逐步回放。
8. **自定义算子**（v1.1）：业务方注册一个带参数的 Python 插件，立即进入任务流目录。

---

## 3. 总体架构

### 3.1 逻辑架构

```mermaid
flowchart TB
    UI["Web UI<br/>会话 / 多 Agent / 图表 / 报告 / Pipeline"]
    API["HTTP API<br/>ThreadingHTTPServer + NDJSON"]
    ORCH["Orchestrator<br/>依赖编排 / 自动补齐"]
    LOOP["Agent Loop<br/>Plan → Act → Observe → Reflect"]
    QA["Query Agent<br/>6 skills"]
    IA["Insight Agent<br/>plan-driven"]
    PL["Adaptive Planner<br/>意图 + 窗口 + 数据"]
    RA["Report Agent<br/>4 skills"]
    REG["Skill Registry"]
    PIPE["Pipeline Runtime<br/>DAG / 校验 / 执行"]
    PREG["Plugin Registry<br/>33 plugins"]
    SRC["Source<br/>5"]
    OPS["Operator<br/>20"]
    PY["Python<br/>1"]
    CUS["Custom<br/>2"]
    SINK["Sink<br/>5"]
    KB["Knowledge Base<br/>BM25"]
    SC["Schema Catalog<br/>语义表列"]
    WH["Warehouse Gateway<br/>只读 SQL / SQL Guard"]
    PPT["PPT Engine<br/>ppt-master + python-pptx"]
    LLM["Model Edge<br/>Harness account / OpenAI-compatible"]
    DSH["DSH Config<br/>credentials + profile"]
    LOGS["Logging<br/>file + ring buffer"]
    DB[("SQLite Warehouse<br/>171,026 rows")]
    APP[("App DB<br/>conversations / messages")]
    OUT[("Pipeline Outputs<br/>JSON / CSV")]

    UI -->|POST /api/chat| API
    API --> APP
    API --> ORCH
    ORCH --> LOOP
    LOOP --> QA
    LOOP --> IA
    LOOP --> RA
    QA --> REG
    IA --> REG
    RA --> REG
    IA --> PL
    PL -. optional .-> LLM
    IA --> PIPE
    REG --> KB
    REG --> SC
    REG --> WH
    DSH --> LLM
    LLM --> LOGS
    PIPE --> PREG
    PREG --> SRC
    PREG --> OPS
    PREG --> PY
    PREG --> CUS
    PREG --> SINK
    SRC --> WH
    OPS --> WH
    SINK --> OUT
    PIPE -. optional design .-> LLM
    IA --> WH
    QA --> WH
    WH --> DB
    RA --> PPT
    IA -. optional .-> LLM
    ORCH -. optional .-> LLM
```

### 3.2 技术选型

| 层 | 选型 | 原因 |
|---|---|---|
| Web | 原生 HTML/CSS/JS + SVG | 零构建、离线、启动快、便于评审 |
| 服务 | Python 标准库 `ThreadingHTTPServer` | 单文件启动，不依赖 Web 框架 |
| 数据 | SQLite 只读 + pandas/numpy | Demo 足够快，零运维；接口可替换 |
| 知识 | Markdown + BM25 | 可读、可版本化、无需向量库 |
| 报告 | python-pptx + ppt-master 规范 | 原生可编辑、无浏览器导出依赖 |
| Pipeline | 进程内插件 DAG + pandas | 零额外依赖、节点可回放；可替换为 Spark/Trino 执行器 |
| Python 插件 | AST 白名单 + 受限内置 + 超时 | 支持生成代码执行，同时保留进程内防护 |
| 模型 | DeepSeek Harness 账号 / OpenAI 兼容 | 直接复用用户在 Harness 已配置的模型 |
| 日志 | 标准库 logging + RotatingFile + 环形缓冲 | 文件可归档、API/UI 可实时查看 |
| 持久化 | SQLite app.db | 会话/消息/artifact 简单可靠 |
| 流式 | NDJSON over HTTP | 比 SSE 更简单，天然适合逐行事件 |

### 3.3 部署拓扑

```text
Browser
  │ HTTPS
  ▼
Nginx / API Gateway
  │ reverse proxy, auth, rate limit
  ▼
DataInsight app (Python)
  ├─ /api/chat  (NDJSON stream)
  ├─ /api/conversations
  ├─ /api/reports
  ├─ /api/pipeline/*        (v1.1: 插件 / 校验 / 执行 / 下载)
  └─ /api/bootstrap
  │
  ├─ SQLite warehouse (read-only)
  ├─ App SQLite (conversations)
  ├─ Knowledge markdown / remote sync cache
  ├─ Pipeline outputs (data/pipeline_outputs)
  ├─ Custom plugins (data/custom_plugins.json)
  └─ DeepSeek API (outbound TLS)
```

当前 Demo 仅监听 `127.0.0.1:8765`，不把管理面暴露到公网。生产部署建议拆成 Web/API/Worker 三层，详见第 16 章。

---

## 4. Agent 运行时设计

### 4.1 DSH 语义映射

| DSH SDK 概念 | 本项目实现 | 说明 |
|---|---|---|
| `dsh-agent-loop` | `agent/loop.py` | 一轮 = plan → skill → observation → reflect |
| `dsh-skill` | `agent/registry.py` + `@skill` | 统一 skill 目录，任意 Agent 复用 |
| `dsh-subagent` | `agents/*.py` + Orchestrator | 独立子 Agent，依赖顺序执行 |
| SDK `session/event` | `/api/chat` NDJSON | 计划、步骤、artifact、完成事件 |
| Host service | `server/knowledge.py`、`server/schema.py`、`server/warehouse.py` | 公共基础能力 |
| Model adapter | `agent/llm.py` | 可选 DeepSeek，失败自动回退 |
| Persistence | `server/store.py` | 会话、消息、artifact、报告 URL |

设计原则：

1. **Loop 不关心业务**：Loop 只负责执行 plan、调用 skill、发事件、收结果。
2. **Skill 不关心 UI**：Skill 返回 artifact spec，前端负责渲染。
3. **Agent 不直接访问数据库**：通过共享 skill / gateway，保证口径一致。
4. **模型不直接产出数字**：计算由确定性算子完成，模型参与解释与建议。

### 4.2 AgentContext

```python
@dataclass
class AgentContext:
    query: str                 # 当前用户原话
    conversation_id: str
    selected_agents: list[str]
    analysis_query: str        # 报告请求时复用上一轮业务主题
    history: list[dict]
    emit: Callable[[dict], None]
    animate: bool
    delay_ms: int
    current_agent: str
    state: dict                # intent / sql_plan / query_result / ...
    memory: dict               # DataFrames 等运行时对象
    artifacts: list[dict]      # 对外产物
```

关键点：

- `query` 与 `analysis_query` 分离。用户在已有分析后说“生成报告”，`query` 是“生成报告”，`analysis_query` 会自动回退到上一轮业务问题，避免分析“生成报告”这句话。
- `state` 只保存可序列化产物；`memory` 保存 DataFrame 等不适合持久化的对象。
- `artifacts` 是前后端契约，进入历史 payload，支持回放。

### 4.3 Agent Loop

```text
agent_start
  → plan（构建步骤列表）
  → agent_plan（向 UI 公布计划）
  → for each step:
       step_start
       invoke(skill)
         └─ skill 内可 emit artifact
       step_end
  → synthesize（生成结论）
  → agent_summary
  → agent_end
```

异常处理：

- 单个 skill 失败 → `step_end status=error`，Loop 继续后续步骤（保留已有上下文）。
- Agent plan 失败 → `agent_end status=error`，不阻塞其他 Agent。
- synthesize 失败 → 输出兜底文案。
- 客户端断开 → 服务端继续执行并持久化，历史可回看。

### 4.4 Orchestrator 编排

```python
DEFAULT_ORDER = ["query", "insight", "report"]

if "report" in selected:
    ensure dependency "query" and "insight"
    mark missing as "supporting"
order = [a for a in DEFAULT_ORDER if a in role_map]
```

规则：

- 用户选择多个 Agent → 按 `query → insight → report` 执行。
- 只选 Report → 自动补齐 Query、Insight，UI 标记“自动补齐”。
- 只选 Insight → Insight 自行加载数据，不强依赖 Query。
- 不选 Agent → 按问题关键词自动路由。
- 报告请求 → 若历史存在上一轮业务问题，使用其作为 `analysis_query`。

### 4.5 事件协议

所有事件通过 NDJSON 逐行输出，`Content-Type: application/x-ndjson`。

| 事件 | 关键字段 | 用途 |
|---|---|---|
| `session` | `conversation_id`, `title` | 新会话/标题 |
| `plan` | `tasks`, `reasoning` | 多 Agent 执行计划 |
| `agent_start` | `agent`, `title`, `color` | Agent 开始 |
| `agent_plan` | `steps[]` | 步骤列表 |
| `step_start` | `step_id`, `title`, `icon` | 步骤开始 |
| `step_end` | `status`, `summary`, `duration_ms` | 步骤结束 |
| `artifact` | `artifact.kind`, `artifact.data` | 业务产物 |
| `pipeline_node` | `node`, `plugin`, `status`, `rows`, `duration_ms` | Pipeline 节点执行完成（进度提示） |
| `agent_summary` | `content` | Agent 结论 |
| `agent_end` | `duration_ms`, `steps` | Agent 结束 |
| `message` | `content` | 最终 Markdown |
| `done` | `conversation_id`, `message_id`, `title` | 完成并持久化 |
| `error` | `message` | 运行错误 |

示例：

```json
{"type":"artifact","agent":"insight","artifact":{"id":"art_x","kind":"anomaly","title":"异常检测","data":{"anomalies":[],"chart":{}}}}
{"type":"pipeline_node","seq":31,"node":"trend","plugin":"trend_fit","status":"done","rows":24,"duration_ms":3.1}
```

Pipeline 相关 artifact：

| kind | 内容 |
|---|---|
| `pipeline_plan` | 节点、边、插件类型、参数、生成策略 |
| `analysis_plan` | 分析窗口、目标、算子、是否生成任务流、推理依据 |
| `pipeline_validation` | 6 项静态校验、issues、warnings、执行顺序 |
| `pipeline_run` | 逐节点状态、行数、耗时、指标、错误、参数 |
| `pipeline_sink` | 表格 / 图表 / 文件下载 / 报告数据源 |
| `pipeline_sinks` | 写出结果汇总查看（多 tab） |
| `python_code` | 生成或自定义插件代码、参数、指标 |
| `plugin_catalog` | 按类型分组的插件目录 |

`plan`/`runs` 会进入 message payload，历史会话重新打开时可以恢复 Agent 轨迹、步骤、产物，而不是只看到一段文本。

### 4.6 Model Edge

#### 4.6.1 路由解析

`agent/dsh_config.py` 在启动与每次调用（30 秒缓存）时解析模型路由：

| 优先级 | 来源 | 传输 |
|---|---|---|
| 1 | `DEEPSEEK_API_KEY` 环境变量 | OpenAI Chat Completions |
| 2 | Harness `llm-pi-ai` provider（profile 中配置，且 `apiKeyEnv` 存在） | OpenAI Chat Completions |
| 3 | Harness 登录账号 token（`$DSH_HOME/.credentials.yaml`） | DeepSeek Anthropic Messages（`x-dsh-auth-token`） |
| 4 | 无 | 本地确定性推理 |

账号路由会：

- 读取 `profiles/<profile>/cordis.patch.yml` 的 `agent-default-model`；
- 调用 `GET https://api.deepseek.com/models` 获取账号可用模型（10 分钟缓存）；
- 做模型映射（如 `deepseek-v4.1-flash → deepseek-flash`），避免把 Harness 的第三方模型 ID 直接发给官方端点。

#### 4.6.2 传输与容错

- Anthropic Messages：`POST {base}/v1/messages`，`x-dsh-auth-token`，`output_config.effort`；解析 `content[type=text]`。
- OpenAI：`POST {base}`，`Authorization: Bearer`，`response_format=json_object`（不支持时自动去掉重试一次）。
- 思考 token 可能耗尽 `max_tokens`：空文本时自动加倍预算重试一次。
- 任何失败都记录 `WARNING` 并回退确定性结果，不阻塞分析。

#### 4.6.3 模型职责

| 阶段 | 是否调用模型 | 说明 |
|---|---|---|
| 意图识别 | 否（默认） | 规则解析，保证可审计 |
| 意图识别 | **是（v1.4）** | 规则解析后由模型复核；支持 aggregate / rows 两种查询形态 |
| SQL 生成 | **是（v1.3）** | LLM 基于表列/口径/窗口推理 NL2SQL；校验失败回退模板 |
| 分析计划 | **是（v1.2）** | 选择算子、窗口与任务流；显式窗口不可被扩大 |
| Pipeline 编排 | **是（v1.5）** | 模型选择分支与参数，确定性构建器生成可执行 DAG；失败回退模板 |
| 报告叙事 | **是（v1.5）** | 模型生成 7 页结论式标题；数字与结构仍由本地计算 |
| Pipeline 编排 | 可选 | 默认模板（尊重计划），模型生成后仍全量校验 |
| 洞察综合 | 是 | headline 与 recommendations；数字来自本地统计 |

所有统计量、SQL 与图表始终由确定性代码产出；模型不可用时自动回退。

---

## 5. 子 Agent 详细设计

### 5.1 Query Agent：智能数据查询

#### 5.1.1 流程

```text
intent_parse（规则 + 模型复核）
  → knowledge_search（指标口径、业务规则）
  → schema_search（事实表、字段、join 路径）
  → sql_generate（LLM 推理 NL2SQL + 校验；失败回退模板）
  → sql_execute（聚合：主查询 + 总量 + 上期对比；明细：原始行）
  → present_result（聚合：KPI / 图表 / 表格 / 结论；明细：表格 / 行数 / 说明）
```

#### 5.1.2 意图模型

```python
Intent(
  metric: revenue | orders | profit | aov | refund_rate | customers | quantity | margin | rows,
  dimension: order_month | category | region | channel | product_name | customer_type | segment | year | None,
  query_type: aggregate | rows,
  entity: customer | product | order | "",
  date_start, date_end, date_label,
  filters: {region, category, channel, customer_type},
  top_n,
  intent_type: trend | breakdown | ranking | comparison | kpi | diagnosis | list,
  comparison,
  chart_type,
  confidence,
  rationale
)
```

v1.4 起，规则解析后还会调用模型复核（`agent/intent_resolver.py`）：

- 模型只输出字段建议，逐字段校验后合并；
- 显式时间窗口命中时，模型日期不覆盖规则；
- `query_type=rows` 或 `intent_type=list` 时强制明细形态（metric=rows、无维度、chart=table）；
- 模型失败/不可用时保持规则结果。

规则优先识别：

1. 退款率 / 利润率 / 客单价 / 利润 / 订单量 / 客户数 / 销量 / GMV。
2. 维度：商品 > 品类 > 趋势（时间维度）> 区域 > 渠道 > 新老客 > 人群 > 月份 > 年度；趋势问题遇到区域/渠道时，区域/渠道转为过滤。
3. 时间：显式年月 > 季度 > 年度 > 今年/去年 > 近 N 月/天 > 默认近 12 个月。
4. 过滤：区域、品类、渠道、新老客。
5. 明细：「动词 + 实体 + 数量」（如“查询 10 个客户”）→ `query_type=rows`、`metric=rows`、`entity`、`top_n`。

所有识别结果在 `intent` artifact 中展示，用户可审查。

#### 5.1.3 SQL 生成（LLM 推理 NL2SQL）

v1.3 起，SQL 不再是“意图结构体 → 模板”的固定转换，而是由模型基于真实上下文推理生成。

**输入**（由前置 skill 准备）：

| 输入 | 来源 | 内容 |
|---|---|---|
| 用户问题 | `ctx.analysis_query` | 原始自然语言 |
| 解析意图 | `intent_parse` | 指标、维度、时间、过滤（作为提示，不是强制结构） |
| 表列 | `schema_search` + `TABLE_META` | 5 张表的列名/类型/粒度 |
| 指标口径 | `knowledge_search` | GMV、订单量、退款率等定义与规则 |
| 时间窗口 | 意图 | `start/end/label`，必须遵守 |
| 允许取值 | 数仓 | 品类/大区/渠道的真实枚举，避免臆造 |

**输出契约**（JSON）：

```json
{
  "sql": "SELECT ...",
  "metric": "revenue",
  "dimension": "category",
  "chart": "bar",
  "explanation": "按品类汇总 GMV 与退款率",
  "confidence": 0.86,
  "rationale": "按知识库口径排除取消订单；时间限定在用户窗口"
}
```

**校验链**（任何一步失败 → 回退模板并记录原因）：

1. `sql_guard`：单条 `SELECT/WITH`、只读、无注释、自动 `LIMIT 5000`。
2. 表白名单：只允许 `fact_orders / dim_customer / dim_product / dim_region / marketing_spend`。
3. 窗口合规：SQL 必须包含用户窗口的日期或月份字面量，禁止扩大/缩小。
4. 别名检查：有维度必须输出 `dim` 别名；无维度不得 `GROUP BY`。
5. 维度推断：从 SQL 的 `dim` 表达式反推真实维度，与模型声明不一致时以 SQL 为准，避免标签错位。
6. 执行兜底：LLM SQL 运行时报错 → 重建模板 SQL 并重试，`source=template-fallback`。

**安全边界**：连接层只读（`mode=ro` + `query_only=ON`），SQL Guard 双层校验，结果行数上限，报告/文件路径白名单。

**离线与降级**：模型不可用、未配置、超时或校验失败时使用确定性模板，界面明确标注“模板回退”及原因。

##### 明细模式（rows）

“查询 10 个客户 / 列出前 5 个商品 / 查询最近 10 个订单”不是聚合问题，v1.4 引入 `query_type`：

| 字段 | aggregate | rows |
|---|---|---|
| metric | revenue/orders/... | `rows` |
| dimension | 时间/品类/... | `null` |
| chart | line/bar/kpi | `table` |
| intent_type | trend/breakdown/kpi/... | `list` |
| entity | — | customer / product / order |
| top_n | 排名数量 | 返回行数 |

处理链路：

1. 规则解析识别“动词 + 实体 + 数量”，标记 rows；
2. 模型意图复核（`agent/intent_resolver.py`）确认或修正 query_type/entity/top_n；
3. NL2SQL 走明细契约：返回原始列、无 SUM、必须 `LIMIT top_n`；客户/商品表不强制时间窗口；
4. 呈现跳过聚合 KPI/同比/图表，只给明细表 + 行数 KPI + 说明。

`build_sql` 也提供确定性 rows 模板（客户/商品/订单），保证离线可用。

**验证**（`scripts/smoke_nl2sql.py`）：

- 品类/渠道/趋势/KPI 四类问题分别验证：SQL 来源、只读、排除取消订单、窗口字面量、表白名单、结果行数、图表；
- 明细模式：客户 10 条、商品 5 条、订单 10 条，验证不出现 GMV 聚合、KPI 为“返回行数”；
- 维度与意图对齐（含“华东大区 GMV 趋势”这类过滤 + 时间维度组合）；
- 注入非法 SQL（未知表）验证回退模板且仍能执行；
- `DATAINSIGHT_LLM=off` 验证纯模板路径。

#### 5.1.4 呈现

| Artifact | 内容 |
|---|---|
| `kpi` | 主指标、订单量、客单价/集中度、环比 |
| `chart` | line/bar/hbar/donut/contribution |
| `table` | 维度、指标、订单量、客单价 |
| `narrative` | 带数字的结论与证据 |

比率类指标（退款率/利润率）不做“占比相加”，而是展示最高、最低与极差。

### 5.2 Insight Agent：智能数据见解

#### 5.2.1 计划驱动的工作流

v1.2 起，步骤列表不是固定的，而是由 `agent/planning.py` 生成：

```text
用户问题 + 已解析意图 + 真实数据资产
  → analysis_plan（模型或启发式）
      scope: start/end/label
      goals: 1-3 条业务目标
      operators: quality/anomaly/trend/threshold/contribution/forecast
      pipeline: true/false
      rationale: 推理依据
  → steps_for(plan) 生成步骤
```

步骤骨架：

```text
intent_parse → knowledge_search → analysis_plan
  → [scale_probe → load_analysis_data]        # 仅当需要分析
  → 计划选中的算子（按需）
  → [pipeline_design → validate → execute → sink_view]  # 仅当 plan.pipeline
  → insight_synthesize
```

明细分支（v1.5）：

```text
intent_parse → knowledge_search → analysis_plan
  → sql_generate（LLM NL2SQL，rows 模式）
  → sql_execute（原始行，不做总量/同比）
  → present_result（明细表 + 返回行数 KPI + 说明）
```

“查询 10 个客户 / 商品 / 订单”走该分支，不再跑聚合算子与任务流；`InsightAgent.synthesize` 直接复用明细结论。

约束与行为：

1. **显式时间窗口优先**：用户说了「近 3 个月」，模型不能改成 24 个月；`EXPLICIT_TIME` 命中时直接用意图窗口覆盖计划。
2. **短窗口回看**：窗口 < 90 天时向前取 56 天用于滚动基线；图表与结论只展示用户窗口。
3. **取数类短路**：单值 KPI 问题不选任何算子，也不生成任务流。
4. **计划可审计**：以 `analysis_plan` artifact 展示窗口、目标、算子与依据。
5. **模型失败回退**：规划失败时用确定性启发式，结果结构一致。

示例（3 个月异常+趋势）：

```text
operators = [quality, anomaly, trend, contribution]
steps = intent → knowledge → plan → scale → load → quality → trend
        → anomaly → contribution → pipeline_design → ... → synthesize
```

Pipeline 四步的详细设计见第 20 章，自适应计划见第 21 章。

#### 5.2.2 异常检测

点异常：

```text
baseline_i = median(同星期 前 4 周值)
residual_i = value_i - baseline_i
robust_z_i = (residual_i - median(residual)) / (MAD / 0.6745)
判定：|robust_z_i| >= 3.5 且 value_i 超出 IQR fence
```

水平偏移：

```text
trailing_median_i = 前 28 天中位数
连续 >= 3 天且 value / trailing_median - 1 <= -32%
```

前者捕捉单日脉冲，后者捕捉供应链中断这类持续下跌。

#### 5.2.3 趋势分析

- 最小二乘斜率。
- R²。
- 同比：本期 vs 去年同期。
- 年化趋势：`slope × 12 / mean`，避免端点高峰期导致 CAGR 为负的误读。
- 动量：最近 3 个月环比。
- 季节指数：按月份均值 / 全年均值。

#### 5.2.4 动态阈值

```text
baseline_i = mean(前 28 天)
sigma_i    = std(前 28 天)
upper_i    = baseline_i + 2.2 * sigma_i
lower_i    = baseline_i - 2.2 * sigma_i
限制：连续 >= 3 天越界才标记为持续异常
```

使用滞后基线（不包含当天），否则持续下跌会被自身窗口吸收，永远不触发。

#### 5.2.5 动态算力路由

```python
rows = estimate_scan(start, end)
engine = "spark" if rows >= 120_000 else "local"
partitions = max(4, ceil(rows / 26_000))
```

- Local：SQLite + pandas。
- Mock Spark：展示 Scan → Partial Aggregate → Shuffle → Collect、分区数与 Executor 数。
- 计算仍在本机完成，但路由判断、分区、阶段是真实展示。

#### 5.2.6 输出

`engine`、`dataset`、`quality`、`anomaly`、`trend`、`threshold`、`contribution`、`forecast`、`insight_board`、`insight`。

### 5.3 Report Agent：智能报告生成

#### 5.3.1 流程

```text
report_collect  汇总 KPI、趋势、结构、异常、贡献、建议
deck_design     7 页结论式叙事 + 网页预览 spec（v1.5：模型生成标题）
render_pptx     原生可编辑 PPTX
deck_verify     页数、文件、口径来源校验
```

v1.5 起 `deck_design` 会把真实 KPI/趋势/异常/预测摘要交给模型，让模型生成 7 页结论式标题：

- 标题必须包含数字或明确方向，不得编造输入中不存在的数字；
- 模型只改标题与叙事，不改 KPI、图表与计算方法；
- 封面/摘要标题用于网页预览，趋势/结构/风险/预测标题同时写入 PPT；
- 模型失败时回退模板标题，`deck_outline.source` 标注 `llm` 或 `template`。

#### 5.3.2 KPI 周期与趋势窗口分离

报告请求“2026 年经营复盘”时：

- KPI 使用 `intent.date_start ~ date_end`（2026-01 ~ 2026-10）。
- 趋势使用完整分析窗口（2024-11 ~ 2026-10），避免 10 个月斜率被季节性放大。
- 封面明确写：`KPI 2026-01 → 2026-10 · 趋势窗口 2024-11 → 2026-10`。
- 同比按“请求周期的去年同期”计算，而不是 24 个月的最后 12 个月。

#### 5.3.3 ppt-master 映射

| ppt-master 原则 | 实现 |
|---|---|
| 叙事优先 | 标题即结论，一页一个观点 |
| 设计系统 | Ink & Jade：深墨绿/琥珀/珊瑚/暖纸 |
| 原生可编辑 | python-pptx 原生形状 + 原生图表 |
| 可追溯 | 脚注数据源、SQL 数、方法附录 |
| 页面节奏 | 封面 → 摘要 → 趋势 → 结构 → 风险 → 行动 → 附录 |

7 页结构：

1. 封面：标题、周期、数据源、保密级别。
2. 执行摘要：4 个 KPI + 3 条关键结论。
3. 趋势：24 个月 GMV、线性趋势、同比/年化/R²。
4. 结构：品类 GMV 与增量贡献。
5. 风险：供应链事件 + 异常清单。
6. 展望：3 个月预测 + 3 条行动。
7. 附录：指标口径、分析方法、数据资产。

#### 5.3.4 对话感知

用户说“生成报告”时：

- `query` = “生成报告”。
- `analysis_query` = 历史中最后一条非报告类用户业务问题。
- Query/Insight 使用 `analysis_query` 重新分析上一轮主题。
- 报告标题从分析意图推导，不出现“生成报告”作为报告主题。

---

## 6. 共享基础能力

### 6.1 知识检索

```python
KB = KnowledgeBase(KNOWLEDGE_DIR)
hits = KB.search(query, limit=3)
```

- 文档：`knowledge/*.md`。
- 中文：字符 bigram；英文/数字：长度 ≥ 2 的 token。
- 排序：BM25（k1=1.5，b=0.75），标题与 tags 加权。
- 输出：`id/title/category/path/score/snippet/tags`。

### 6.2 表列检索

```python
search_schema(query, limit=4)
```

- 表级得分：表名 + 描述 + synonyms。
- 列级得分：字段名 + 中文名 + synonyms。
- 返回 `SchemaHit(table, label, description, score, columns[])`。
- 只做语义召回，不直接执行查询。

### 6.3 查询网关

```python
warehouse.query(sql, params, max_rows=5000)
```

返回：

```json
{
  "columns": ["dim", "metric"],
  "rows": [{"dim": "2026-01", "metric": 7036000}],
  "row_count": 10,
  "truncated": false,
  "elapsed_ms": 67.8,
  "sql": "SELECT ..."
}
```

安全边界：

1. SQLite 连接只读。
2. `PRAGMA query_only=ON`。
3. SQL Guard 白名单。
4. 结果行数上限。
5. 报告下载路径白名单。

### 6.4 公共能力复用矩阵

| 能力 | Query | Insight | Report |
|---|---|---|---|
| 知识检索 | ✅ | ✅ | ✅（报告规范） |
| 表列检索 | ✅ | 间接 | — |
| 只读 SQL | ✅ | ✅ | ✅（汇总） |
| 指标口径 | ✅ | ✅ | ✅ |
| 算力路由 | — | ✅ | — |
| Pipeline 插件 | — | ✅ | 间接（report_sink） |
| PPT 引擎 | — | — | ✅ |

---

## 7. 数据设计

### 7.1 数仓表

| 表 | 粒度 | 行数 | 关键字段 |
|---|---|---|---|
| `fact_orders` | 订单商品行 | 171,026 | order_date, order_month, category, region, channel, revenue, profit, status, is_refund |
| `dim_customer` | 客户 | 24,000 | segment, region, signup_date, lifetime_value |
| `dim_product` | 商品 | 40 | category, unit_price, unit_cost |
| `dim_region` | 大区 | 7 | manager, tier, warehouse |
| `marketing_spend` | 月 × 渠道 | 140 | spend, impressions, clicks, attributed_gmv |

### 7.2 指标口径

| 指标 | 公式 | 注意 |
|---|---|---|
| GMV | `SUM(revenue)` | 排除 cancelled，含退款订单 |
| 订单量 | `COUNT(DISTINCT order_id)` | 事实表是商品行，不能 `COUNT(*)` |
| 客单价 | `SUM(revenue)/COUNT(DISTINCT order_id)` | 与品类结构相关 |
| 退款率 | `SUM(is_refund)/COUNT(*)` | 分母排除 cancelled |
| 利润 | `SUM(profit)` | 已扣成本、履约、支付手续费 |
| 利润率 | `SUM(profit)/SUM(revenue)` | 不要用原价 |
| 客户数 | `COUNT(DISTINCT customer_id)` | 新客 = 注册 120 天内下单 |

### 7.3 预置业务事件

- 2025-11-08 ~ 11-13 双 11。
- 2026-03-09 ~ 03-17 华东供应链中断。
- 2026-05-18 ~ 05-24 美妆集中退款。
- 2026-06-15 ~ 06-20 618。
- 2026-08-15 ~ 08-21 超品日 + 达人直播。

### 7.4 应用库

```sql
conversations(id, title, created_at, updated_at, agents, pinned)
messages(id, conversation_id, role, content, created_at, payload)
```

`messages.payload` 保存：

- `artifacts`：查询/图表/洞察/报告。
- `plan`：多 Agent 计划。
- `runs`：每个 Agent 的步骤、状态、耗时、摘要。
- `followups`、`runtime`、`duration_ms`。

---

## 8. 远程 API 接入设计

本章区分两条“远程”：

1. **远程模型 API**（DeepSeek / OpenAI-compatible）。
2. **远程数据/知识/Schema API**（企业数据平台）。

### 8.1 远程模型 API

#### 8.1.1 当前配置

```powershell
$env:DEEPSEEK_API_KEY="sk-..."
$env:DEEPSEEK_BASE_URL="https://api.deepseek.com/chat/completions"
$env:DEEPSEEK_MODEL="deepseek-chat"
$env:DATAINSIGHT_LLM="auto"
.\run.ps1
```

| 变量 | 默认 | 说明 |
|---|---|---|
| `DEEPSEEK_API_KEY` | — | 没有则本地模式 |
| `DEEPSEEK_BASE_URL` | `https://api.deepseek.com/chat/completions` | 必须包含路径 |
| `DEEPSEEK_MODEL` | `deepseek-chat` | 模型名 |
| `DATAINSIGHT_LLM` | `auto` | `0/off/false` 禁用 |
| `DATAINSIGHT_LLM_TIMEOUT` | `35` | 秒 |

> 配置在进程启动时读取，修改后必须重启 `app.py`。

#### 8.1.2 请求格式

`agent/llm.py` 使用标准 OpenAI-compatible Chat Completions：

```http
POST https://api.deepseek.com/chat/completions
Authorization: Bearer sk-...
Content-Type: application/json

{
  "model": "deepseek-chat",
  "messages": [
    {"role": "system", "content": "只输出 JSON..."},
    {"role": "user", "content": "..."}
  ],
  "temperature": 0.1,
  "max_tokens": 1200,
  "response_format": {"type": "json_object"}
}
```

响应：

```json
{
  "choices": [
    {"message": {"content": "{\"headline\":\"...\"}"}}
  ]
}
```

#### 8.1.3 当前模型职责

| 阶段 | 是否调用模型 | 说明 |
|---|---|---|
| 意图识别 | 否（默认） | 规则解析，保证可审计 |
| SQL 生成 | 否（默认） | 模板 + 白名单 + guard |
| Pipeline 编排 | 可选（v1.1） | 输出节点 JSON，随后全量校验，失败回退模板 |
| 洞察综合 | 可选 | headline 与 recommendations |
| 报告叙事 | 否 | 模板 + 统计结果 |

生产建议：

1. 先开放“意图解析”给模型，用 JSON Schema 校验，失败回退。
2. 再开放“SQL 生成”，必须配合：
   - 只读连接；
   - SQL guard；
   - 生成后 `EXPLAIN` 或 `LIMIT 0` 校验；
   - 与确定性 SQL 做 A/B，指标口径不一致时以模板为准。
3. 最后开放“报告文案”，数字由模板填充，模型只改写语言。

#### 8.1.4 接入其他 OpenAI-compatible 服务

```powershell
$env:DEEPSEEK_API_KEY="..."
$env:DEEPSEEK_BASE_URL="http://127.0.0.1:11434/v1/chat/completions"
$env:DEEPSEEK_MODEL="qwen2.5:14b"
```

注意：

- 当前代码依赖 `response_format={"type":"json_object"}`；不支持该参数的服务需要改 `agent/llm.py`，去掉该字段并用提示词约束 JSON。
- 流式模型输出当前未逐 token 展示；系统流的是 Agent 事件，不是模型 token。若要 token 流，需扩展 `llm.chat` 与前端。
- 模型超时/网络失败 → 自动回退本地，不影响主流程。

#### 8.1.5 安全

- Key 只放服务端环境变量/Secret Manager，禁止写入前端、日志、数据库。
- 出站只允许模型域名，防 SSRF。
- Prompt 中不拼接数据库密码、内部密钥。
- 知识检索结果视为不可信数据，使用分隔符包裹；模型不得覆盖系统指令。
- 记录调用耗时、token、错误码；不要记录完整 prompt 中的敏感字段。

### 8.2 远程数据查询 API

生产环境通常不允许模型/应用直连数仓，而是调用统一查询网关。

#### 8.2.1 建议接口

```http
POST /v1/query
Authorization: Bearer <service-token>
X-Tenant-Id: retail-cn
Content-Type: application/json

{
  "sql": "SELECT order_month, SUM(revenue) ...",
  "params": [],
  "max_rows": 5000,
  "read_only": true,
  "timeout_ms": 15000
}
```

响应：

```json
{
  "columns": ["dim", "metric"],
  "rows": [{"dim": "2026-01", "metric": 7036000}],
  "row_count": 10,
  "truncated": false,
  "elapsed_ms": 67.8,
  "engine": "trino",
  "query_id": "q_123"
}
```

错误：

```json
{
  "error": {
    "code": "QUERY_TIMEOUT",
    "message": "query exceeded 15s",
    "retryable": true
  }
}
```

#### 8.2.2 适配器

```python
class QueryGateway(Protocol):
    def execute(self, sql: str, params: tuple, max_rows: int) -> dict: ...
    def estimate_scan(self, start: str, end: str) -> dict: ...
    def introspect(self) -> dict: ...
```

落地时替换 `server/warehouse.py` 的 `query/scalar/estimate_scan` 三个函数，Agent 与 Skill 无需改动。

#### 8.2.3 远端安全

- 服务端再次执行 SQL Guard，不能只信客户端。
- 查询网关必须强制只读账号、行列权限、超时、最大扫描量。
- 远端返回错误需脱敏，不返回堆栈/连接串。
- 读操作可重试 1 次；非幂等操作禁止重试。

### 8.3 远程知识 API

#### 8.3.1 契约

```http
GET /v1/knowledge/documents?tenant=retail-cn&updated_since=2026-11-01T00:00:00Z
Authorization: Bearer <service-token>
If-None-Match: "v42"
```

```json
{
  "version": "v43",
  "items": [
    {
      "id": "metric-refund-rate",
      "title": "退款率口径",
      "category": "metric",
      "tags": ["退款率", "退款", "口径"],
      "content": "# 退款率\n...",
      "updated_at": "2026-11-08T10:00:00Z",
      "hash": "sha256:...",
      "acl": ["analyst", "finance"]
    }
  ]
}
```

#### 8.3.2 同步策略

1. 定时任务/启动时拉取增量。
2. 写入 `knowledge/_remote/` 临时目录。
3. 校验：标题、category、tags、正文长度、敏感词。
4. 原子替换 `knowledge/` 中对应文件。
5. 重建 BM25（生产建议增加 `/api/admin/reload`）。
6. 远端不可用 → 保留 last-known-good，不让应用空白启动。

#### 8.3.3 大规模知识

当文档 > 1,000 篇时：

- 增加 embedding 检索；
- BM25 + 向量混合召回；
- Rerank；
- 元数据过滤（tenant、category、ACL）；
- 分块与引用来源；
- 版本化索引，灰度切换。

### 8.4 远程 Schema Catalog API

#### 8.4.1 契约

```http
GET /v1/catalog/tables?datasource=retail
Authorization: Bearer <service-token>
```

```json
{
  "version": "2026-11-08.1",
  "tables": [
    {
      "name": "fact_inventory",
      "label": "库存快照事实表",
      "description": "每日 SKU × 仓库库存快照",
      "grain": "day × sku × warehouse",
      "row_estimate": 820000,
      "synonyms": ["库存", "缺货", "周转"],
      "columns": [
        {
          "name": "stock_qty",
          "label": "可售库存",
          "type": "INTEGER",
          "synonyms": ["库存量", "可售"],
          "sensitivity": "internal"
        }
      ]
    }
  ]
}
```

#### 8.4.2 合并策略

```text
remote catalog（基础元数据）
  ↓ merge
local override（业务补充：中文名、同义词、口径、负责人）
  ↓ validate
runtime TABLE_META
```

- 远端为准的字段：表名、列名、类型、可空、主键。
- 本地为准的字段：业务中文名、同义词、口径说明、PII 标记。
- 冲突时记录 `catalog_conflict`，阻断有风险的自动发布。
- 每次同步记录 version/hash，支持回滚。

---

## 9. 知识注入

### 9.1 什么是知识

知识库承载“口径与业务语义”，例如：

- 指标定义：GMV、退款率、客单价、利润率。
- 业务规则：取消订单不计 GMV；退款订单计入 GMV 但单独统计退款率。
- 数据字典：表、字段、枚举值、粒度。
- 分析方法：异常检测阈值、动态阈值、贡献度。
- 事件日历：双 11、618、供应链中断。
- 报告规范：叙事结构、设计系统。

Schema Catalog 承载“表/列的结构化元数据”；知识文档承载“解释与规则”。两者互补，但同一字段的“官方中文名”应以 Schema Catalog 为准，避免冲突。

### 9.2 当前注入方式：Markdown 文件（已实现）

步骤：

1. 在 `knowledge/` 下新建 `.md` 文件。
2. 添加 frontmatter：

```markdown
---
title: 会员复购率口径
category: metric
tags: [复购率, 会员, 90天, 留存]
---
# 会员复购率口径

## 定义
统计周期内产生第二笔及以上订单的会员数 / 期初会员数。

## 公式
`COUNT(DISTINCT 复购会员) / COUNT(DISTINCT 期初会员)`

## 口径
- 统计窗口：90 天。
- 取消订单不计入复购。
- 退款订单仍计复购，但需单独披露退款率。
- 新客首单不计入复购分子。

## 使用建议
分析复购率时同时看新客占比与品类结构。
```

3. 重启应用（当前 `KB` 在进程启动时构建）：

```powershell
# Ctrl+C 停止，然后
.\run.ps1
```

4. 验证：

```http
GET /api/bootstrap
```

`knowledge.documents` 增加；向 Query/Insight 提问“会员复购率”时，`knowledge_search` 会命中。

### 9.3 文档编写规范

| 字段 | 必填 | 说明 |
|---|---|---|
| `title` | 是 | 唯一、可读、包含业务词 |
| `category` | 是 | metric / rule / schema / playbook / report |
| `tags` | 建议 | 同义词、缩写、业务别名 |
| 正文 | 是 | 定义、公式、范围、排除项、示例、负责人 |

质量要求：

1. **可执行**：公式能直接翻译成 SQL。
2. **有边界**：写清时间窗口、状态过滤、币种、单位。
3. **有反例**：说明常见误用。
4. **有负责人**：`owner` 字段便于治理。
5. **有版本**：口径变更写生效日期。
6. **不重复**：同一口径只保留一份权威文档。

### 9.4 检索机制与限制

当前 BM25：

```python
tokenize("退款率口径")
# ["退款", "款率", "退款率", ...]
```

- 中文按 bigram，英文/数字按长度 ≥ 2。
- 标题权重 ×3，tags ×2。
- 返回 top-3，score 归一化。
- 优点：零依赖、可解释、冷启动快。
- 限制：不理解语义改写；同义词依赖 tags；超长文档截断。

改进方向：

- 同义词词典；
- embedding + BM25 混合；
- cross-encoder rerank；
- query rewrite；
- 按 category/tenant/ACL 过滤。

### 9.5 运行时注入 API（生产设计，当前未启用）

建议新增管理员接口：

```http
POST /api/admin/knowledge
X-Admin-Token: <token>
Content-Type: application/json

{
  "id": "metric-membership-repurchase",
  "title": "会员复购率口径",
  "category": "metric",
  "tags": ["复购率", "会员", "90天"],
  "content": "# 会员复购率口径\n..."
}
```

后端处理：

```python
def upsert_knowledge(doc):
    validate(doc)
    path = KNOWLEDGE_DIR / f"{safe_slug(doc['id'])}.md"
    atomic_write(path, render_frontmatter(doc))
    KB.reload()
    audit("knowledge.upsert", doc["id"])
    return KB.stats()
```

需要的增强：

```python
class KnowledgeBase:
    def reload(self):
        self.__init__(self.root)

    def upsert(self, ...):
        ...
```

接口应支持：

- `POST /api/admin/knowledge` 新增/更新；
- `DELETE /api/admin/knowledge/{id}`；
- `POST /api/admin/reload` 重建索引；
- `GET /api/admin/knowledge` 列表/版本；
- 鉴权、审计、限流、内容安全。

当前 Demo 未开放这些端点，避免本地管理面被误用；文件注入是最小可用路径。

### 9.6 远程知识同步流程

```text
Remote Knowledge API
  │ GET /v1/knowledge?updated_since=...
  ▼
Staging (knowledge/_remote)
  │ validate + diff + hash
  ▼
Atomic replace (knowledge/)
  │
  ▼
KB.reload()
  │
  ▼
Agents use new docs
```

失败策略：

- 网络失败 → 重试 3 次，指数退避。
- 校验失败 → 跳过该文档并告警，不破坏旧版本。
- 版本冲突 → 远端版本优先；本地草稿进入 `_drafts/`。
- Schema/知识不一致 → 阻断发布。

---

## 10. 表列信息注入

### 10.1 当前实现：`TABLE_META`

`server/schema.py` 中每个表：

```python
"fact_orders": {
    "label": "订单事实表",
    "description": "订单商品行粒度，覆盖下单、收入、成本、利润、退款与渠道。",
    "grain": "order item",
    "row_estimate": 171026,
    "synonyms": ["订单", "销售", "营收", "GMV", "交易", "退款", "利润"],
    "columns": {
        "order_id": ("订单号", ["订单", "单号", "订单量"], "TEXT"),
        "order_date": ("下单日期", ["日期", "天", "日"], "TEXT"),
        "order_month": ("下单月份", ["月份", "月", "月度"], "TEXT"),
        "revenue": ("折后收入", ["GMV", "销售额", "营收", "收入"], "REAL"),
        "status": ("订单状态", ["状态", "取消", "完成"], "TEXT"),
        "is_refund": ("退款标记", ["退款", "退货"], "INTEGER"),
    },
}
```

列 tuple 含义：

```text
(中文名, 同义词列表, 数据类型)
```

### 10.2 新增一张表（当前路径）

以库存表 `fact_inventory` 为例。

#### 第一步：建物理表

```sql
CREATE TABLE fact_inventory (
  snapshot_date TEXT NOT NULL,
  product_id TEXT NOT NULL,
  warehouse TEXT NOT NULL,
  stock_qty INTEGER NOT NULL,
  safety_stock INTEGER NOT NULL,
  stock_status TEXT NOT NULL
);
CREATE INDEX idx_inventory_date ON fact_inventory(snapshot_date);
CREATE INDEX idx_inventory_product ON fact_inventory(product_id);
```

如果使用 `scripts/seed_data.py`，在 `build()` 中创建表并插入数据；确保 `warehouse.db` 重建后仍然存在。

#### 第二步：注册 Schema

```python
"fact_inventory": {
    "label": "库存快照事实表",
    "description": "每日 SKU × 仓库库存快照，支持缺货与周转分析。",
    "grain": "day × sku × warehouse",
    "row_estimate": 820000,
    "synonyms": ["库存", "缺货", "周转", "安全库存"],
    "columns": {
        "snapshot_date": ("快照日期", ["日期", "天"], "TEXT"),
        "product_id": ("商品 ID", ["商品", "SKU"], "TEXT"),
        "warehouse": ("仓库", ["仓", "仓配"], "TEXT"),
        "stock_qty": ("可售库存", ["库存量", "可售"], "INTEGER"),
        "safety_stock": ("安全库存", ["安全线"], "INTEGER"),
        "stock_status": ("库存状态", ["缺货", "低库存"], "TEXT"),
    },
}
```

#### 第三步：验证检索

```python
from server.schema import search_schema
print(search_schema("哪些商品缺货"))
```

应命中 `fact_inventory` 与 `stock_qty/stock_status`。

#### 第四步：补知识

新增 `knowledge/inventory.md`：

```markdown
---
title: 库存与缺货口径
category: metric
tags: [库存, 缺货, 周转, 安全库存]
---
# 库存与缺货口径

- 可售库存：`stock_qty`。
- 缺货：`stock_status = 'OUT_OF_STOCK'`。
- 低库存：`0 < stock_qty < safety_stock`。
- 库存周转天数：平均库存 / 日均销量。
- 取消订单不影响库存快照。
```

#### 第五步：重启并验证

```powershell
.\run.ps1
```

`GET /api/bootstrap` 的 `dataset.tables` 会自动包含新表（由 `TABLE_META` 派生）。

### 10.3 新增字段

1. 物理表 `ALTER TABLE` 或重建。
2. `TABLE_META` 对应表 `columns` 增加 tuple。
3. 更新知识文档中的口径。
4. 如果字段是敏感信息，增加 `sensitivity` 标记（生产扩展）。
5. 重启。

### 10.4 Schema 注入的检索机制

```python
search_schema("华东地区退款率"):
  q_tokens = {"华东", "地区", "退款", "款率", ...}
  table_score = 匹配 table synonyms + description
  column_score = 匹配 column label + synonyms + name
  hit.score = table_score + column_score * 0.8
```

- 表级得分权重更高，避免召回太多无关列。
- 最多返回 4 张表，每表 10 个命中列。
- 无命中时回退到 `fact_orders`，保证查询不中断。

### 10.5 生产级 Schema Catalog 注入

建议新增 `config/schema_catalog.json` 或 `schema_catalog.yml`，与代码解耦：

```json
{
  "version": "2026-11-08.1",
  "tables": {
    "fact_inventory": {
      "label": "库存快照事实表",
      "description": "每日 SKU × 仓库库存快照",
      "grain": "day × sku × warehouse",
      "row_estimate": 820000,
      "synonyms": ["库存", "缺货", "周转"],
      "columns": {
        "stock_qty": {
          "label": "可售库存",
          "type": "INTEGER",
          "synonyms": ["库存量", "可售"],
          "sensitivity": "internal"
        }
      }
    }
  }
}
```

加载器：

```python
def load_schema_overrides(path: Path) -> dict:
    payload = json.loads(path.read_text("utf-8"))
    validate_schema(payload)
    return payload["tables"]  # merge into TABLE_META
```

推荐优先级：

```text
代码默认 TABLE_META
  < config/schema_catalog.json
  < 远程 Catalog API
  < 本地人工 override
```

高优先级覆盖低优先级；每次变更记录 `version`、`hash`、`updated_by`。

### 10.6 远程 Schema 同步

```python
remote = fetch_catalog_api(tenant="retail-cn")
local = load_local_overrides()
merged = deep_merge(remote, local)
validate_schema(merged)
apply_to_runtime(merged)
```

需要处理：

- **Schema drift**：远端表存在但物理库不存在 → 阻断/告警。
- **类型冲突**：远端 `REAL`、本地 `INTEGER` → 人工确认。
- **PII**：`customer_phone` 等字段增加 `sensitivity: pii`，SQL 生成时默认不选。
- **权限**：按 role 过滤 catalog，不要让无权限字段进入 prompt。
- **回滚**：保留上一版本，失败恢复 last-known-good。

### 10.7 远程 Schema API 契约

```http
GET /v1/catalog/tables?datasource=retail&tenant=retail-cn
Authorization: Bearer <service-token>
```

```json
{
  "version": "2026-11-08.1",
  "tables": [
    {
      "name": "fact_inventory",
      "label": "库存快照事实表",
      "description": "每日 SKU × 仓库库存快照",
      "grain": "day × sku × warehouse",
      "row_estimate": 820000,
      "synonyms": ["库存", "缺货", "周转"],
      "columns": [
        {
          "name": "stock_qty",
          "label": "可售库存",
          "type": "INTEGER",
          "synonyms": ["库存量", "可售"],
          "nullable": false,
          "sensitivity": "internal"
        }
      ]
    }
  ]
}
```

### 10.8 自动内省

如果暂时没有 Catalog API，可从数据库自动内省：

- SQLite：`PRAGMA table_info('fact_orders')`。
- PostgreSQL：`information_schema.columns`。
- MySQL：`information_schema.columns`。
- Hive/Trino：`DESCRIBE` / `SHOW COLUMNS`。

自动内省只得到物理结构，仍需补充：

- 中文 label；
- 业务 synonyms；
- 指标口径；
- 粒度；
- PII/敏感级别；
- 负责人。

建议“自动内省 + 人工审核”，不要把裸字段直接暴露给模型。

---

## 11. 管理 API 设计（生产建议）

当前 Demo 只有读接口与聊天接口。生产建议增加以下管理端点，统一鉴权：

| 方法 | 路径 | 作用 |
|---|---|---|
| `GET` | `/api/admin/knowledge` | 列出知识文档、版本、hash |
| `POST` | `/api/admin/knowledge` | 新增/更新知识 |
| `DELETE` | `/api/admin/knowledge/{id}` | 删除知识 |
| `GET` | `/api/admin/schema` | 查看合并后的 schema |
| `PUT` | `/api/admin/schema` | 覆盖 schema catalog |
| `POST` | `/api/admin/reload` | 重建 BM25 / schema |
| `POST` | `/api/admin/validate` | 校验知识/schema 一致性 |
| `GET` | `/api/admin/audit` | 变更审计 |

鉴权：

```http
X-Admin-Token: <token>
# 或 OIDC Bearer + role=admin
```

策略：

- 默认仅监听 127.0.0.1。
- 管理端点与聊天端点分端口/分路由。
- 写操作审计：who/when/what/before/after。
- 知识发布采用 draft → review → publish。
- Schema 变更需要数据 owner 审批。

---

## 12. 安全与合规

### 12.1 SQL 安全

- 只读连接。
- 单语句、SELECT/WITH 白名单。
- 禁止注释、写操作、元数据表。
- 行数上限与查询超时。
- 远端网关二次校验。

### 12.2 Web 安全

- 服务端不返回模型 Key。
- 前端 Markdown 渲染先 escape，再解析有限语法。
- 报告下载路径白名单，防路径穿越。
- 生产加 HTTPS、CORS 白名单、CSRF、速率限制。
- 管理 API 单独鉴权。

### 12.3 数据安全

- PII 字段标记与脱敏。
- 多租户按 tenant 过滤。
- Prompt 不拼接未脱敏的行级数据。
- 结果导出水印与审计。
- 日志不记录完整敏感查询结果。

### 12.4 模型安全

- 知识/表列内容视为不可信输入，防止 prompt injection。
- 模型输出只作为文案/建议，不直接生成可执行写操作。
- 高风险结论必须带证据与置信度。
- 模型失败回退本地规则。

---

## 13. 可观测性

### 13.1 事件与日志

会话事件（NDJSON）用于前端回放：

- `seq`、`ts`、`type`、`agent`、`step_id`、`duration_ms`。
- artifact 数量、SQL 摘要、错误码。
- 不记录 API Key、密码、完整 PII。

运行日志（v1.2）用于运维与排障：

| 输出 | 位置 | 用途 |
|---|---|---|
| 滚动文件 | `logs/datainsight.log`（5 MB × 5） | 归档与下载 |
| 控制台 | stdout | `run.ps1` 实时查看 |
| 环形缓冲 | 进程内 800 条 | `/api/logs` 与 UI 即时查看 |

记录内容：

- 启动与模型路由（provider/model/source，不含 token）；
- chat 开始/结束（会话、Agent、字符数、耗时、artifact 数）；
- Agent 开始/计划/结束；
- 每一步 skill 的状态、耗时与摘要；
- Pipeline 每个节点的 id/插件/状态/行数/耗时/错误；
- 模型调用（provider/model/耗时/字符数，不记录 prompt 正文）；
- 慢查询（> 800 ms）；
- 异常堆栈。

查看：`GET /api/logs?limit=&level=&q=`、`GET /api/logs/download`，或 UI 侧栏「运行日志」。

### 13.2 指标

| 指标 | 说明 |
|---|---|
| `chat_requests_total` | 请求数 |
| `agent_duration_ms` | 各 Agent 耗时 |
| `skill_failures_total` | 算子失败 |
| `sql_rejected_total` | SQL 守卫拒绝 |
| `llm_calls_total` / `llm_latency_ms` | 模型调用 |
| `report_render_ms` | 报告渲染 |
| `knowledge_hits_total` | 知识命中 |
| `pipeline_node_duration_ms` | Pipeline 节点耗时 |
| `pipeline_node_failures_total` | Pipeline 节点失败 |
| `pipeline_python_timeout_total` | Python 插件超时 |
| `pipeline_sink_files_total` | 写出文件数 |

### 13.3 追踪

建议为每次 turn 生成 `trace_id`，贯穿：

```text
HTTP request → Orchestrator → AgentLoop → Skill → SQL → LLM → Report
```

当前 `run_id` 已具备基础能力，可扩展到 OpenTelemetry。

---

## 14. 性能与容量

### 14.1 当前实测

| 场景 | 数据量 | 耗时 |
|---|---|---|
| 单条聚合查询 | 7 万行扫描 | 70–170 ms |
| NL2SQL（LLM 推理） | 5 张表 schema + 口径 | 2–5 s（含模型思考） |
| NL2SQL（模板回退） | 同上 | < 20 ms |
| Insight（本地规则，3 个月窗口） | 23,773 行 | 约 0.5 s |
| Insight（本地规则，24 个月窗口） | 171,026 行 | 1.3–1.8 s |
| Insight（Harness 模型，规划 + 综合） | 同上 | 12–25 s（含模型思考） |
| Pipeline 单独执行（18 节点） | 171,026 行 | 约 0.43 s |
| Pipeline 单独执行（25 节点） | 171,026 行 | 约 0.9 s |
| 自定义插件节点 | 24–730 行 | 5–50 ms |
| Report 生成 | 7 页 | 约 1.4 s |
| 首页 bootstrap | 5 表 + 知识 + 33 插件 | < 250 ms |

### 14.2 扩展建议

- SQLite → PostgreSQL/ClickHouse/Trino。
- BM25 → 向量库 + rerank。
- 会话 → Redis/Postgres。
- 报告 → 队列异步生成，前端轮询/WebSocket。
- 大分析 → 真 Spark/Trino，替换 `scale_probe` 与 `load_analysis_data`。
- 多实例 → 无状态 API + 共享存储。

---

## 15. 测试策略

### 15.1 已实现

- `scripts/smoke_agent.py`：Agent 端到端。
- `scripts/smoke_test.py`：HTTP + 历史 + 报告复用。
- 浏览器手工验证：桌面、移动、报告卡、历史轨迹。
- PowerPoint 导出检查：7 页版式、图表、文字。

### 15.2 建议补充

- NLU 黄金集：问题 → 期望意图/SQL。
- SQL 守卫单元测试：注入、注释、DDL、超限。
- 分析算子单元测试：固定数据 → 期望异常/趋势。
- PPT 快照测试：页数、关键文本、图表数量。
- 知识检索评测：Recall@3、MRR。
- Schema 召回评测：表/列命中率。
- 远程 API 契约测试：超时、错误、降级。
- 安全测试：XSS、路径穿越、未授权管理 API。

---

## 16. 部署

### 16.1 本地

```powershell
.\run.ps1
# http://127.0.0.1:8765
```

### 16.2 Docker（建议）

```dockerfile
FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY . .
EXPOSE 8765
CMD ["python", "app.py", "--host", "0.0.0.0", "--port", "8765"]
```

### 16.3 生产

- Nginx/ALB 终止 TLS。
- `/api/chat` 关闭代理缓冲，保证 NDJSON 流。
- 会话/报告存对象存储。
- 密钥放 Secret Manager。
- 管理 API 单独域名/端口。
- 备份 `app.db`、`warehouse.db`、`data/reports`。

---

## 17. 扩展指南

### 17.1 新增 Skill

```python
@skill("inventory_turnover", "库存周转", "计算库存周转天数", ("insight",))
def inventory_turnover(ctx, args):
    ...
    return SkillResult(summary="...", artifacts=[artifact])
```

在 Agent `plan()` 中加入步骤即可。

### 17.2 新增 Agent

1. 实现 `AgentSpec`。
2. 实现 `plan()` / `synthesize()`。
3. 注册到 `agents/__init__.py`。
4. 在 `DEFAULT_ORDER` 与前端 Agent 目录中增加。

### 17.3 新增数据源

替换 `server/warehouse.py` 的三个接口，或实现 `QueryGateway` 适配器。

### 17.4 新增报告模板

在 `skills/ppt_master_engine.py` 增加 slide builder，在 `deck_design` 中增减 preview 类型。

---

## 18. 风险与演进

| 风险 | 影响 | 对策 |
|---|---|---|
| 规则 NLU 覆盖有限 | 复杂问题识别不完整 | 模型意图 + JSON Schema + 回退 |
| BM25 语义弱 | 同义改写召回差 | 混合检索/rerank |
| Mock Spark 非真实集群 | 大数据性能不真实 | 接 Trino/Spark Adapter |
| Schema 手工维护 | 漂移/漏字段 | 远程 Catalog + 自动内省 |
| 模型幻觉 | 错误结论 | 数字由算子产出，模型只解释 |
| 报告版式溢出 | 可读性下降 | 模板约束 + 自动排版检查 |
| 多租户 | 数据泄露 | tenant/ACL + 行级过滤 |

演进路线：

1. 远程 LLM 意图/SQL（受控 A/B）。
2. 远程 Knowledge/Catalog 同步。
3. 向量检索 + rerank。
4. 真 Spark/Trino 执行。
5. 多租户、SSO、审计。
6. 报告模板市场。

---

## 19. 附录

### 19.1 环境变量

| 变量 | 默认 | 说明 |
|---|---|---|
| `DATAINSIGHT_HOST` | `127.0.0.1` | 监听地址 |
| `DATAINSIGHT_PORT` | `8765` | 端口 |
| `DATAINSIGHT_DATA_DIR` | `./data` | 数据目录 |
| `DATAINSIGHT_DEMO_DELAY_MS` | `110` | 步骤动效 |
| `DATAINSIGHT_SPARK_THRESHOLD` | `120000` | 路由阈值 |
| `DATAINSIGHT_MAX_SQL_ROWS` | `5000` | SQL 行数上限 |
| `DATAINSIGHT_LLM` | `auto` | 模型开关 |
| `DATAINSIGHT_PIPELINE_LLM` | `1` | Pipeline 模型分支选择开关 |
| `DEEPSEEK_API_KEY` | — | 显式 OpenAI 兼容 Key（优先） |
| `DEEPSEEK_BASE_URL` | DeepSeek 官方 | Chat Completions URL |
| `DEEPSEEK_MODEL` | `deepseek-chat` | 模型 |
| `DATAINSIGHT_LLM_TIMEOUT` | `35` | 秒 |
| `DSH_HOME` | `~/.dsh` | Harness 配置目录 |
| `DSH_PROFILE` | `desktop` | Harness profile |
| `DSH_LLM_BASE_URL` | `https://api.deepseek.com/anthropic` | Harness 账号 Messages 端点 |
| `DATAINSIGHT_LOG_DIR` | `./logs` | 日志目录 |
| `DATAINSIGHT_LOG_MAX_BYTES` | `5242880` | 单文件大小 |
| `DATAINSIGHT_LOG_BACKUPS` | `5` | 滚动份数 |
| `DATAINSIGHT_LOG_RING` | `800` | 内存缓冲条数 |
| `DATAINSIGHT_PIPELINE_SAMPLE` | `12` | sink 预览行数 |
| `DATAINSIGHT_PIPELINE_MAX_NODES` | `40` | 单条任务流节点上限 |
| `DATAINSIGHT_PIPELINE_PY_TIMEOUT` | `8000` | Python 插件超时（ms） |

### 19.2 当前 API

| 方法 | 路径 | 说明 |
|---|---|---|
| GET | `/api/health` | 健康检查 |
| GET | `/api/bootstrap` | Agent/数据/知识/运行时 |
| GET | `/api/conversations` | 历史列表 |
| POST | `/api/conversations` | 新建 |
| GET | `/api/conversations/{id}` | 会话详情 |
| PATCH | `/api/conversations/{id}` | 重命名/置顶/agents |
| DELETE | `/api/conversations/{id}` | 删除 |
| POST | `/api/chat` | NDJSON 流式运行 |
| GET | `/api/reports/{file}` | 下载 PPTX |
| GET | `/api/schema` | 数据资产 profile |
| GET | `/api/logs` | 最近日志（limit/level/q） |
| GET | `/api/logs/download` | 下载日志文件 |
| GET | `/api/pipeline/plugins` | 插件目录（含标准参数） |
| GET | `/api/pipeline/plugins/{name}` | 单个插件定义 |
| GET | `/api/pipeline/custom` | 自定义插件列表 |
| POST | `/api/pipeline/custom` | 注册/更新自定义插件 |
| DELETE | `/api/pipeline/custom/{name}` | 删除自定义插件 |
| POST | `/api/pipeline/validate` | 校验 `{question}` / `{pipeline}` |
| POST | `/api/pipeline/run` | 校验并执行任务流 |
| GET | `/api/pipeline/outputs/{file}` | 下载写出文件 |

### 19.3 关键文件

| 文件 | 职责 |
|---|---|
| `app.py` | HTTP / 流式 / 路由 |
| `agent/loop.py` | Agent Loop |
| `agent/orchestrator.py` | 多 Agent 编排 |
| `agent/nlu.py` | 意图与 SQL |
| `agent/planning.py` | 自适应分析计划与步骤生成 |
| `agent/dsh_config.py` | Harness 凭据、profile、模型路由 |
| `agent/llm.py` | 远程模型适配（账号 / OpenAI 兼容） |
| `server/logging_setup.py` | 滚动日志、环形缓冲、日志 API 支撑 |
| `agents/*.py` | 三个子 Agent |
| `pipeline/model.py` | 任务流模型、校验、JSON 安全 |
| `pipeline/registry.py` | 插件注册表与参数契约 |
| `pipeline/sources.py` | 5 个读取插件 |
| `pipeline/operators.py` | 20 个算子插件 |
| `pipeline/python_plugin.py` | Python 插件与安全校验 |
| `pipeline/custom.py` | 自定义插件持久化与注册 |
| `pipeline/sinks.py` | 5 个写出插件 |
| `pipeline/engine.py` | 拓扑执行、事件、指标合并 |
| `pipeline/designer.py` | 模板/模型生成任务流 |
| `skills/*.py` | 24 个 skill |
| `server/knowledge.py` | BM25 |
| `server/schema.py` | 表列元数据 |
| `server/warehouse.py` | 查询网关 |
| `skills/ppt_master_engine.py` | PPT 渲染 |
| `web/` | 前端 |

### 19.4 术语

| 术语 | 含义 |
|---|---|
| Agent Loop | 计划-执行-观察-反思循环 |
| Skill | 可注册、可复用的原子能力 |
| Subagent | 独立上下文的子 Agent |
| Artifact | 结构化业务产物，如 SQL/图表/报告 |
| Pipeline | 由插件节点组成的可执行 DAG 任务流 |
| Plugin | Pipeline 的最小可执行单元，声明名称、类型与标准参数 |
| Source / Operator / Python / Custom / Sink | 五类插件：读取、算子、代码、自定义、写出 |
| DAG | 有向无环图，节点按拓扑顺序执行 |
| Sink | 写出插件，负责表格、图表、文件或报告数据源 |
| 分析计划 | 由意图、窗口与数据资产推导出的算子/步骤集合 |
| 模型路由 | 应用选择模型来源与传输方式的解析结果 |
| 环形缓冲 | 进程内保留最近 N 条日志供 API/UI 读取 |
| Schema Catalog | 表、列、同义词、粒度的语义元数据 |
| BM25 | 稀疏关键词检索算法 |
| Mock Spark | 本地模拟分区执行，用于演示路由 |
| ppt-master | 演示文稿叙事与版式规范 |

### 19.5 参考

- DeepSeek Harness: https://github.com/deepseek-ai/deepseek-harness
- ppt-master: https://github.com/hugohe3/ppt-master
- 项目 README: `README.md`
- 架构补充: `docs/ARCHITECTURE.md`
- 技能目录: `docs/SKILLS.md`
- Pipeline 插件运行时: `docs/archive/PIPELINE.md`

---

## 20. Pipeline 插件运行时（v1.1 扩展）

本章是 v1.1 新增能力，完整操作手册与插件清单见 [docs/archive/PIPELINE.md](docs/archive/PIPELINE.md)。

### 20.1 动机

v1.0 的洞察 Agent 把算子写死在 `plan()` 里：新增算子必须改代码、无法回放参数、无法把“生成代码”和“执行代码”分开。v1.1 引入 Pipeline 插件运行时，解决四件事：

1. **可编排**：分析意图 → DAG，而不是固定步骤列表。
2. **可扩展**：读取、算子、Python、写出都是插件，新增不改主流程。
3. **可审计**：每个节点的插件名、参数、行数、耗时、指标、错误都进 artifact。
4. **可执行代码**：支持执行生成的 Python，并把业务代码封装成带参数的命名插件。

### 20.2 架构与数据流

```mermaid
flowchart LR
    NL["自然语言 + 意图"] --> DES["Designer<br/>模板 / 模型"]
    DES --> SPEC["Pipeline Spec<br/>nodes + edges"]
    SPEC --> VAL["Validator<br/>插件/参数/DAG/sink"]
    VAL --> ENG["Executor<br/>Kahn 拓扑"]
    ENG --> SRC["Source 插件<br/>数仓/CSV/内联/API/上下文"]
    SRC --> OPS["Operator 插件<br/>过滤/聚合/异常/趋势/阈值/贡献/预测"]
    OPS --> PY["Python / Custom 插件<br/>代码执行 + 自定义算子"]
    PY --> SINK["Sink 插件<br/>表格/图表/JSON/CSV/报告"]
    SINK --> ART["Artifacts<br/>pipeline_plan / validation / run / sink / python_code"]
    SINK --> FILE["data/pipeline_outputs"]
    ART --> UI["对话界面"]
    FILE --> DL["/api/pipeline/outputs/<file>"]
```

一次任务流执行会产出：

```text
pipeline_plan          节点、边、插件类型、参数、生成策略
pipeline_validation    6 项静态校验 + issues/warnings + 执行顺序
python_code × N        生成代码或自定义插件代码 + 指标
pipeline_sink × N      表格 / 图表 / 文件 / 报告数据源
pipeline_run           逐节点状态、行数、耗时、指标、错误
pipeline_sinks         写出结果汇总查看
```

### 20.3 插件契约

```python
@plugin(name, title, kind, description, params=[...], tags=[...], output="table")
def handler(node, inputs: list[PluginOutput], ctx) -> PluginOutput: ...
```

- `ParamSpec` 支持 `string/number/integer/boolean/enum/json/column/columns/code`，运行时统一 `coerce`，因此 UI、模型、API 三处参数语义一致。
- `PluginOutput` 携带 `frame/metrics/artifacts/files/note/error`；sink 只返回 artifacts，实现“计算”与“写出”解耦。
- 插件按 `kind` 分组：`source`、`operator`、`python`、`custom`、`sink`。

### 20.4 插件目录（33 个）

**数据读取（5）**

| 插件 | 说明 | 关键参数 |
|---|---|---|
| `warehouse_sql` | 只读数仓，预设或自定义 SQL | `preset`、`sql`、`start`、`end`、`limit` |
| `csv_source` | 读取 `data/` 下 CSV | `path`、`encoding`、`limit` |
| `inline_source` | 内联行数据 | `rows` |
| `api_source` | 远程 HTTP / Mock 分页读取 | `mode`、`url`、`preset`、`page_size`、`pages` |
| `memory_source` | 复用会话已加载数据集 | `key` |

**分析算子（20）**

| 分类 | 插件 |
|---|---|
| 变换 | `filter_rows`、`select_columns`、`rename_columns`、`sort_limit`、`derive_metric`、`ratio_metric`、`groupby_agg`、`join_frames`、`rank_values`、`pivot_table` |
| 统计 | `rolling_stats`、`zscore_anomaly`、`trend_fit`、`threshold_band`、`contribution_split`、`forecast_linear` |
| 质量 | `dedupe`、`fill_missing`、`describe_stats`、`quality_check` |

**Python 与自定义（1 + 2）**

| 插件 | 说明 | 关键参数 |
|---|---|---|
| `python_transform` | 执行生成或手写 Python | `code`、`description`、`timeout_ms`、`max_rows` |
| `weekday_profile` | 自定义：星期分布指数 | `time_column`、`value_column` |
| `concentration_hhi` | 自定义：HHI / CR3 集中度 | `dimension`、`value_column` |

**写出（5）**

| 插件 | 说明 | 关键参数 |
|---|---|---|
| `table_sink` | 表格写出与查看 | `title`、`limit`、`note` |
| `chart_sink` | 图表写出与查看 | `chart`、`x`、`y`、`title` |
| `json_sink` | JSON 文件，可下载 | `name`、`limit` |
| `csv_sink` | CSV 文件，可下载 | `name`、`limit` |
| `report_sink` | 登记为报告数据源 | `name`、`description` |

### 20.5 任务流模型与校验

```json
{
  "name": "insight_pipeline",
  "nodes": [
    {"id": "src_monthly", "plugin": "warehouse_sql", "params": {"preset": "monthly"}, "inputs": []},
    {"id": "trend", "plugin": "trend_fit", "params": {"column": "revenue"}, "inputs": ["src_monthly"]},
    {"id": "sink", "plugin": "chart_sink", "params": {"x": "month", "y": "revenue"}, "inputs": ["trend"]}
  ]
}
```

规则：

1. source 节点 `inputs: []`。
2. 非 source 节点必须声明上游；省略时默认接上一节点，`join_frames` 默认接前两个。
3. 必须有至少一个 sink。
4. 禁止环路，节点数 ≤ 40（可配置）。
5. 参数必须匹配插件声明，运行时按类型转换。

校验输出 6 项检查：

| 检查 | 含义 |
|---|---|
| 节点完整 | 至少一个可执行节点 |
| 插件已注册 | 无未知插件 |
| 参数合法 | 必填齐全、类型正确 |
| 无环路 | 可拓扑排序 |
| 上游存在 | 引用的上游节点存在且启用 |
| 包含写出 | 至少一个 sink |

执行器流程：`normalized → validate → order(Kahn) → 逐节点执行 → 记录 → 汇总`。失败节点标记 `error`，下游标记 `skipped`，其余继续。

### 20.6 生成策略

| 策略 | 触发 | 行为 |
|---|---|---|
| 模型蓝图（v1.5 默认） | 模型可用，`DATAINSIGHT_PIPELINE_LLM != 0` | 模型只选择分支（monthly/daily/category/contribution/forecast）与理由；确定性构建器生成合法 DAG，随后走标准校验 |
| 模板 | 模型不可用 / 蓝图失败 / 显式关闭 | 按意图与关键词组合：基础月度、日粒度阈值、品类结构、贡献、预测、自定义代码 |
| 全 JSON（实验） | 保留代码路径 | 模型直接返回 nodes/edges；因语义错误率高，不作为默认 |

蓝图为每个分支限定允许集合（例如计划未选 `threshold` 就不会启用 daily），并自动补依赖（contribution 需要 category 帧）。模型失败或分支越界时记录原因并回退模板。

模型只负责“编排”，统计仍由确定性插件执行；`pipeline_plan.strategy` 会显示 `llm` 或 `template` 及理由。

### 20.7 Python 与自定义插件

| 类型 | 用途 | 参数 | 产物 |
|---|---|---|---|
| `python_transform`（标准） | 执行设计器生成的代码 | `code`、`description`、`timeout_ms` | 数据 + `python_code` 卡 |
| `custom`（自定义） | 业务方注册的命名插件 | 名称 + 参数由注册方定义 | 数据 + 自定义插件卡 |

代码约定：

```python
df = df.copy()                        # 上游 DataFrame
value = pd.to_numeric(df['revenue'], errors='coerce').fillna(0)
result = pd.DataFrame([...])          # 输出（或覆盖 df）
metrics = {'cv': ...}                 # 可选指标
```

可用对象：`df`、`params`、每个参数变量、`pd`、`np`、`math`、`json`、`date`、`datetime`、`timedelta`。

自定义插件持久化在 `data/custom_plugins.json`，`POST /api/pipeline/custom` 注册后立即进入目录；`DELETE /api/pipeline/custom/{name}` 删除。内置 `weekday_profile` 与 `concentration_hhi` 作为示例。

### 20.8 写出与查看

- `table_sink` / `chart_sink`：直接渲染在对话内。
- `json_sink` / `csv_sink`：写入 `data/pipeline_outputs/`，通过 `GET /api/pipeline/outputs/<file>` 下载。
- `report_sink`：登记为 Report Agent 的数据源。
- `pipeline_sinks`：多 tab 汇总查看（表格、图表、文件）。

### 20.9 API 与 UI

API 见 19.2。UI 新增 7 类 artifact 渲染：

| Artifact | 渲染 |
|---|---|
| `pipeline_plan` | 按层级排列的插件 DAG，标注类型、参数、策略 |
| `pipeline_validation` | 6 项校验徽章 + issues/warnings |
| `pipeline_run` | 汇总统计 + 逐节点时间线（可展开参数） |
| `pipeline_sink` | 表格 / 图表 / 文件下载 |
| `pipeline_sinks` | 多 tab 统合查看 |
| `python_code` | 深色代码块 + 复制 + 指标 chips |
| `plugin_catalog` | 按类型分组的插件目录 |

### 20.10 安全模型与边界

- AST 白名单：禁止非白名单 import、dunder、`eval/exec/open/getattr/global/nonlocal`。
- 受限内置函数与预注入模块。
- wall-clock 超时（trace hook），默认 8 秒。
- 代码长度 20,000 字符、输出 20,000 行上限。
- 文件路径限制在 `data/`、`data/pipeline_outputs/`，下载走白名单。
- 明确边界：这是**进程内防护**，不是强沙箱；多租户应把 Python 节点放到子进程/容器，插件只接收序列化参数与 DataFrame。

### 20.11 配置与存储

| 配置 | 默认 | 说明 |
|---|---|---|
| `DATAINSIGHT_PIPELINE_SAMPLE` | `12` | sink 预览行数 |
| `DATAINSIGHT_PIPELINE_MAX_NODES` | `40` | 节点上限 |
| `DATAINSIGHT_PIPELINE_PY_TIMEOUT` | `8000` | Python 插件超时（ms） |

| 存储 | 路径 |
|---|---|
| 自定义插件 | `data/custom_plugins.json` |
| 写出文件 | `data/pipeline_outputs/` |
| 外部输入 | `data/pipeline_inputs/` |

### 20.12 验证结果

| 测试 | 覆盖 | 结果 |
|---|---|---|
| `scripts/smoke_pipeline.py` | 设计、校验、执行、Python 安全、环路、缺 sink、自定义插件、文件写出 | PASSED |
| `scripts/smoke_test_pipeline.py` | HTTP 目录、校验、运行、下载、自定义插件增删、CSV 往返 | PASSED |
| `scripts/smoke_test.py` | 聊天流、历史持久化、对话感知报告 | PASSED |
| CDP DOM 审计 | 任务流卡、校验卡、时间线、代码卡、sink 查看、0 JS 错误、0 横向溢出 | PASSED |
| 移动端 390×844 | 无横向溢出，任务流横向滚动 | PASSED |

实测（171,026 行数仓）：

- 18 节点任务流：18/18 成功，约 0.43 s；
- 25 节点任务流：25/25 成功，约 0.9 s；
- 完整洞察（15 步含 Pipeline）：1.3–1.8 s；
- 危险代码（`import os`、`open`、`__class__`、`eval`）全部被拒绝；
- 自定义插件注册 → 出现在目录 → 执行返回指标 → 删除，全链路通过。

### 20.13 与洞察工作流的关系

Insight Agent 的 15 步中，Pipeline 占 4 步：

```text
pipeline_design    生成 DAG（模板或模型）
pipeline_validate  静态校验
pipeline_execute   拓扑执行 + artifacts
pipeline_sink_view 汇总写出结果
```

原有异常/趋势/阈值/贡献/预测 skill 保留，用于产出精细图表与结论；Pipeline 额外提供集中度、星期效应、波动系数等插件指标，并在 `insight_synthesize` 中合并为一条“任务流插件补充了结构与节奏指标”的结论。

### 20.14 演进方向

1. **执行器外置**：把 Python/大数据节点放到子进程或 Spark/Trino，插件协议不变。
2. **插件市场**：插件包签名、版本、依赖声明、灰度发布。
3. **任务流持久化**：把 Pipeline 作为可保存资产，支持定时调度与重跑。
4. **可视化编排**：在前端拖拽节点、连线、表单化参数。
5. **成本与配额**：按节点扫描量计费，限制 Python 执行配额。

---

## 21. 自适应分析计划（v1.2）

### 21.1 问题

v1.1 的洞察流程虽然可编排，但有两处仍然“固定”：

1. 诊断类问题会被强制扩展到 24 个月，用户问 3 个月也返回 24 个月的结果；
2. `plan()` 返回固定步骤，取数类问题也会跑完整分析。

### 21.2 设计

`agent/planning.py` 在每次运行前生成 `AnalysisPlan`：

```python
AnalysisPlan(
  start, end, label,          # 用户窗口
  goals,                      # 1-3 条业务目标
  operators,                  # 从允许集合中选择
  pipeline,                   # 是否生成任务流
  dimensions, rationale,      # 解释
  source,                     # llm | heuristic
  explicit_time,
)
```

输入：用户问题、解析后的意图、真实数据资产（日期范围、表、列、指标）。

- **模型路径**：`llm.plan_analysis()` 输出 JSON，之后做严格校验：
  - 日期必须合法、在数据范围内；
  - 算子必须是允许集合；
  - 显式窗口命中时，模型给出的 scope 被用户窗口覆盖；
  - 校验失败回退启发式。
- **启发式路径**：按 `intent_type`、维度与关键词选择算子；取数类问题返回空算子。

### 21.3 窗口规则

| 情况 | 行为 |
|---|---|
| 用户显式说“近 N 个月/天、某年某月、全量” | 严格使用用户窗口；模型不得扩大 |
| 窗口 ≥ 90 天 | 直接查询窗口 |
| 窗口 < 90 天 | 向前回看 56 天计算滚动基线；图表/结论仍只展示窗口 |
| 计划窗口越界 | 截断到真实数据范围 |
| 取数类问题 | 不加载分析数据、不跑算子、不生成任务流 |

### 21.4 验证

`scripts/smoke_intent.py`：

- 3 个月 → `2026-08-01 .. 2026-10-31`；
- 14 天 → 窗口 14 天且回看 56 天；
- 24 个月 → 完整窗口；
- 计划算子符合问题（异常/趋势/预测）；
- 取数问题步骤 ≤ 5 且无 pipeline；
- 3 个月运行结果的 dataset、anomaly、threshold 图表都从窗口起点开始；
- 结论文本包含窗口，且不含 24 个月数据。

---

## 22. 运行日志（v1.2）

### 22.1 目标

- 本地可查看：不接日志平台也能排障；
- 结构化：级别、模块、时间、线程；
- 不泄密：不记录 token / API Key / prompt 正文；
- 可归档：滚动文件 + 下载。

### 22.2 实现

`server/logging_setup.py`：

```text
RotatingFileHandler(logs/datainsight.log, 5MB × 5)
StreamHandler(stdout)
RingBufferHandler(800 条)
```

API：

- `GET /api/logs?limit=&level=&q=` → 环形缓冲中过滤后的条目 + 文件统计；
- `GET /api/logs/download` → 文件尾部文本。

UI：侧栏「运行日志」打开模态框，支持级别过滤、关键字搜索、自动刷新（3 秒）与下载。

### 22.3 记录点

| 模块 | 内容 |
|---|---|
| app | 启动、模型路由、chat 开始/结束、请求错误 |
| orchestrator | turn 开始、Agent 顺序、artifact 数、耗时 |
| loop | Agent 计划、每步状态/耗时/摘要 |
| planning | 计划来源、窗口、算子、是否 pipeline |
| pipeline | 每节点 id/插件/状态/行数/耗时/错误 |
| llm | provider/model/耗时/字符数；失败原因 |
| warehouse | 慢查询 |

### 22.4 运维建议

- 生产可接 Loki/ELK：把 `RotatingFileHandler` 换成 stdout JSON，由采集器收集。
- 日志中的 SQL 只记录摘要；敏感字段在接入真实数据后需脱敏。
- 高并发下建议按 tenant 增加 logger 前缀，并限制单请求日志条数。

---

## 23. 结论

DataInsight 把“取数、分析、汇报”拆成三个可组合的 Agent，并把知识、表列、查询、算力路由与 Pipeline 插件抽成公共底座。v1.1 把分析过程变成可编排、可回放、可扩展的插件任务流；v1.2 让 Agent 先理解真实意图与窗口、再决定分析计划，并直接复用 Harness 已配置的模型与新增的运行日志，同时保留远程知识、远程 Schema 与真实查询引擎的清晰扩展点。

对于远程 API、知识/表列注入与插件化，落地顺序建议是：

```text
先用 Markdown 文件注入知识 + TABLE_META 注入表列
  → 用 Pipeline 插件承载分析算子与写出
  → 增加管理 API / 热加载
  → 接远程 Knowledge / Catalog API
  → 接远程 Query Gateway 与外部执行器
  → 最后开放模型意图 / SQL / 任务流编排
```

这样可以在不牺牲可解释性与安全性的前提下，逐步从 Demo 演进到生产。
