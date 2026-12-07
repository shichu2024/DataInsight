# DataInsight 整体设计（分层架构 v3.3）

| 项目 | 内容 |
|---|---|
| 文档版本 | v3.3 |
| 日期 | 2026-11-27 |
| 状态 | 目标架构设计（Demo v1.7） |
| 代码位置 | `DataInsight` |
| 运行地址 | `http://127.0.0.1:8765`（Demo） |
| 读者 | 产品、架构、ChatBI/查询平台/计算引擎研发、SRE、安全 |
| 关联文档 | [LAYERED_ARCHITECTURE.md](docs/LAYERED_ARCHITECTURE.md)、[LOGICAL_PIPELINE.md](docs/LOGICAL_PIPELINE.md) |

### 版本历史

| 版本 | 日期 | 主要变更 |
|---|---|---|
| v1.0 | 2026-11-08 | 多 Agent 对话入口、NL2SQL、深度洞察、PPT 报告 |
| v1.1 | 2026-11-10 | Pipeline 插件运行时、任务流、33 个插件、写出与查看 |
| v1.2 | 2026-11-10 | 复用 Harness 模型、自适应分析计划、运行日志 |
| v1.3 | 2026-11-11 | NL2SQL 改为 LLM 推理 |
| v1.4 | 2026-11-11 | 意图模型复核、明细查询模式 |
| v1.5 | 2026-11-11 | 全链路 LLM：见解明细、Pipeline 分支编排、报告叙事 |
| **v2.0** | **2026-11-12** | **分层架构重构：ChatBI / OneQuery / Compute Engine；ChatBI 逻辑 Pipeline DAG 物理无关；标准 source/transform/analysis/sink 插件契约** |
| **v2.1** | **2026-11-12** | 新增元数据本体管理模块；ChatBI 支持标准 Python 插件与 LLM 代码生成；复杂任务拆分/根因推理/控制点；网络运维场景 |
| **v2.2** | **2026-11-12** | OneQuery 轻量执行引擎（v3.0 调整为 ChatBI Local Skill）；结果集复用与子集分析；指标关系/知识驱动的根因探索；补充穿刺 R/Q/K |
| **v3.0** | **2026-11-13** | 架构评审：ChatBI 负责 DAG 调度与长任务监控；按规模/算子/结果分三路径（OneQuery AI / Pipeline / Local Skill）；OneQuery 专注 SQL+AI 算子、预估与改写；Engine 执行标准 Pipeline |
| **v3.1** | **2026-11-13** | 分层 Demo 实现：OneQuery 本地查询/改写、Engine Spark/本地 fallback、ChatBI 三路径 API |
| **v3.2** | **2026-11-18** | 标准 source（API/SQL/file）与 file sink；主动扫描/时段对比/关联/极值/下钻/归因算子；任务规划与 ≤5 子任务标准 DAG；NetOps 验证数据；DSH Host 插件 |
| **v3.3** | **2026-11-27** | 逻辑 DAG YAML v2：参考物理 Pipeline 的 stage/port/schema/connection，新增 YAML 校验/转换/CLI/API；保持 v1 JSON 兼容 |

> v1.x 描述的是单服务 Demo 的实现；v2.x 描述生产落地目标架构。Demo 能力与目标层的映射见第 12 章。

---

## 0. 摘要

DataInsight 是面向零售经营/网络运维的自然语言分析平台。生产形态按三层拆分：

```text
用户 / 前端
   │
   ▼
ChatBI（控制面 · 业务语义 + 调度）
  理解 → 规划 → 拆分 → 逻辑 DAG → 校验 → 调度执行 → 长任务监控 → 总结/报告
   ├─ P1 小规模 & AI 算子范围内 → OneQuery（SQL + AI 算子）
   ├─ P2 大规模/任意 Python → DAG 转标准 Pipeline → OneQuery 改写 → Engine 执行
   └─ P3 已有问数结果 → ChatBI 本地 skill 引擎
   │
   ▼
OneQuery（SQL + AI 算子 · 预估 · 改写）
  标准 SQL/AI 算子、数据量预估、逻辑→物理、分权分域改写
   │
   ▼
Compute Engine（数据面 · 标准 Pipeline 执行）
  HDFS(csv/json/parquet) / StarRocks(JDBC) 读取 → Python/AI 算子 → 写出
```

三条主线：

1. **ChatBI 拥有调度权**：生成并校验逻辑 DAG，按规模/算子/结果来源选择执行路径，统一管理长任务状态。
2. **OneQuery 是能力提供方**：提供标准 SQL + AI 算子、数据预估、source SQL 改写与分权分域；小规模时直接执行。
3. **Compute Engine 执行标准 Pipeline**：不解析逻辑 DAG，只负责连接器、算子运行时、资源与幂等写出。

关键设计原则：

| 原则 | 含义 |
|---|---|
| 逻辑/物理分离 | 业务语义与存储/引擎解耦 |
| 调度与执行分离 | ChatBI 调度；OneQuery/Engine/Local 执行 |
| 按规模/算子/来源路由 | 小规模 AI 算子走 OneQuery；大规模走 Pipeline；已有结果走本地 |
| 安全双层 | OneQuery 改写 + Engine 二次校验；本地继承结果权限 |
| 可解释/可回放 | DAG、路由、改写、版本全程留痕 |
| 适配器隔离 | 存储/引擎通过 Connector 接入 |

---

## 1. 目标与范围

### 1.1 目标

| 目标 | 说明 |
|---|---|
| 分层解耦 | ChatBI、OneQuery、Engine 可独立开发、部署、扩容 |
| 物理无关 | ChatBI 的 DAG 只描述“查什么”，不描述“从哪查、怎么存” |
| 按路径执行 | ≤2W 且 AI 算子范围→OneQuery；大规模→Pipeline→Engine；已有结果→Local |
| 统一治理 | 分权分域在 OneQuery 改写，配额/审计跨三路径统一 |
| 多引擎适配 | HDFS、StarRocks 及未来引擎通过 Connector 扩展 |
| 元数据本体 | 逻辑模型、物理映射、插件、代码、本体、知识统一注册 |
| 可扩展分析 | 标准分析插件 + LLM 生成 Python（code artifact） |
| 领域可复制 | 零售、网络运维等场景复用同一逻辑 DAG 与本体 |
| 可回放 | 逻辑模型 + 插件/代码版本 + DAG + 参数可复现结果 |

### 1.2 范围

**包含**：

- ChatBI 任务理解、规划、逻辑 DAG、任务监控、探索 Loop、总结与报告；
- OneQuery 校验、预估、路由、改写、编译、生命周期；
- Compute Engine 的 HDFS/StarRocks 读写与 Python 插件执行；
- 逻辑模型、安全上下文、可观测协议。

**不包含**：

- 具体引擎选型（自建 Python Worker / Spark / 现有平台）；
- 前端交互细节；
- 指标平台/元数据平台的具体产品选型；
- 本文不提供实现代码。

### 1.3 非目标

- 不做通用拖拽式 BI；
- 不让 ChatBI 直接连接数据库；
- 不允许 DAG 携带物理路径/格式/引擎 Hint；
- 不把 Python 代码写进 ChatBI DAG。

---

## 2. 总体架构

### 2.1 分层图

```mermaid
flowchart TB
  U[用户 / 前端] --> CB[ChatBI + Execution Orchestrator]
  CB -->|"P1: <= 2W 行且 AI 算子"| OQ[OneQuery]
  CB -->|"P2 DAG 转 Pipeline 改写请求"| OQ
  OQ -->|rewritten_pipeline| CB
  CB -->|P2 标准 Pipeline| CE[Compute Engine]
  CB -->|P3 已有结果| LSE[Local Skill Engine]
  CE --> H[(HDFS csv/json/parquet)]
  CE --> S[(StarRocks)]
  MO[(MetaOnt 元数据与本体)]
  MO --- CB
  MO --- OQ
  MO --- CE
  RS[(Result Catalog 结果集)]
  RS --- CB
  RS --- OQ
  RS --- CE
  POL[(策略中心)] --- OQ
  OBS[(日志/指标/血缘)] --- CB
  OBS --- OQ
  OBS --- CE
```

### 2.2 控制面与数据面

| 面 | 组件 | 职责 |
|---|---|---|
| 控制面 | ChatBI | 语义、计划、逻辑 DAG、任务编排、总结 |
| 控制面 | OneQuery | 校验、预估、路由、改写、编译、生命周期 |
| 数据面 | Compute Engine | 连接、执行、写出 |
| 支撑 | 逻辑模型、策略中心、可观测 | 共享契约 |

### 2.3 一次请求的控制流

```mermaid
sequenceDiagram
  participant U as 用户
  participant C as "ChatBI 调度"
  participant Q as OneQuery
  participant E as Engine
  participant L as Local Skill
  U->>C: 自然语言问题
  C->>C: 理解/拆分/生成/校验逻辑 DAG
  alt P1 小规模 + AI 算子
    C->>Q: execute(logical_dag)
    Q->>Q: 预估/改写/SQL+AI 执行
    Q-->>C: job + 结果
  else P2 大规模
    C->>Q: rewrite(pipeline)
    Q-->>C: rewritten_pipeline + estimate
    C->>E: execute(pipeline)
    E-->>C: 状态/结果
  else P3 已有结果
    C->>L: execute(result_dag)
    L-->>C: 结果
  end
  C->>C: 长任务监控/总结/报告
  C-->>U: 结论 + 证据 + 报告
```

---

## 3. 分层职责与边界

| 层 | 核心职责 | 不负责 | 关键产物 |
|---|---|---|---|
| **ChatBI** | 理解、规划、拆分、逻辑 DAG 生成/校验、**DAG 调度与长任务监控**、Local Skill 执行（已有结果）、总结、报告 | 物理改写、数据源连接、集群资源 | `logical_dag`、`execution_plan`、`job`、`analysis_report` |
| **OneQuery** | 标准 SQL + AI 算子、数据预估、逻辑→物理、分权分域 SQL/ Pipeline 改写、P1 小规模执行 | 业务语义、报告、DAG 调度、文件写出 | `rewritten_sql`、`rewritten_pipeline`、`estimate`、`ai_plan` |
| **Compute Engine** | 标准 Pipeline 执行、HDFS/StarRocks 连接、Python/AI 算子、写出、资源隔离、故障恢复 | 逻辑 DAG 解析、业务口径、路由、权限策略定义 | `dataset`、`files`、`run_metrics` |
| **MetaOnt** | 逻辑模型/指标/维度/关系/本体/插件/代码产物/物理映射/算子能力/知识规则 | 执行查询、计算指标、生成结论 | `model_ref`、`manifest`、`mapping`、`policy_ref` |
| **Result Catalog** | 结果集元数据、版本、TTL、权限、存储引用 | 业务语义、执行引擎 | `result_id`、`schema`、`lineage` |
| **共享** | 逻辑模型、安全上下文、可观测协议、审计 | — | `model_ref`、`policy_ref`、`trace_id` |

### 3.1 边界规则

1. ChatBI 不得出现物理表名、路径、格式、引擎、JDBC（Local Skill 亦不访问外部数据源）；
2. OneQuery 不得生成业务结论或报告；
3. Engine 不得解析业务指标（只认 Pipeline 的物理列与算子参数）；
4. 权限策略只由 OneQuery 解析注入，Engine 只做二次校验；Local 继承已有结果权限；
5. 执行路由与长任务状态归 ChatBI；OneQuery/Engine 只提供执行与状态 API；
6. 任何跨层调用必须携带 `trace_id` 与版本信息。

### 3.2 共享契约

| 契约 | 负责方 | 消费方 |
|---|---|---|
| 逻辑模型（数据集/指标/维度/关系） | 语义层 | ChatBI、OneQuery |
| 逻辑 DAG Schema | 架构/ChatBI | ChatBI、OneQuery |
| 执行计划/路由 | ChatBI | OneQuery、Engine、Local |
| 算子能力/Scope | MetaOnt/OneQuery | ChatBI 路由 |
| 插件 Manifest | ChatBI/OneQuery | Planner、编译器 |
| 标准 Pipeline | ChatBI | OneQuery、Engine |
| 安全上下文 | 网关/策略中心 | ChatBI、OneQuery、Engine |
| 事件协议 | 平台 | 三层 |

---

## 4. 元数据、逻辑模型与本体

逻辑模型是 ChatBI 与 OneQuery 的共同语言；元数据与本体管理模块（MetaOnt）是全局唯一事实源。

### 4.1 对象

| 对象 | 说明 | 示例 |
|---|---|---|
| Dataset / Table | 业务数据集 | `retail_sales`、`retail_monthly`、`device_traffic_5m` |
| Metric | 指标口径 | `gmv = sum(revenue)`，排除取消订单 |
| Dimension | 维度/层级 | `region`、`category`、`order_month`、`device` |
| Relationship | 逻辑关联 | `sales.customer_id → customer.id` |
| Ontology | 本体（类/属性/关系/规则） | `Port belongs_to Device`、`Link connects Port` |
| Plugin Manifest | 标准插件定义 | source/transform/analysis/sink 的参数与能力 |
| Code Artifact | 版本化代码产物 | `code://netops/traffic_features@3` |
| Physical Binding | 逻辑→物理映射 | `retail_sales → hive.retail.sales_fact` |
| Policy | 权限/分域 | 租户、区域、列掩码 |
| Window | 时间语义 | `last_n_months(3)` |

### 4.2 要求

- 指标唯一口径、有负责人、有版本；
- 维度声明层级与默认时间字段；
- 逻辑表到物理数据集的映射由 MetaOnt 维护，OneQuery 消费；
- 模型版本化，DAG 记录 `model_version`；
- 逻辑模型不暴露物理路径/格式。

### 4.3 逻辑模型与物理模型

```text
逻辑：retail_sales.gmv by region
物理：hive.retail.sales_fact (dt 分区) / starrocks.ads.sales
      列：region_code、pay_amount；过滤 status <> 'cancel'
```

ChatBI 只写逻辑侧；OneQuery 负责映射与改写。

### 4.4 MetaOnt 模块职责

| 域 | 内容 | 消费方 |
|---|---|---|
| 逻辑域 | 数据集、指标、维度、层级、关系、时间语义 | ChatBI、OneQuery |
| 物理域 | 物理数据集、列映射、分区、统计、血缘 | OneQuery、Engine |
| 本体域 | 类/属性/关系/规则/层级（设备、端口、链路、业务、告警、变更） | ChatBI 根因推理 |
| 知识域 | 指标字典、业务规则、事件日历、Runbook、历史故障 | ChatBI |
| 插件域 | 标准插件 manifest、参数 Schema、能力、版本 | ChatBI、OneQuery、Engine |
| 代码域 | code artifact、hash、状态、测试、依赖 | ChatBI、Engine |
| 安全域 | 策略定义与绑定（执行在 OneQuery） | OneQuery |

### 4.5 关键能力

| 能力 | 说明 |
|---|---|
| 注册/发布/版本 | 模型、指标、插件、代码、映射的版本化与快照 |
| 解析/校验 | 逻辑表/指标/维度/逻辑 SQL 解析与校验 |
| 映射解析 | 逻辑→物理、列映射、分区策略 |
| 本体查询 | 子图、层级钻取路径、上下游传播 |
| 插件目录 | manifest、参数 Schema、能力协商 |
| 影响分析 | 改指标/表/插件影响哪些 DAG/报表 |
| 血缘 | 表/列/任务级追溯 |
| 治理 | 评审、发布、废弃、审计、质量门槛 |

完整设计见 [docs/METADATA_ONTOLOGY.md](docs/METADATA_ONTOLOGY.md)。

---

## 5. ChatBI 设计

### 5.1 定位

> 面向业务用户的分析指挥官：把模糊问题变成可执行的逻辑计划，并对结果负责。

### 5.2 能力地图

| 域 | 能力 | 说明 | 优先级 |
|---|---|---|---|
| 会话 | 多轮上下文 | 槽位继承、指代、窗口覆盖 | P0 |
| 理解 | 意图/指标/维度/时间/过滤 | LLM 复核 + 规则兜底 | P0 |
| 拆分 | 复杂任务拆解 | 子问题、依赖、并行性 | P0 |
| 规划 | 逻辑 Pipeline DAG | 物理无关，见第 5.3 节 | P0 |
| 校验 | DAG 静态校验/修复 | 结构、类型、插件、物理禁入 | P0 |
| 监控 | 任务提交/状态/取消/重试 | 订阅 OneQuery 事件 | P0 |
| 探索 | 探索式 Loop | 假设→验证→反思→再规划 | P1 |
| 总结 | 结论与证据链 | 只引用结果数据 | P0 |
| 报告 | 结论式报告/PPT | 数字与叙事一致 | P1 |
| 治理 | 权限感知、审计、评测 | 越权提示、黄金集 | P1 |

### 5.3 逻辑 Pipeline DAG（物理无关）

ChatBI 只生成逻辑 DAG，完整规范见 [LOGICAL_PIPELINE.md](docs/LOGICAL_PIPELINE.md)。

核心约束：

- **source**：标准 `logical_source`（逻辑表 + 逻辑 SQL）或 `result_source`（结果 ID + 子集），均物理无关；
- **transform**：标准逻辑算子（filter/project/join/aggregate/window/union/sort/limit）；
- **analysis**：标准分析插件（异常/趋势/阈值/贡献/预测/自定义），只引用名称+版本+参数，不携带代码；
- **sink**：标准逻辑写出（table/chart/dataset/export/report），只声明输出形态，不声明格式/路径；
- **安全**：只带 `policy_ref`，不带租户谓词；
- **禁止**：路径、格式、引擎、JDBC、物理表名、Python 代码。

示例（近 3 个月各大区 GMV）：

```json
{
  "dag_version": "1.0",
  "model_version": "retail@2026.11",
  "nodes": [
    {"id": "src", "kind": "source", "plugin": "logical_source", "version": "1.0",
     "params": {"table": "retail_sales",
                "sql": "SELECT order_date, region, revenue FROM retail_sales",
                "columns": ["order_date", "region", "revenue"],
                "time_window": {"column": "order_date", "start": "2026-08-01", "end": "2026-10-31"}}},
    {"id": "agg", "kind": "transform", "plugin": "aggregate", "version": "1.0",
     "inputs": ["src"],
     "params": {"group_by": ["region"], "metrics": [{"metric": "gmv", "as": "gmv"}]}},
    {"id": "chart", "kind": "sink", "plugin": "chart", "version": "1.0",
     "inputs": ["agg"], "params": {"chart": "bar", "x": "region", "y": "gmv"}}
  ],
  "outputs": [{"id": "chart", "node": "chart", "mode": "preview"}],
  "security": {"policy_ref": "policy:retail.default"}
}
```

### 5.4 标准插件抽象

| 类型 | 标准插件 | 契约 | 备注 |
|---|---|---|---|
| source | `logical_source` | 逻辑表 + 逻辑 SQL + 列/窗口 → LogicalRelation | 正常问数 |
| source | `result_source` | 结果 ID + 版本 + 子集选择 → LogicalRelation | 追问/二次分析 |
| transform | filter/project/join/aggregate/window/union/sort/limit | 关系进、关系出 | 参数为逻辑语义 |
| analysis | anomaly_detect/trend_analyze/threshold_detect/contribution_split/forecast_linear/quality_check/custom | 关系进、关系+指标出 | manifest 声明参数/输出/能力 |
| analysis | `python_plugin` | 关系进、关系+指标出；引用 `code_ref`，不内联代码 | LLM 生成代码需经 code artifact 流程 |
| sink | table/chart/dataset/export/report | 关系进、输出意图出 | 不指定物理格式 |

插件 manifest 统一声明：

```json
{
  "name": "trend_analyze",
  "kind": "analysis",
  "version": "1.0",
  "params_schema": {},
  "deterministic": true,
  "requires_python": false,
  "cost_class": "low",
  "engine_support": ["local", "engine"]
}
```

### 5.5 规划与任务拆分

```text
问题
  → 意图槽位（指标/维度/时间/过滤/明细/聚合）
  → 任务树（子问题、依赖、可并行）
  → 逻辑 DAG（source → transform/analysis → sink）
  → 校验/修复
  → 提交 OneQuery
```

约束：

- 显式时间窗口优先，不允许模型扩大；
- 明细问题走 `rows` 链路（source SQL + preview sink），不强制聚合；
- 探索 Loop 只在需要时触发，受轮次/Token/查询数预算限制；
- 计划与算子选择需可解释（`analysis_plan`）。

复杂任务的判定、拆分标准与根因推理详见 5.9 节。

### 5.6 任务监控与生命周期

ChatBI 统一管理三条路径的任务状态（P1/P2 远程、P3 本地）：

| 功能 | 说明 |
|---|---|
| 提交 | `query_id` 幂等，返回 `job_id` |
| 订阅 | SSE/WebSocket 接收状态与节点事件 |
| 取消 | 转发 OneQuery 取消，5s 内生效 |
| 重试 | 只对可重试错误；复用幂等键 |
| 断线恢复 | 重连后按 `job_id` 拉取快照 + 增量事件 |
| 展示 | 计划、预估规模、阶段进度、节点产物 |

状态机：

```text
CREATED → VALIDATED → ESTIMATED → ROUTED → QUEUED
        → RUNNING → SUCCEEDED / FAILED / CANCELLED
FAILED → RETRYING → QUEUED（可重试）
```

### 5.7 探索式 Loop

触发条件：

- 结论置信度低；
- 发现异常但无法归因；
- 结果与预期冲突；
- 用户追问“为什么”。

Loop 结构：

```text
观察结果 → 提出假设 → 选择验证算子 → 生成子 DAG
        → 执行 → 评估 → 继续/收敛
```

预算：

| 预算 | 建议 |
|---|---|
| 轮次 | ≤3 |
| 查询数 | ≤5 |
| Token | 按租户配置 |
| 耗时 | 按场景配置（交互 ≤60s，报告 ≤10min） |

终止条件：假设被证实/证伪、预算耗尽、边际收益低于阈值。

### 5.8 总结与报告

- 总结只使用结果数据，引用行号/字段；
- 数字一致性校验：标题/结论中的数字必须能在事实集中找到；
- 报告：结论式 7 页，模型生成标题，模板兜底；
- 无数据时明确说明，不编造。

### 5.9 复杂任务理解、拆分与控制点

复杂任务判定（评分与等级）：

```text
complexity = 2*datasets + 2*metrics + 1*dimensions + 2*operator_depth
           + 2*time_semantics + 3*uncertainty + 1*outputs + 2*cross_domain
```

| 分数 | 等级 | 规划方式 |
|---|---|---|
| 0–3 | L0 取数/明细 | 模板/直连，不拆 |
| 4–7 | L1 单主题聚合 | 模板 + 轻量规划 |
| 8–12 | L2 多维对比 | LLM 拆解 + 校验 |
| 13–18 | L3 诊断/根因 | LLM 假设 + 本体/知识 + 证据 |
| ≥19 | L4 开放探索/报告 | LLM 规划 + Loop + 预算 |

拆分标准：原子性、单一 grain、依赖显式、可合并、不重不漏、预算内（默认 ≤6 子任务）。

确定性 vs 模型：

| 环节 | 执行方 |
|---|---|
| 指标口径、时间窗口、权限 | 确定性（MetaOnt/OneQuery） |
| 异常检测、聚合、趋势、阈值 | 统计算子 |
| 任务拆分、算子选择、根因假设 | LLM（受规则/本体约束） |
| 证据查询 | LLM 生成 DAG → 编译执行 |
| 结论/报告叙事 | LLM + 事实/数字校验 |

根因流程：

```text
异常检测（确定性）
  → 维度/层级下钻定位（确定性）
  → 拓扑/依赖传播（本体图查询）
  → 指标关系扩展（派生/影响/相关/同实体）
  → 假设生成（LLM + 知识/本体）
  → 证据查询（逻辑 DAG + 编译执行）
  → 评分与结论（规则 + 模型 + 事实校验）
```

指标关系类型（MetaOnt 指标图）：

| 类型 | 含义 | 探索动作 |
|---|---|---|
| `derived_from` | 指标派生 | 分解公式，看分子/分母 |
| `decomposes_to` | 维度/层级分解 | 下钻/贡献拆解 |
| `depends_on` | 拓扑/服务依赖 | 上下游传播 |
| `impacted_by` | 影响假设（方向/时滞） | 时序对齐、滞后相关 |
| `correlates_with` | 统计相关 | 相关性/条件切片，不作因果 |
| `same_entity` | 同实体多指标 | 同对象对比，排除采集异常 |
| `precedes` | 时间先后 | 事件窗口前后对比 |

探索规则：先检测后归因；每轮扩展 ≤1 跳、总跳 ≤2；候选 ≤5、证据查询 ≤8；优先派生/分解；`impacted_by` 必须检查时间先后；`correlates_with` 不得单独作为根因；每轮做反证（维护/割接/采集）；证据不足标注“不确定”。

因果护栏：相关不等于因果；因果候选需机制（拓扑/公式/规则）+ 时间先后 + 干预/变更证据；表述使用“证据支持/可能/不确定”。

业界参考：dbt Semantic Layer / Cube / LookML（语义层与指标图）、OWL/RDF/属性图（本体）、Google SRE RCA（时间/拓扑/变更）、Pearl/DoWhy（因果与反事实）、OpenLineage（血缘）。

业务控制点：身份/租户、权限预检、复杂度预算、物理禁入、算子白名单、代码准入、成本/扫描量、高危操作、结论事实校验、审计。

完整规则、评分、控制点与示例见 [docs/TASK_PLANNING.md](docs/TASK_PLANNING.md)；指标关系表达、知识规则与探索算法见 [docs/METRIC_RELATIONS.md](docs/METRIC_RELATIONS.md)。

### 5.10 Python 标准插件（LLM 代码生成）

ChatBI 支持 LLM 生成 Python 分析代码，但采用“代码产物 + DAG 引用”模式：

```text
LLM 生成 → AST/依赖检查 → 沙箱测试 → 发布 code artifact
        → DAG 引用 code_ref + input/output schema + 参数
```

标准节点：

```json
{
  "id": "py_features",
  "kind": "analysis",
  "plugin": "python_plugin",
  "version": "1.0",
  "inputs": ["src"],
  "params": {
    "code_ref": "code://netops/traffic_features@3",
    "entry": "run",
    "input_schema": [{"name": "df", "type": "relation", "columns": []}],
    "output_schema": [{"name": "df", "type": "relation", "columns": []}],
    "requirements": ["pandas>=2.0", "numpy>=1.26"],
    "timeout_ms": 60000,
    "memory_mb": 2048
  }
}
```

入参/出参标准：

```python
def run(ctx: PluginContext) -> PluginResult:
    # ctx.inputs: dict[str, DataFrame]
    # ctx.params / ctx.schemas / ctx.logger / ctx.runtime
    ...
```

```python
@dataclass
class PluginResult:
    data: dict[str, pandas.DataFrame]
    metrics: dict[str, float | int | str]
    artifacts: list[dict]
    logs: str
```

约束：

- 不允许内联 `code`；
- code artifact 不可变、有 hash、有状态（draft/sandbox_passed/approved）；
- 生产 DAG 只能引用 `approved`；
- Engine 容器内执行，禁网/只读/资源限制；
- 失败回退标准 analysis 插件。

完整契约见 [docs/LOGICAL_PIPELINE.md](docs/LOGICAL_PIPELINE.md) §5.5。

### 5.11 基于已有结果的见解分析

历史对话中的问数结果（≤5,000 行）可以继续被追问：

```text
第 3 台设备为什么流量突增？
只看华东区这部分，找异常。
把刚才结果按品类再拆一下。
```

ChatBI 生成的 DAG：

```text
result_source（result_id@version + selection）
  → transform / analysis（标准插件或 python_plugin）
  → sink（table/chart/dataset）
```

关键点：

- `result_source` 是标准 source 插件，只引用结果 ID 与子集选择；
- 不内联结果行，不出现物理路径/格式；
- `selection` 支持 `row_ids`、`predicate`、`range`、`sample`、`columns`；
- 执行由 ChatBI 路由：已有结果 ≤5,000 行走 P3 Local Skill；需要新数据/join/超限时升级 P1/P2；
- ChatBI 不自己执行权威分析，避免语义分裂与审计缺失；
- 结果固定版本、TTL、权限继承、可重建。

Result Catalog 要点：

| 项 | 设计 |
|---|---|
| 标识 | `result_id@version`，版本固定用于回放 |
| 生命周期 | CREATED → MATERIALIZED → ACTIVE → EXPIRED/INVALIDATED → REBUILD |
| 子集 | 行 ID、谓词、范围、抽样、列投影 |
| 多结果 | 多个 `result_source` + `join/union`，用于对比 |
| 存储 | Arrow/内存（≤5,000 行）、临时表、Parquet |
| 权限 | 继承原查询；列掩码/行策略继续生效 |
| 失效 | 过期/源变更返回 `RESULT_EXPIRED`，必须显式重建 |

业界参考：

| 方案 | 借鉴 |
|---|---|
| Snowflake `RESULT_SCAN` | 结果作为临时表再次查询 |
| BigQuery destination table | 结果物化后引用 |
| Databricks result cache | 缓存与失效 |
| DuckDB/Arrow | 进程内执行（Local Skill） |
| Code Interpreter/E2B | Python 沙箱执行 |
| Substrait/Ibis | 同一逻辑计划编译到不同引擎 |

完整设计（Result Catalog、子集选择、多结果 join、执行路由、业界对照）见 [docs/RESULT_INSIGHT.md](docs/RESULT_INSIGHT.md)。

### 5.12 DAG 调度与执行路由

ChatBI 的 Execution Orchestrator 负责把逻辑 DAG 路由到三条执行路径，并统一管理长任务。

| 路径 | 条件 | 执行方 | 说明 |
|---|---|---|---|
| **P1 OneQuery AI** | 预估 <20,000 行；所有算子 ∈ OneQuery AI 算子范围；无任意 Python | OneQuery | SQL + AI 算子执行 |
| **P2 Pipeline** | ≥20,000 行；或算子超出 AI 范围；或含任意 Python/复杂 join/敏感域 | ChatBI → OneQuery 改写 → Engine | DAG 转标准 Pipeline，Engine 执行 |
| **P3 Local Skill** | 输入全部为已有问数结果（`result_source`），且 ≤5,000 行 | ChatBI Local Skill Engine | 本地沙箱执行，零外部访问 |

决策顺序：

```text
1) 全部 source 是 result_source → P3；需要 join 数仓/超限 → 升级
2) OneQuery /estimate：
   - 失败 → P2
   - <20,000 行 且 算子 ⊆ AI 范围 且 无任意 Python → P1
   - 否则 → P2
3) 策略覆盖：敏感域/跨域 → P2；用户指定 → 按指定
```

关键点：

- OneQuery AI 算子范围由 MetaOnt 注册表声明，ChatBI 只做范围判断；
- P2 的 Pipeline 由 ChatBI 生成（source/operator/sink），OneQuery 只改写 source SQL 与分权分域，Engine 不解析逻辑 DAG；
- P3 本地执行使用与 P1/P2 相同的插件契约与 code artifact，结果写回 Result Catalog；
- 三路径结果一致性要求误差 <0.1%；
- 长任务统一状态机：CREATED → VALIDATED → ROUTED → SUBMITTED → RUNNING → SUCCEEDED/FAILED/CANCELLED/TIMEOUT；支持重试、取消、断线恢复、升级。

完整路由、接口契约、失败升级与穿刺见 [docs/EXECUTION_ROUTING.md](docs/EXECUTION_ROUTING.md)。

---

## 6. OneQuery 设计

### 6.1 定位

> SQL + AI 能力层：为 ChatBI 提供标准 SQL/AI 算子、数据预估、逻辑→物理与分权分域改写，并执行 P1 小规模查询。

OneQuery 不负责 DAG 调度、长任务生命周期与业务结论；这些归 ChatBI。

### 6.2 关键功能

| 域 | 功能 | 说明 |
|---|---|---|
| AI 算子 | 注册/发现/范围查询 | anomaly/trend/threshold/contribution/forecast/quality |
| SQL 执行 | P1 小规模 SQL + AI 算子 | ≤20,000 行，无任意 Python |
| 预估 | rows/bytes/分区/耗时量级 | 统计信息 + 采样 + EXPLAIN |
| 映射 | 逻辑→物理数据集 | 表/列/分区/join |
| 改写 | source SQL / Pipeline 分权分域 | AST 注入，禁止字符串拼接 |
| 能力 | 算子范围/版本/成本 | 供 ChatBI 路由 |
| 任务 | P1 job 状态/取消 | 供 ChatBI 监控 |
| 缓存 | 结果缓存 | DAG+参数+权限版本 |
| 血缘 | 表/列级 | 结果→源表/字段 |
| 治理 | 配额/并发/超时 | 多租户隔离 |

### 6.3 P1 执行范围

| 条件 | 是否 P1 |
|---|---|
| 预估 <20,000 行 | 是 |
| 所有算子 ∈ OneQuery AI 范围 | 是 |
| 无任意 `python_plugin` | 是 |
| 含任意 Python / 未注册算子 | 否（P2） |
| 跨库 join / 敏感域 | 否（P2） |
| 结果 materialize/export | 否（P2） |

范围由 MetaOnt 的算子能力注册表声明；ChatBI 只做集合判断，不硬编码算子名单。

### 6.4 改写与执行流水线

P1：

```text
逻辑 DAG
  → 语义/算子范围校验
  → 逻辑→SQL + AI 算子计划
  → 逻辑→物理映射
  → 分权分域 AST 改写
  → SQL + AI 算子执行
  → 结果/血缘
```

P2（只改写，不执行）：

```text
标准 Pipeline（ChatBI 生成）
  → source SQL 逻辑→物理
  → 分权分域改写（行过滤/列掩码）
  → rewritten_pipeline + estimate
  → 交回 ChatBI → Engine 执行
```

规则：

- 改写必须基于 AST；
- 改写后做语义等价校验（抽样/基准 SQL）；
- 物理计划不返回 ChatBI（P2 只返回改写后的 Pipeline）；
- 失败能定位到逻辑节点 ID；
- OneQuery 不改写业务语义（算子/参数）。

### 6.5 接口契约

| 接口 | 用途 |
|---|---|
| `POST /v1/estimate` | 数据量预估（供 ChatBI 路由） |
| `POST /v1/execute` | P1 逻辑 DAG 执行（SQL+AI） |
| `POST /v1/pipeline/rewrite` | P2 source SQL + 分权分域改写 |
| `GET /v1/jobs/{id}` | P1 状态 |
| `POST /v1/jobs/{id}/cancel` | P1 取消 |
| `GET /v1/operators` | AI 算子范围/能力 |

P1 请求：

```json
{
  "request_id": "q_001",
  "logical_dag": {},
  "security_context": {"tenant": "t1", "user": "u1", "roles": ["analyst"], "domains": ["east"]},
  "options": {"max_rows": 20000}
}
```

P1 返回：

```json
{
  "job_id": "j_001",
  "status": "QUEUED",
  "estimate": {"rows": 12000, "bytes": 7340032, "class": "small"},
  "operators": ["aggregate", "anomaly_detect"],
  "policy": {"applied": true}
}
```

P2 改写请求：

```json
{
  "pipeline": {"pipeline_version": "1.0", "nodes": []},
  "security_context": {"tenant": "t1", "user": "u1", "roles": ["analyst"], "domains": ["east"]}
}
```

P2 返回：

```json
{
  "pipeline": {"pipeline_version": "1.0", "nodes": []},
  "estimate": {"rows": 1200000, "bytes": 7340032000},
  "policy": {"applied": true},
  "lineage": {"source_tables": ["hive.retail.sales_fact"]}
}
```

### 6.6 AI 算子与执行

OneQuery 的 AI 算子是“注册在册、可被 SQL/服务执行”的能力：

| 类别 | 示例 | 执行方式 |
|---|---|---|
| 标准 SQL 算子 | filter/project/join/aggregate/window/union/sort/limit | 编译为 SQL |
| AI 算子 | anomaly_detect/trend_analyze/threshold_detect/contribution_split/forecast/quality_check | SQL UDF / AI 服务 |
| 自定义 AI 算子 | 注册的扩展算子 | 仅声明参数/输入输出，不含任意 Python 代码 |

算子注册：

```json
{
  "name": "anomaly_detect",
  "version": "1.0",
  "kind": "ai_operator",
  "params_schema": {},
  "input": {"relation": true, "requires": ["time", "metric"]},
  "output": {"relation": true},
  "engine_support": ["onequery"],
  "deterministic": true,
  "cost_class": "low"
}
```

约束：

- 只接受已注册、已发布的 AI 算子；
- 任意 `python_plugin`（code artifact）不在 P1 范围，走 P2/P3；
- 内置/外部算子的 manifest 与参数 Schema 统一，版本固定；
- 未审核算子不能被生产 DAG 引用；
- 执行写审计/血缘。

ChatBI 负责调度；P1 由 OneQuery 执行，P2 由 Engine 执行，P3 由 ChatBI Local Skill 执行。

---

## 7. Compute Engine 设计

### 7.1 定位

> 标准 Pipeline 执行层：接收 ChatBI 生成、OneQuery 改写后的 Pipeline，负责连接、执行、写出、资源与故障。

Engine 不解析逻辑 DAG，也不做业务路由与权限策略定义。

### 7.2 能力

| 域 | 能力 | 说明 |
|---|---|---|
| Pipeline | 标准 Pipeline 执行 | source/operator/ai_operator/sink |
| 读取 | HDFS CSV/JSON/Parquet | 路径/通配/分区/列裁剪 |
| 读取 | StarRocks JDBC | 驱动/认证/TLS/分页/流式 |
| 执行 | Python 插件 | DataFrame 进、DataFrame+metrics 出 |
| 执行 | SQL/AI 算子 | 编译后的 Pipeline 节点 |
| 写出 | HDFS | Parquet/CSV、分区、原子提交 |
| 写出 | StarRocks | 表写入、幂等/去重 |
| 运行时 | 沙箱 | 容器/venv、只读挂载、禁网、超时 |
| 资源 | CPU/内存/并发 | 队列、配额 |
| 容错 | 重试/断点 | 任务级/分片级 |
| 类型 | 类型映射 | HDFS/StarRocks/Python |
| 观测 | 日志/指标/血缘 | trace_id 贯穿 |

### 7.3 插件契约

```python
def run(ctx) -> PluginOutput:
    df = ctx.read("s1")
    out = transform(df)
    ctx.write("out", out)
    return {"rows": len(out), "metrics": {...}}
```

约束：

- 只能通过 `ctx` 读写声明输入/输出；
- 禁止直接网络访问（白名单除外）；
- 禁止持久化本地目录；
- 超时/内存由运行时强制。

### 7.4 标准 Pipeline

ChatBI 生成、OneQuery 已完成 source SQL 与分权分域改写的执行定义：

```json
{
  "pipeline_version": "1.0",
  "pipeline_id": "p_001",
  "sources": [
    {"id": "s1", "type": "sql", "dialect": "starrocks",
     "sql": "SELECT region, pay_amount FROM hive.retail.sales_fact WHERE dt >= '2026-08-01' AND tenant_id = 't1'",
     "columns": ["region", "pay_amount"]}
  ],
  "operators": [
    {"id": "agg", "type": "sql", "inputs": ["s1"],
     "sql": "SELECT region, SUM(pay_amount) AS gmv FROM s1 GROUP BY region"},
    {"id": "anomaly", "type": "ai_operator", "operator": "anomaly_detect",
     "inputs": ["agg"], "params": {"value_column": "gmv", "window": 6}}
  ],
  "sinks": [
    {"type": "starrocks", "table": "ads.gmv_by_region", "mode": "upsert"}
  ],
  "resources": {"cpu": "2", "memory": "4Gi"},
  "security": {"tenant": "t1", "policy_version": "p_17"}
}
```

Engine 只认这个 Pipeline；逻辑 DAG、指标口径、权限策略均不进入 Engine。

---

## 8. 安全与多租户

| 项 | 方案 |
|---|---|
| 身份 | 网关签发短期 token，携带 tenant/user/roles/domains |
| 分权 | OneQuery 基于策略注入行过滤、列掩码 |
| 分域 | 区域/业务域作为策略属性 |
| 双层校验 | Engine 连接层再次校验 tenant/domain；Local 继承结果权限 |
| 审计 | 记录谁、查什么、字段、行数、结果去向 |
| 密钥 | HDFS/StarRocks 凭据由密钥管理注入 |
| 防注入 | 逻辑 SQL 校验 + AST 改写 + 物理禁入 |

安全原则：**ChatBI 不携带租户谓词；OneQuery 统一注入；Engine 二次校验；Local Skill 继承已有结果权限且不访问外部数据源。**

---

## 9. 可观测性与运维

### 9.1 事件与日志

统一 JSON Lines：

```json
{
  "ts": "2026-11-12T10:00:00+08:00",
  "level": "INFO",
  "layer": "onequery",
  "event": "route.selected",
  "trace_id": "tr_001",
  "query_id": "q_001",
  "job_id": "j_001",
  "node_id": "agg",
  "duration_ms": 12,
  "detail": {"route": "local"}
}
```

### 9.2 关键指标

| 层 | 指标 |
|---|---|
| ChatBI | 计划合法率、任务成功率、首屏 P95、幻觉率、Loop 轮次 |
| OneQuery | 预估误差、路由分布、改写耗时、编译失败率、队列时长 |
| Engine | 读取吞吐、插件耗时、写出失败率、资源使用 |
| 全链路 | 端到端 P95、失败率、重试率、成本 |

### 9.3 追踪与回放

- `trace_id` 贯穿三层；
- `query_id` 关联逻辑 DAG；
- `job_id` 关联物理执行；
- 固定模型/插件/策略版本可回放。

---

## 10. 网络运维（NetOps）典型场景

网络运维是“本体 + 知识 + 自动查询 + 根因”的典型领域：对象有拓扑依赖，异常会沿链路传播，必须排除维护窗口/割接/变更。

### 10.1 领域本体

```text
Region → Site → Device → Port → Link → Service
Alarm / Change 关联到 Device/Port/Link
```

核心指标：`in_bps`、`out_bps`、`utilization`、`packet_loss`、`latency`、`jitter`、`availability`、`alarm_count`、`mttr`。

### 10.2 场景总览

| 编号 | 场景 | 目标 | 等级 | 根因 |
|---|---|---|---|---|
| UC-01 | 设备/端口流量异常分析 | 定位异常与原因、影响面 | L3 | 是 |
| UC-02 | 运维巡检全局洞察 | 全网 Top 风险与趋势 | L4 | 部分 |
| UC-03 | 基于已有结果的目标驱动分析 | 从结果继续追问 | L3 | 是 |
| UC-04 | 告警风暴根因 | 降噪与根因告警 | L3 | 是 |
| UC-05 | 容量预测与饱和预警 | 未来容量风险 | L2 | 否 |
| UC-06 | 变更影响分析 | 变更前后 KPI 偏离 | L2 | 部分 |
| UC-07 | 业务/SLA 质量洞察 | 可用性/时延/丢包 | L2 | 部分 |
| UC-08 | 周报/复盘报告 | 结论式报告 | L4 | 部分 |

### 10.3 用例要点

**UC-01 设备/端口流量异常**

```text
异常检测（确定性）
  → 端口/设备/链路/业务下钻（确定性）
  → 拓扑上下游影响（本体图查询）
  → 假设：链路 down / 上游拥塞 / 变更 / 攻击 / 采集异常（LLM）
  → 逐假设证据查询（逻辑 DAG）
  → 评分与结论
```

输出：异常时间线、Top 影响对象、根因候选与证据、影响业务、处置建议。

**UC-02 运维巡检全局洞察**

```text
告警概览 → 流量/容量异常 → 变更/合规 → SLA/可用性
→ Top 风险设备/链路/业务 → 趋势与建议 → 周报
```

**UC-03 基于已有结果的目标驱动分析**

用户看到“Top 10 异常设备”后追问“第 3 台为什么流量突增”：

```text
指代解析 → 绑定 device_id
→ 目标识别（解释异常）
→ 自动生成子目标：趋势对比、端口下钻、拓扑上游、变更/告警
→ 逻辑 DAG 执行 → 证据汇总 → 结论
```

**UC-04 告警风暴根因**：告警聚合 → 时间对齐 → 拓扑归并 → 根因候选 → 派生告警降噪。

**UC-05 容量预测**：近 12 周利用率 → 趋势+季节 → 未来 4 周 → 阈值排序。

**UC-06 变更影响**：变更窗口 → 前后等长对比 → 异常 → 拓扑影响 → 相关性结论（不宣称因果）。

### 10.4 目标驱动 Loop

```text
观察已有结果 → 形成目标 → 生成子目标/假设 → 逻辑 DAG
→ 执行 → 评估证据 → 继续/收敛
```

预算：轮次 ≤3、子查询 ≤8、交互 ≤2 分钟、报告 ≤10 分钟。

### 10.5 NetOps 控制点

| 控制点 | 规则 |
|---|---|
| 只读 | 不允许配置下发/重启/关闭告警 |
| 维护窗口 | 割接/维护期异常降级为已知事件 |
| 拓扑影响 | 只提示关联，不自动处置 |
| 数据新鲜度 | 标注采集延迟 |
| 敏感信息 | 设备 IP/拓扑按权限脱敏 |
| 成本 | 大范围拓扑查询需预估与确认 |

完整场景、数据准备与评测集见 [docs/NETOPS_SCENARIOS.md](docs/NETOPS_SCENARIOS.md)。

---

## 11. 性能、容量与成本

| 项 | 目标（待校准） |
|---|---|
| ChatBI 首屏计划 | ≤2s |
| OneQuery 自身开销 | ≤300ms（不含执行） |
| 预估误差 P80 | ≤30% |
| 小查询端到端 | ≤5s |
| 长任务 | 异步，支持取消/重试 |
| Engine 读取 | ≥100MB/s/核（待测） |
| 成本 | 预估展示 + 缓存 + 分区裁剪 |

容量：按租户配额、队列隔离、结果分页；大结果不一次性回传。

---

## 12. 从 Demo 到目标架构

### 12.1 能力映射

| Demo 能力 | 位置 | 目标层 | 处理 |
|---|---|---|---|
| Agent Loop / 自适应计划 | `agent/loop.py`、`agent/planning.py` | ChatBI | 抽为 Planner + Loop，增加异步 |
| Skill 注册表 | `agent/registry.py` | ChatBI | 保留为内部能力 |
| NL2SQL | `skills/sql.py` | ChatBI + OneQuery | 拆成逻辑 DAG 生成与 OneQuery SQL/AI 编译 |
| Pipeline 插件/引擎 | `pipeline/*` | ChatBI + Engine | ChatBI 生成标准 Pipeline；Engine 执行；OneQuery 改写 |
| 执行路由/长任务 | `pipeline/engine.py`、app 流式 | ChatBI | 抽为 Execution Orchestrator |
| SQL Guard | `tools/sql_guard.py` | OneQuery | 改写后安全校验 |
| Python 插件沙箱 | `pipeline/python_plugin.py` | Engine + Local Skill | 升级容器隔离 |
| Sink | `pipeline/sinks.py` | ChatBI + Engine | 逻辑 sink 与物理写出分离 |
| 报告 | `skills/report.py` | ChatBI | 接逻辑 DAG 输出 |
| 运行日志 | `server/logging_setup.py` | 共享 | 统一 trace 协议 |
| SQLite 数仓 | `server/warehouse.py` | Engine | 本地开发 Connector |

### 12.2 缺口

- 元数据与本体管理模块（MetaOnt）：逻辑模型、物理映射、本体、插件、代码产物、算子能力；
- Result Catalog 与结果集复用；
- ChatBI Execution Orchestrator：三路径路由、长任务状态、重试/取消/升级；
- ChatBI Local Skill Engine：已有结果本地执行与 Python 沙箱；
- DAG → 标准 Pipeline 编译器；
- 指标关系图与知识规则引擎；
- 权限策略中心；
- 异步任务存储；
- HDFS/StarRocks Connector 与标准 Pipeline；
- Python code artifact 注册/审批/沙箱；
- 配额、审计、血缘；
- NetOps 数据模型与测试数据集。

### 12.3 迁移路径

```text
阶段 1：MetaOnt 领域模型 + 冻结契约（逻辑 DAG、标准 Pipeline、安全上下文、算子能力）
阶段 2：ChatBI Execution Orchestrator + Local Skill（已有结果）
阶段 3：OneQuery AI 算子/预估/P1 执行 + P2 Pipeline 改写
阶段 4：Engine 标准 Pipeline 执行 + HDFS/StarRocks Connector
阶段 5：分权分域、缓存/血缘、配额与审计
阶段 6：Python code artifact、探索 Loop、报告叙事、评测体系
阶段 7：Result Catalog 深化、指标关系图 + 知识规则 + 根因探索
阶段 8：NetOps 数据模型与场景验证（UC-01/02/03）
```

---

## 13. 测试与验收

### 13.1 分层测试

| 层 | 测试 |
|---|---|
| ChatBI | DAG 合法率、路由正确率、Local Skill、长任务恢复、总结接地 |
| OneQuery | 预估误差、算子范围、改写越权、P1 执行、结果一致性 |
| Engine | Pipeline 执行、连接器、Python 插件、读写幂等、故障恢复 |
| 全链路 | 三路径（P1/P2/P3）结果一致、权限一致、可回放 |

### 13.2 P0 最小闭环

```text
问题“近 3 个月各大区 GMV”
→ ChatBI 逻辑 DAG（source/aggregate/sink）
→ OneQuery 预估/路由/改写/编译
→ Engine 读 HDFS Parquet → Python 聚合 → 写 StarRocks
→ 结果回 ChatBI 生成结论
```

验收：

- DAG 无物理信息、无越权；
- 预估误差 ≤30%；
- 结果与基准 SQL 误差 <0.1%；
- 可取消、可重试、不重复写出；
- `trace_id` 全链路可追踪。

### 13.3 Demo 回归

保留现有 `scripts/smoke_*.py`，作为 ChatBI 能力回归；新增分层契约测试。

---

## 14. 风险与决策

### 14.1 风险

| 风险 | 影响 | 缓解 |
|---|---|---|
| 逻辑 DAG 合法率低 | ChatBI 不可用 | Schema 约束 + 修复 + 评测 |
| 三路径语义漂移 | 结果不一致 | 共用 DAG/算子契约 + 一致性测试 |
| ChatBI 调度复杂 | 状态丢失/重试混乱 | 状态机 + 持久化 + 适配器 |
| Local Skill 越权/访问外部 | 数据泄露 | 只读 Result Catalog + 沙箱 + 审计 |
| 权限改写绕过 | 数据泄露 | AST + Engine/Local 二次校验 + 红队 |
| 预估不准 | 错路由 | 采样兜底 + 可覆盖 + 升级 P2 |
| Engine 算子覆盖不足 | P2 失败 | 替代实现/降级 + 明确错误 |
| Python 插件安全 | 集群风险 | 容器隔离 + 禁网 + 白名单 |
| 范围蔓延 | 延期 | 先 P0 最小闭环 |

### 14.2 待决策

1. 计算引擎形态：自建 Worker / Spark / 现有平台？
2. 逻辑模型载体：自研 / dbt / Cube / 指标平台？
3. HDFS 访问协议与 Kerberos？
4. StarRocks 版本与写入方式？
5. 多租户隔离级别？
6. OneQuery AI 算子边界与 20,000 行阈值？
7. 三路径升级/回退策略与 SLO？
8. Local Skill 结果上限（5,000）是否可配？
9. 标准 Pipeline 规范与 Engine 适配？
10. 权限策略维护与版本化？

---

## 15. 关键技术穿刺摘要

完整任务板见 [docs/spike_board.csv](docs/spike_board.csv)，分层方案与依赖见 [docs/LAYERED_ARCHITECTURE.md](docs/LAYERED_ARCHITECTURE.md)。

| 组 | 数量 | 人日 | P0 人日 | 说明 |
|---|---|---|---|---|
| ChatBI 规划 C | 10 | 39 | 21 | 理解/拆分/DAG/总结/评测 |
| 执行 X | 6 | 30 | 26 | 三路径路由、DAG→Pipeline、Local Skill、长任务、Engine 契约、一致性 |
| OneQuery Q | 5 | 24 | 20 | AI 算子范围、P1 执行、预估、Pipeline 改写、算子一致性 |
| Engine E | 10 | 48 | 29 | 连接器/沙箱/写出/容错/性能 |
| MetaOnt M | 8 | 36 | 15 | 元数据/本体/插件/代码/版本/血缘 |
| 结果 R | 4 | 14 | 8 | Result Catalog、子集、多结果、血缘 |
| 关系 K | 4 | 20 | 16 | 指标关系、规则、探索、因果护栏 |
| **合计** | **47** | **211** | **135** | |

本轮 P0 穿刺：

| ID | 主题 | 人日 |
|---|---|---|
| X-01 | 三路径路由策略 | 5 |
| X-02 | DAG → 标准 Pipeline 编译 | 6 |
| X-03 | ChatBI Local Skill Engine | 6 |
| X-04 | 长任务状态机/监控/重试 | 5 |
| X-05 | Pipeline 执行契约（Engine） | 4 |
| Q-11 | OneQuery AI 算子注册/范围 | 5 |
| Q-12 | P1 SQL+AI 算子执行 | 5 |
| Q-13 | 数据预估服务 | 4 |
| Q-14 | Pipeline source SQL 改写 + 分权分域 | 6 |
| R-01 | Result Catalog 建模/版本/TTL | 4 |
| R-02 | 子集选择（row_ids/predicate） | 4 |
| K-01 | 指标关系/本体统一表达 | 5 |
| K-02 | 知识规则 DSL 与版本 | 5 |
| K-03 | 探索算法/预算/停止 | 6 |

P1：Q-15（算子一致性）、X-06（跨路径一致性）、R-03（多结果 join）、R-04（结果血缘）、K-04（因果护栏）。

穿刺完成定义：ADR + PoC + 基准/准确率报告 + 边界与降级 + 生产化估算 + 跨组评审。

---

## 16. 分层 Demo 实现（v3.2）

当前仓库已提供可运行实现：

| 层 | 实现 | 运行 |
|---|---|---|
| OneQuery | `onequery/service.py`：本地 SQL/AI 算子、estimate、pipeline rewrite | `python -m onequery.service --port 8771` |
| Engine | `compute_engine/service.py`：标准 Pipeline；PySpark 可用时 Spark，否则 local fallback | `python -m compute_engine.service --port 8772` |
| ChatBI | `layered/router.py` + `/api/layers/*`：P1/P2/P3 路由、任务状态 | `python app.py` |
| 规划 | `agent/insight_planner.py`：source 推断、复杂度、≤5 子任务、标准 DAG | `/api/insight/plan` |
| 总结 | `agent/insight_summarizer.py`：结论/证据/置信度 | `/api/insight/run` |
| 共享 | `layered/`：DAG→Pipeline、算子、source/file 执行器 | — |
| 一键启动 | `scripts/start_layers.py [--with-app]` | — |
| DSH | `dsh-plugin/` Host bundle：4 个 tool | Plugin Manager 安装 |

### 16.1 标准 source / analysis / sink

| 类别 | 实现 |
|---|---|
| source | `sql_source`、`api_source`（REST JSON 拍平）、`file_source`（CSV/JSON/Parquet）、`result_source` |
| analysis | filter/project/join/aggregate/window/union/sort/limit；异常/趋势/阈值/贡献/预测/质量；主动扫描、时段对比、关联、记录极值、下钻、归因、Python 插件 |
| sink | table、file（CSV/JSON/Parquet + schema sidecar） |

新增 NetOps 验证数据：`device_kpi`（8,640 行，5 分钟粒度）、`alarm_events`（62 行）。

### 16.2 API

- `GET /api/layers/health`：查看 OneQuery/Engine 状态；
- `POST /api/layers/execute`：提交逻辑 DAG（可带 `security_context`/`result_rows`）；
- `GET /api/layers/jobs/{id}`：长任务状态；
- `POST /api/insight/plan`：规划（source 推断、复杂度、≤5 子任务、DAG、校验）；
- `POST /api/insight/run`：规划 + 执行 + 证据化总结；
- `POST /api/insight/results`：把问数/Skill 结果保存成文件，供 file source 二次分析；
- `GET /api/insight/jobs/{id}`：任务状态。

### 16.3 DSH 集成

`dsh-plugin/` 是 Host bundle，注册：

- `datainsight_layers_health`
- `datainsight_insight_plan`
- `datainsight_insight_run`
- `datainsight_insight_status`

只调用 ChatBI HTTP API，保留 `python app.py` 运行方式；安装后 DSH Agent 可直接调度。

### 16.4 明确限制

- OneQuery 只支持本地 SQLite，未接 HDFS/StarRocks；
- 改写为演示级 `row_filter/domains`，未接策略中心/AST；
- P3 结果集为请求内联，未接持久化 Result Catalog；
- API source 无鉴权重试；file 路径限制在 `data/`；
- Engine Spark 路径仍由驱动端读 SQLite；
- `factor_attribution` 是维度贡献分解，不是因果推断；`metric_tree` 当前为别名；
- 主动扫描为算子 + 脚本/Webhook，未接统一调度中心；
- 任务状态在内存，重启丢失。

### 16.5 逻辑 DAG YAML v2

参考 `pipeline-demo.yaml` 的 stage/port/schema/connection 结构，新增：

- 顶层 `apiVersion/kind/metadata/spec`；
- `spec.stages[]` + `operator` + `inputs/outputs` 端口 + schema；
- `spec.connections[]` 显式端口级边，支持多输入/多输出；
- `spec.datasets[]` 逻辑模型引用；
- `spec.configs/security` 与物理无关的执行/策略配置；
- YAML → canonical JSON 转换器 `layered/yaml_dag.py`；
- `/api/insight/dag/validate`、`/api/insight/dag/compile`；
- CLI `python scripts/validate_logical_dag.py logical-dag-demo.yaml`；
- v1 JSON 继续兼容，物理键被拒绝。

端口路由已建模；多输出端口（如 ALERT normal/alert）当前共享同一 DataFrame，分支执行后续实现。

完整规范见 [docs/LOGICAL_DAG_YAML.md](docs/LOGICAL_DAG_YAML.md)。

完整运行方式、接口示例、验证与限制见 [docs/LAYERS_IMPLEMENTATION.md](docs/LAYERS_IMPLEMENTATION.md)。

---

## 附录 A：术语

| 术语 | 含义 |
|---|---|
| 逻辑模型 | 数据集、指标、维度、关系、策略 |
| 逻辑 DAG | 物理无关的算子图，ChatBI 产物 |
| 逻辑 SQL | 只引用逻辑表/列/参数的 SELECT |
| 物理数据集 | 实际存储位置与格式 |
| 标准 Pipeline | ChatBI 生成、OneQuery 改写后的执行定义 |
| 分权分域 | 行过滤、列掩码、租户/区域隔离 |
| 穿刺（Spike） | 限时技术验证 |

## 附录 B：关联文档

| 文档 | 内容 |
|---|---|
| [docs/LOGICAL_PIPELINE.md](docs/LOGICAL_PIPELINE.md) | 逻辑 DAG 规范、标准 source/analysis/sink/python 插件契约 |
| [docs/EXECUTION_ROUTING.md](docs/EXECUTION_ROUTING.md) | 三路径调度、DAG→Pipeline、Local Skill、长任务 |
| [docs/LAYERS_IMPLEMENTATION.md](docs/LAYERS_IMPLEMENTATION.md) | 分层 Demo 运行、接口、验证与限制 |
| [docs/INSIGHT_REQUIREMENTS.md](docs/INSIGHT_REQUIREMENTS.md) | 智能见解需求分析、范围、场景与验收 |
| [docs/DSH_INTEGRATION.md](docs/DSH_INTEGRATION.md) | DSH Host 插件安装、工具与验证 |
| [docs/LOGICAL_DAG_YAML.md](docs/LOGICAL_DAG_YAML.md) | 逻辑 DAG YAML v2 设计、字段、校验与映射 |
| [docs/METADATA_ONTOLOGY.md](docs/METADATA_ONTOLOGY.md) | 元数据与本体管理模块设计 |
| [docs/TASK_PLANNING.md](docs/TASK_PLANNING.md) | 复杂任务判定、拆分、根因推理与控制点 |
| [docs/NETOPS_SCENARIOS.md](docs/NETOPS_SCENARIOS.md) | 网络运维典型场景与用例 |
| [docs/RESULT_INSIGHT.md](docs/RESULT_INSIGHT.md) | 结果集复用、子集分析、Local/OneQuery/Pipeline 路由 |
| [docs/METRIC_RELATIONS.md](docs/METRIC_RELATIONS.md) | 指标关系、知识规则与根因探索 |
| [docs/LAYERED_ARCHITECTURE.md](docs/LAYERED_ARCHITECTURE.md) | 分层方案、47 项技术穿刺、任务拆分 |
| [docs/DESIGN_DEMO_V1.5.md](docs/DESIGN_DEMO_V1.5.md) | v1.5 单服务 Demo 完整设计存档（算法/接口/实现） |
| [docs/PIPELINE.md](docs/PIPELINE.md) | 当前 Demo Pipeline 实现 |
| [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) | Demo 代码架构 |
| [USAGE.md](USAGE.md) | Demo 使用说明 |

## 附录 C：关键决策记录（ADR 索引）

| ADR | 决策 | 状态 |
|---|---|---|
| ADR-001 | ChatBI DAG 物理无关，source 只引用逻辑表/逻辑 SQL | 已定 |
| ADR-002 | 四类节点：source/transform/analysis/sink | 已定 |
| ADR-003 | 分析插件只引用名称+版本+参数，不携带代码 | 已定 |
| ADR-004 | sink 只声明输出形态，物理格式由 OneQuery/Engine 决定 | 已定 |
| ADR-005 | 安全策略通过 `policy_ref` 传递，租户谓词由 OneQuery 注入 | 已定 |
| ADR-006 | 逻辑→物理映射、路由、编译全部在 OneQuery | 已定 |
| ADR-007 | Engine 只接受标准 Pipeline（不解析逻辑 DAG） | 已定 |
| ADR-008 | Python 代码以不可变 code artifact 引用，DAG 不内联源码 | 已定 |
| ADR-009 | MetaOnt 作为三层唯一事实源，ChatBI 只读取逻辑域 | 已定 |
| ADR-010 | 复杂任务按评分分级；模型提假设，统计/编译/执行确定性 | 已定 |
| ADR-011 | 根因结论必须有本体/知识/证据支撑，无证据标注不确定 | 已定 |
| ADR-012 | NetOps 场景复用同一逻辑 DAG/本体，扩展数据连接器 | 已定 |
| ADR-013 | ChatBI 负责 DAG 调度与长任务监控；执行方只提供执行/状态 API | 已定 |
| ADR-014 | P1：<2W 行且算子 ∈ OneQuery AI 范围 → OneQuery SQL+AI 执行 | 已定 |
| ADR-015 | P2：大规模 → ChatBI 转标准 Pipeline → OneQuery 改写 → Engine 执行 | 已定 |
| ADR-016 | P3：已有结果 → ChatBI Local Skill 执行，不访问外部数据源 | 已定 |
| ADR-017 | 已有结果用 `result_source`（result_id@version）引用，不内联行 | 已定 |
| ADR-018 | 指标关系/知识规则驱动根因探索，相关不单独作为因果 | 已定 |
