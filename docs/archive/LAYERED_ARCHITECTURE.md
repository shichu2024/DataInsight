# DataInsight 分层架构与穿刺任务（v3.0）

> **2026-12-08 起本文已被取代。** 这里描述的实现（`layered/`、`onequery/`、`compute_engine/` 及相关接口和脚本）已从工程中移除，由逻辑 DAG 引擎 `dag_engine/` 接替，当前的说法见 [../DAG_ENGINE.md](../DAG_ENGINE.md)。本文保留作为设计过程的记录，其中的运行方式、接口地址和目录不再有效。

| 项目 | 内容 |
|---|---|
| 文档版本 | v2.0（对应架构 v3.0） |
| 日期 | 2026-11-13 |
| 范围 | ChatBI / OneQuery / Compute Engine + MetaOnt / Result Catalog |
| 关联 | [DESIGN.md](../DESIGN.md)、[EXECUTION_ROUTING.md](EXECUTION_ROUTING.md)、[LOGICAL_PIPELINE.md](LOGICAL_PIPELINE.md) |

---

## 0. 一页纸摘要

```text
用户 / 前端
  → ChatBI：理解/规划/拆分/逻辑 DAG/校验/调度/长任务监控/总结/报告
       ├─ P1 ≤2W 行 & 算子 ∈ OneQuery AI 范围 → OneQuery（SQL + AI 算子）
       ├─ P2 大规模/任意 Python/复杂 join → DAG→标准 Pipeline → OneQuery 改写 → Engine
       └─ P3 已有问数结果（≤5,000 行）→ ChatBI Local Skill
  → OneQuery：标准 SQL + AI 算子、数据预估、逻辑→物理、分权分域改写
  → Compute Engine：标准 Pipeline 执行、数据源读写、Python/AI 算子
  → MetaOnt：逻辑模型/本体/插件/算子能力/物理映射
  → Result Catalog：结果集版本/TTL/权限/子集
```

关键变化（相对 v2.x）：

1. **ChatBI 拥有 DAG 调度与长任务状态**，不再由 OneQuery 统一托管任务生命周期；
2. **三条执行路径**按规模/算子/结果来源选择；
3. OneQuery 聚焦 SQL + AI 算子、预估、改写，不再编译 Engine Spec；
4. Engine 只执行 ChatBI 生成、OneQuery 改写后的标准 Pipeline；
5. 已有结果在 ChatBI Local Skill 执行，零外部访问。

穿刺：7 组 **47 项 / 约 211 人日**，P0 约 **135 人日**。

可运行的简化实现见 [LAYERS_IMPLEMENTATION.md](LAYERS_IMPLEMENTATION.md)。

---

## 1. 背景与目标

### 1.1 背景

v2.x 设计把路由、生命周期、编译集中在 OneQuery，ChatBI 只生成逻辑 DAG。最新评审要求：

- ChatBI 作为“分析指挥官”，对 DAG 执行与长任务负责；
- 小规模且 AI 算子范围内，直接用 OneQuery SQL+AI 执行；
- 大规模转为标准 Pipeline，OneQuery 只做 source SQL 与分权分域改写；
- 已有问数结果在 ChatBI 本地 skill 引擎执行；
- OneQuery 聚焦 SQL+AI 能力、预估、改写；
- Engine 执行标准 Pipeline。

### 1.2 目标

| 目标 | 说明 |
|---|---|
| 调度归位 | ChatBI 统一路由、提交、监控、重试、取消 |
| 能力归位 | OneQuery 提供 SQL/AI 算子、预估、改写；Engine 执行 |
| 三路径 | 小规模/AI；大规模/Pipeline；已有结果/Local |
| 语义一致 | 三路径共用逻辑 DAG、插件/算子契约、结果误差 <0.1% |
| 安全一致 | OneQuery 改写 + Engine 校验；Local 继承结果权限 |

### 1.3 边界

- 不决定具体 SQL 引擎/计算引擎产品；
- 不包含前端交互细节；
- 不包含最终代码实现。

---

## 2. 总体架构

### 2.1 分层与职责

| 层 | 核心职责 | 不负责 | 关键产物 |
|---|---|---|---|
| **ChatBI** | 理解、规划、拆分、逻辑 DAG 生成/校验、**调度执行、长任务监控**、Local Skill、总结、报告 | 物理改写、数据源连接、集群资源 | `logical_dag`、`execution_plan`、`job`、`analysis_report` |
| **OneQuery** | 标准 SQL + AI 算子、数据预估、逻辑→物理、source SQL/Pipeline 分权分域改写、P1 执行 | 业务语义、报告、DAG 调度、文件写出 | `rewritten_sql`、`rewritten_pipeline`、`estimate` |
| **Compute Engine** | 标准 Pipeline 执行、HDFS/StarRocks 连接、Python/AI 算子、写出、资源隔离 | 逻辑 DAG、业务口径、路由、权限定义 | `dataset`、`files`、`run_metrics` |
| **MetaOnt** | 逻辑模型/本体/插件/代码/算子能力/物理映射/知识 | 执行查询、生成结论 | `model_ref`、`manifest`、`mapping` |
| **Result Catalog** | 结果集版本/TTL/权限/子集 | 业务语义、执行 | `result_id`、`schema`、`lineage` |

### 2.2 设计原则

1. 逻辑/物理分离；
2. 调度与执行分离；
3. 按规模/算子/来源路由；
4. 安全双层（OneQuery 改写 + Engine 校验；Local 继承结果权限）；
5. 可解释/可回放；
6. 适配器隔离。

### 2.3 控制流

```mermaid
sequenceDiagram
  participant C as "ChatBI 调度"
  participant Q as OneQuery
  participant E as Engine
  participant L as Local Skill
  C->>Q: estimate(DAG)
  alt P1 小规模 + AI 算子
    C->>Q: execute(DAG)
    Q-->>C: job/结果
  else P2 大规模
    C->>C: DAG→Pipeline
    C->>Q: rewrite(pipeline)
    Q-->>C: rewritten_pipeline
    C->>E: execute(pipeline)
    E-->>C: 状态/结果
  else P3 已有结果
    C->>L: execute(result_dag)
    L-->>C: 结果
  end
  C->>C: 长任务监控/总结
```

---

## 3. 核心对象与契约

### 3.1 逻辑 DAG

物理无关：逻辑表/逻辑 SQL/标准插件；详见 [LOGICAL_PIPELINE.md](LOGICAL_PIPELINE.md)。

### 3.2 标准 Pipeline

ChatBI 为 P2 生成，OneQuery 改写 source SQL/安全，Engine 执行：

```json
{
  "pipeline_version": "1.0",
  "sources": [{"id": "s1", "type": "sql", "sql": "SELECT ...", "columns": []}],
  "operators": [{"id": "op1", "type": "sql", "inputs": ["s1"], "sql": "..."}],
  "sinks": [{"type": "table", "mode": "preview"}]
}
```

### 3.3 预估与算子范围

- `POST /v1/estimate` 返回 rows/bytes；
- `GET /v1/operators` 返回 AI 算子范围/版本；
- ChatBI 路由依据：结果来源、预估行数（20,000）、算子范围、是否含任意 Python、敏感域。

### 3.4 状态机

ChatBI 统一维护：

```text
CREATED → VALIDATED → ROUTED → SUBMITTED → RUNNING
        → SUCCEEDED / FAILED / CANCELLED / TIMEOUT
FAILED → RETRYING → SUBMITTED
RUNNING → ESCALATED
```

### 3.5 错误码

| 层 | 前缀 | 示例 |
|---|---|---|
| ChatBI | `CB_` | `CB_DAG_INVALID`、`CB_ROUTE_FAILED`、`CB_BUDGET_EXCEEDED` |
| OneQuery | `OQ_` | `OQ_ESTIMATE_FAILED`、`OQ_OPERATOR_UNSUPPORTED`、`OQ_POLICY_DENIED` |
| Engine | `CE_` | `CE_HDFS_AUTH_FAILED`、`CE_PLUGIN_TIMEOUT` |

---

## 4. ChatBI 模块

### 4.1 关键功能

| 域 | 功能 |
|---|---|
| 理解/规划 | 意图、任务树、复杂度分级 |
| DAG | 逻辑 DAG 生成、校验、修复 |
| 调度 | 三路径路由、提交、状态、重试、取消、升级 |
| 长任务 | 状态持久化、事件流、断线恢复、超时 |
| Local Skill | 已有结果本地执行、沙箱、结果写回 |
| 总结/报告 | 结论、证据、报告 |

### 4.2 组件

```text
API/Gateway
  ├─ Conversation
  ├─ Planner（理解/拆分/DAG）
  ├─ DAG Validator
  ├─ Execution Orchestrator（路由/状态/重试）
  ├─ Local Skill Engine（已有结果）
  ├─ Synthesis/Report
  └─ Governance（权限/审计/评测）
```

### 4.3 穿刺

| ID | 主题 | 优先级 | 人日 |
|---|---|---|---|
| C-01~C-10 | 规划/拆分/DAG/总结/评测 | P0/P1 | 39 |
| X-01 | 三路径路由策略 | P0 | 5 |
| X-02 | DAG→标准 Pipeline 编译 | P0 | 6 |
| X-03 | Local Skill Engine | P0 | 6 |
| X-04 | 长任务状态/监控/重试 | P0 | 5 |
| X-05 | Pipeline 执行契约（Engine） | P0 | 4 |
| X-06 | 跨路径一致性 | P1 | 4 |

### 4.4 验收指标

| 指标 | 目标 |
|---|---|
| 路由正确率 | ≥90% |
| DAG 一次合法率 | ≥95% |
| 长任务可恢复 | 断线不丢状态 |
| Local 5,000 行 P95 | ≤2s |
| 跨路径误差 | <0.1% |

---

## 5. OneQuery 模块

### 5.1 关键功能

| 域 | 功能 |
|---|---|
| AI 算子 | 注册、范围、版本、能力 |
| SQL 执行 | P1 SQL+AI（≤2W） |
| 预估 | rows/bytes |
| 映射 | 逻辑→物理 |
| 改写 | source SQL / Pipeline 分权分域 |
| 任务 | P1 状态/取消 |
| 治理 | 配额/缓存/血缘 |

### 5.2 穿刺

| ID | 主题 | 优先级 | 人日 |
|---|---|---|---|
| Q-11 | AI 算子注册/范围 | P0 | 5 |
| Q-12 | P1 SQL+AI 执行 | P0 | 5 |
| Q-13 | 数据预估 | P0 | 4 |
| Q-14 | Pipeline source SQL 改写 + 分权分域 | P0 | 6 |
| Q-15 | 算子一致性 | P1 | 4 |

### 5.3 验收指标

| 指标 | 目标 |
|---|---|
| 预估误差 P80 | ≤30% |
| P1 2W 行稳定 | 是 |
| 改写越权 | 0 |
| 算子范围准确 | 100% 匹配注册表 |

---

## 6. Compute Engine 模块

### 6.1 关键功能

| 域 | 功能 |
|---|---|
| Pipeline | 标准 Pipeline 执行 |
| 读取 | HDFS CSV/JSON/Parquet、StarRocks JDBC |
| 执行 | SQL/Python/AI 算子 |
| 写出 | HDFS、StarRocks |
| 运行时 | 沙箱、资源、容错 |
| 观测 | 日志/指标/血缘 |

### 6.2 穿刺

| ID | 主题 | 优先级 | 人日 |
|---|---|---|---|
| E-01~E-10 | 连接器/沙箱/写出/容错/性能 | P0/P1/P2 | 48 |

### 6.3 验收指标

| 指标 | 目标 |
|---|---|
| 读取吞吐 | 待测基线 |
| 写出幂等 | 重试不重复 |
| 故障恢复 | 单节点失败自动恢复 |
| Pipeline 执行 | 标准 Spec 100% 覆盖 P0 算子 |

---

## 7. MetaOnt / Result / Relations

| 组 | 内容 | 人日 |
|---|---|---|
| M-01~M-08 | 元数据/本体/插件/代码/版本/血缘 | 36 |
| R-01~R-04 | Result Catalog/子集/多结果/血缘 | 14 |
| K-01~K-04 | 指标关系/规则/探索/因果护栏 | 20 |

详见 [METADATA_ONTOLOGY.md](METADATA_ONTOLOGY.md)、[RESULT_INSIGHT.md](RESULT_INSIGHT.md)、[METRIC_RELATIONS.md](METRIC_RELATIONS.md)。

---

## 8. 非功能

| 项 | 要求 |
|---|---|
| 安全 | 分权分域、审计、密钥、双层校验 |
| 可观测 | trace_id 贯穿；三路径统一指标 |
| 性能 | P1 首屏≤2s；P2 异步；Local≤2s |
| 成本 | 预估 + 配额 + 缓存 |
| 回放 | 模型/插件/代码/策略版本固定 |

---

## 9. 穿刺任务拆分

### 9.1 分组与总计

| 组 | 数量 | 人日 | P0 人日 |
|---|---|---|---|
| ChatBI 规划 C | 10 | 39 | 21 |
| 执行 X | 6 | 30 | 26 |
| OneQuery Q | 5 | 24 | 20 |
| Engine E | 10 | 48 | 29 |
| MetaOnt M | 8 | 36 | 15 |
| Result R | 4 | 14 | 8 |
| Relations K | 4 | 20 | 16 |
| **合计** | **47** | **211** | **135** |

### 9.2 工作包与角色

| 包 | 内容 | 角色 |
|---|---|---|
| A 契约 | 逻辑 DAG、Pipeline、安全上下文、算子能力 | 架构 |
| B ChatBI 规划 | C-01~C-05 | ChatBI 后端/算法 |
| C ChatBI 总结 | C-06~C-10 | ChatBI 算法/后端 |
| D 执行调度 | X-01~X-06 | ChatBI 平台 |
| E OneQuery | Q-11~Q-15 | 查询平台 |
| F Engine | E-01~E-05、E-08 | 数据平台 |
| G Engine 运行时 | E-06、E-07、E-09、E-10 | 平台/SRE |
| H MetaOnt | M-01~M-08 | 架构/MetaOnt |
| I 结果/关系 | R-01~R-04、K-01~K-04 | ChatBI/查询平台 |

### 9.3 依赖

```text
A 契约
 ├─ B/C ChatBI
 ├─ D 执行调度（依赖 Q-11/Q-13）
 ├─ E OneQuery
 └─ F/G Engine
H MetaOnt ── A/E
I 结果/关系 ── A/C/E
```

### 9.4 节奏

| 周 | 内容 |
|---|---|
| W0 | A 契约 + 环境 |
| W1–W3 | P0 并行（X/Q/Local/MetaOnt） |
| W4 | 最小闭环：P1/P2/P3 各跑通一条 |
| W5 | 一致性/安全/长任务演练 |
| W6 | 评审与 MVP 排期 |

### 9.5 DoD

ADR + PoC + 基准/准确率 + 边界/降级 + 生产估算 + 跨组评审。

---

## 10. 风险与决策

| 风险 | 缓解 |
|---|---|
| 三路径语义漂移 | 共用 DAG/插件契约 + 一致性测试 |
| ChatBI 调度复杂 | 状态机 + 适配器 + 持久化 |
| Local 越权/访问外部 | 沙箱 + 只读 Result Catalog + 审计 |
| 20K 阈值不准 | 预估校准 + 可覆盖/升级 |
| Pipeline 转换错误 | 编译器校验 + 基准 SQL 对比 |
| 改写绕过 | AST + 红队 + Engine 二次校验 |

待决策：

1. OneQuery AI 算子边界（哪些进 AI 范围）；
2. 20,000 行阈值与升级策略；
3. Local Skill 结果上限（5,000）是否可配；
4. Pipeline 标准规范与 Engine 适配；
5. Result Catalog 存储形态；
6. 长任务状态存储与保留期。
