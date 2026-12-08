# DAG 调度与执行路由设计（v3.0 架构评审）

> **2026-12-08 起本文已被取代。** 这里描述的实现（`layered/`、`onequery/`、`compute_engine/` 及相关接口和脚本）已从工程中移除，由逻辑 DAG 引擎 `dag_engine/` 接替，当前的说法见 [../DAG_ENGINE.md](../DAG_ENGINE.md)。本文保留作为设计过程的记录，其中的运行方式、接口地址和目录不再有效。

| 项目 | 内容 |
|---|---|
| 文档版本 | v1.0 |
| 日期 | 2026-11-13 |
| 所属层 | ChatBI（调度）+ OneQuery + Compute Engine |
| 状态 | 目标设计 |
| 关联文档 | [DESIGN.md](../DESIGN.md)、[LOGICAL_PIPELINE.md](LOGICAL_PIPELINE.md)、[RESULT_INSIGHT.md](RESULT_INSIGHT.md) |

---

## 1. 架构评审结论

最新评审明确：

1. **ChatBI 负责 DAG 调度执行与长任务状态监控**；
2. 执行按策略分三条路径：
   - **P1 小规模 + AI 算子范围内**：下发 OneQuery，用 SQL + AI 算子执行；
   - **P2 大规模**：ChatBI 把 DAG 转成标准 Pipeline，经 OneQuery 改写 source SQL + 分权分域后，由 Compute Engine 执行；
   - **P3 已有问数结果**：在 ChatBI 本地 skill 引擎执行；
3. **OneQuery** 负责标准 SQL + AI 算子、SQL 改写、数据预估；
4. **Compute Engine** 负责标准 Pipeline 执行与数据源读写。

```text
用户
  → ChatBI：理解/规划/拆分/DAG/校验/调度/长任务监控/总结
       ├─ P1：OneQuery（SQL + AI 算子，<2W 行）
       ├─ P2：DAG → Pipeline → OneQuery 改写 → Engine 执行（大规模）
       └─ P3：Local Skill Engine（已有结果数据）
```

---

## 2. 三条执行路径

| 路径 | 触发条件 | 执行方 | 输入 | 输出 |
|---|---|---|---|---|
| **P1 OneQuery AI** | 预估 <20,000 行，且所有算子 ∈ OneQuery AI 算子范围，无任意 Python | OneQuery（SQL + AI 算子） | 逻辑 DAG | 结果集 + job 状态 |
| **P2 Pipeline** | 预估 ≥20,000 行，或算子超出 AI 范围，或含任意 Python/复杂 join/敏感域 | ChatBI 转 Pipeline → OneQuery 改写 → Engine | 逻辑 DAG → 标准 Pipeline | 结果 + 文件 + job 状态 |
| **P3 Local Skill** | 输入全部来自已有问数结果（`result_source`），且 ≤5,000 行 | ChatBI 本地 skill 引擎 | 结果 DAG | 结果 + 审计 |

### 2.1 决策顺序

```text
1. 若 DAG 的所有 source 都是 result_source
     → P3 Local Skill
     → 若需要 join 数仓/超出结果上限 → 升级 P1/P2

2. 调 OneQuery /estimate 预估 rows/bytes
   ├─ 预估失败 → P2（安全默认）
   ├─ rows < 20,000 且 operators ⊆ OneQuery AI 范围 且 无任意 Python
   │     → P1 OneQuery AI
   └─ 否则 → P2 Pipeline

3. 策略覆盖（租户/敏感域/用户指定）
   - 敏感域/跨域 → P2
   - 用户强制 local/onequery/pipeline → 按指定，失败回退
```

### 2.2 为什么这样分

| 路径 | 优势 | 约束 |
|---|---|---|
| P1 | 低延迟、SQL 成熟、AI 算子统一 | 只支持注册算子，不支持任意 Python |
| P2 | 大规模、任意 Python、拓扑复杂 | 需要 DAG→Pipeline 转换与改写 |
| P3 | 零网络、低延迟、结果已在内存 | 只对已有结果，受结果上限/权限约束 |

---

## 3. 算子范围

### 3.1 OneQuery AI 算子范围

OneQuery 提供两类能力：

| 类别 | 示例 | 说明 |
|---|---|---|
| 标准 SQL 算子 | filter/project/join/aggregate/window/union/sort/limit | 编译为 SQL |
| AI 算子 | anomaly_detect、trend_analyze、threshold_detect、contribution_split、forecast、quality_check | 注册在 OneQuery，SQL UDF/AI 服务执行 |

算子注册信息：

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

### 3.2 范围判定

```text
operators_in_scope = all(
  dag.nodes[kind in (transform, analysis)].plugin in OneQueryAI.scope
)
```

以下情况视为超出范围：

- 任意 `python_plugin`（code artifact）；
- 未注册的自定义分析插件；
- 需要跨库 join / 引擎特有算子；
- 需要写 HDFS/StarRocks（sink materialize/export）时由 Pipeline 执行。

补充（v1.1）：`api_source`/`file_source` 由 P1 本地 OneQuery 执行；`python_plugin` 固定走 P2 Engine。P1 不执行任意 Python，避免绕过沙箱。

---

## 4. P1：OneQuery SQL + AI 算子

### 4.1 调用

```http
POST /v1/execute
{
  "request_id": "q_001",
  "logical_dag": {},
  "security_context": {"tenant": "t1", "user": "u1", "roles": ["analyst"], "domains": ["east"]},
  "options": {"max_rows": 20000}
}
```

OneQuery：

1. 校验 DAG；
2. 逻辑→SQL/AI 算子计划；
3. 分权分域改写；
4. 执行；
5. 返回 `job_id` 与结果。

### 4.2 约束

- 只接受 AI 范围内的算子；
- 不接受任意 Python；
- 结果 >20,000 行时截断或建议升级 P2；
- 执行审计、血缘、配额。

---

## 5. P2：DAG → Pipeline → 改写 → Engine

### 5.1 步骤

```text
ChatBI
  1. 逻辑 DAG → 标准 Pipeline（source/operator/ai_operator/sink）
  2. 调 OneQuery /v1/pipeline/rewrite：
       - source SQL 逻辑→物理
       - 分权分域改写（行过滤/列掩码）
       - 返回 rewritten_pipeline + estimate + policy
  3. 调 Engine /v1/pipeline/execute（rewritten_pipeline）
  4. 订阅 job 状态
```

### 5.2 标准 Pipeline

```json
{
  "pipeline_version": "1.0",
  "pipeline_id": "p_001",
  "nodes": [
    {
      "id": "src",
      "kind": "source",
      "source": {
        "type": "logical_sql",
        "table": "retail_sales",
        "sql": "SELECT order_date, region, revenue FROM retail_sales"
      },
      "schema": []
    },
    {
      "id": "agg",
      "kind": "operator",
      "operator": "aggregate",
      "inputs": ["src"],
      "params": {"group_by": ["region"], "metrics": [{"metric": "gmv", "as": "gmv"}]}
    },
    {
      "id": "out",
      "kind": "sink",
      "sink": {"type": "table", "mode": "preview"},
      "inputs": ["agg"]
    }
  ]
}
```

### 5.3 OneQuery 改写

```http
POST /v1/pipeline/rewrite
{
  "pipeline": {},
  "security_context": {...}
}
```

返回：

```json
{
  "pipeline": { "...": "source.sql 已替换为物理 SQL，注入租户/区域谓词/列掩码" },
  "estimate": {"rows": 1200000, "bytes": 7340032000},
  "policy": {"applied": true, "policy_ref": "policy:retail.default"},
  "lineage": {"source_tables": ["hive.retail.sales_fact"]}
}
```

### 5.4 Engine 执行

```http
POST /v1/pipeline/execute
{ "pipeline": { "rewritten..." }, "job_id": "j_001" }
```

Engine：

- 按 source 连接器读取（HDFS/StarRocks/…）；
- 执行 SQL/Python/AI 算子；
- 写出；
- 返回状态/结果。

### 5.5 约束

- Pipeline 是 ChatBI 产物，OneQuery 只改写 source/安全，不改业务语义；
- Engine 不解析逻辑 DAG；
- Python 插件必须引用 code artifact；
- 改写前后做语义等价校验（抽样/基准 SQL）。

---

## 6. P3：Local Skill Engine（已有结果）

### 6.1 触发

- 所有输入均为 `result_source`；
- 结果 ≤5,000 行；
- 不需要访问数仓新数据。

### 6.2 执行

```text
ChatBI Local Skill Engine
  - 加载 Result Catalog（Arrow/内存）
  - 执行逻辑 DAG（标准算子/AI 算子/python_plugin）
  - 沙箱：禁网、只读、超时/内存限制
  - 结果写回 Result Catalog（新 result_id）
  - 审计：result_id/version/selection/操作人
```

### 6.3 约束

- 本地不访问外部数据源；
- 权限继承原结果；
- 结果上限 5,000 行，超出升级 P1/P2；
- Python 插件必须 code artifact；
- 与 P1/P2 使用同一插件契约/算子语义。

### 6.4 为什么放在 ChatBI

- 结果已在会话内，零网络最低延迟；
- 不产生新的数据访问，权限边界清晰；
- 由 ChatBI 统一调度与监控。

---

## 7. ChatBI 调度与长任务监控

### 7.1 调度器职责

| 能力 | 说明 |
|---|---|
| 路由 | 按第 2 节选择 P1/P2/P3 |
| 提交 | 调 OneQuery/Engine/Local |
| 状态 | 统一状态机与事件 |
| 重试 | 可重试错误、幂等 |
| 取消 | 传播到执行方 |
| 超时 | 分级超时 |
| 断点 | 保存 DAG/结果引用 |
| 升级 | P3→P1/P2、P1→P2 |
| 审计 | 路径、job、结果、权限 |

### 7.2 状态机

```text
CREATED → VALIDATED → ROUTED → SUBMITTED → RUNNING
        → SUCCEEDED / FAILED / CANCELLED / TIMEOUT
FAILED → RETRYING → SUBMITTED
RUNNING → ESCALATED（升级路径/重跑）
```

### 7.3 执行适配器

| 适配器 | 接口 |
|---|---|
| OneQuery | `/v1/execute`、`/v1/jobs/{id}`、`/v1/cancel` |
| Engine | `/v1/pipeline/execute`、`/v1/jobs/{id}`、`/v1/cancel` |
| Local | 进程内任务，状态写入本地任务表 |

### 7.4 长任务

- 任务状态持久化（DB）；
- 前端 SSE/WebSocket 订阅；
- 断线重连按 `job_id` 拉快照；
- 超时/失败按策略重试，不重复写；
- 完成后触发总结/报告。

---

## 8. 失败与升级

| 场景 | 处理 |
|---|---|
| P1 算子不支持 | 转 P2 |
| P1 结果超 2W | 转 P2 |
| P1 执行失败（可重试） | 重试；仍失败转 P2 |
| P3 结果超限/需 join | 转 P1/P2 |
| P2 改写失败 | 返回策略错误，不执行 |
| Engine 失败 | 重试/降级/告警 |
| 预估失败 | 默认 P2 |

---

## 9. 一致性与测试

- 同一 DAG 在 P1/P2/P3 的结果误差 <0.1%（可比较指标）；
- 分权分域在三路径一致；
- 插件/算子语义一致；
- 路径切换不改变业务口径；
- 回归集覆盖：零售、NetOps、结果追问。

---

## 10. 技术穿刺

| ID | 优先级 | 问题 | 交付物 | 验收 | 人日 |
|---|---|---|---|---|---|
| X-01 | P0 | 三路径路由策略（规模/算子/安全/结果） | 路由矩阵、决策树 | 路由正确率 ≥90% | 5 |
| X-02 | P0 | 逻辑 DAG → 标准 Pipeline 编译 | 编译器、Schema | 覆盖 P0 算子、可执行 | 6 |
| X-03 | P0 | ChatBI Local Skill Engine | 本地运行时、沙箱 | 5,000 行 P95≤2s、隔离 | 6 |
| X-04 | P0 | 长任务状态机/监控/重试 | 状态机、事件、持久化 | 断线恢复、取消≤5s | 5 |
| X-05 | P0 | Pipeline 执行契约（Engine） | Spec、接口、状态 | 端到端跑通 | 4 |
| X-06 | P1 | 三路径结果一致性 | 对比框架、容差 | 误差<0.1% | 4 |
| Q-11 | P0 | OneQuery AI 算子注册/范围 | 注册中心、Scope API | 范围可查询、版本化 | 5 |
| Q-12 | P0 | P1 SQL+AI 算子执行 | 执行器 PoC | 2W 行内稳定 | 5 |
| Q-13 | P0 | 数据预估服务 | 预估器、误差报告 | P80 误差≤30% | 4 |
| Q-14 | P0 | Pipeline source SQL 改写 + 分权分域 | 改写器、测试集 | 100% 无越权 | 6 |
| Q-15 | P1 | 逻辑算子 ↔ OneQuery AI 算子一致性 | 映射表、契约测试 | 语义一致 | 4 |

合计 54 人日；P0 约 46 人日（X/Q 两组）。

---

## 11. 验收清单

| 项 | 标准 |
|---|---|
| 路由 | 三路径按规则选择，可解释、可覆盖 |
| P1 | 2W 行内、AI 范围内 SQL+AI 执行成功 |
| P2 | DAG→Pipeline→改写→Engine 全链路成功 |
| P3 | 已有结果本地执行，零外部访问 |
| 安全 | 三路径分权分域一致、无越权 |
| 监控 | 长任务可查、可取消、可重试、可恢复 |
| 一致性 | 跨路径结果误差 <0.1% |
