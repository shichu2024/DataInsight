# 基于已有问数结果的见解分析设计

| 项目 | 内容 |
|---|---|
| 文档版本 | v1.0 |
| 日期 | 2026-11-12 |
| 所属层 | ChatBI（+ Result Catalog） |
| 状态 | 目标设计 |
| 关联文档 | [DESIGN.md](../DESIGN.md)、[LOGICAL_PIPELINE.md](LOGICAL_PIPELINE.md)、[METADATA_ONTOLOGY.md](METADATA_ONTOLOGY.md) |

---

## 1. 问题

用户已经在历史对话中拿到查询结果（≤5,000 行），继续追问：

```text
第 3 台设备为什么流量突增？
只看华东区的这 20 行，帮我找异常。
把刚才那张表按品类再拆一下。
```

这带来四个设计问题：

1. ChatBI 应该生成什么样的 Pipeline DAG？
2. DAG 在哪里执行（Local Skill / OneQuery / Pipeline）？
3. 历史结果很多，如何定位“某个结果集合中的某部分数据”？
4. 结果会过期/变化，如何保证可回放与一致性？

---

## 2. 业界做法

| 方案 | 做法 | 可借鉴点 |
|---|---|---|
| Snowflake `RESULT_SCAN` | 查询结果可作为临时表再次查询；结果缓存有 TTL | 结果是一等数据集，用 ID 引用 |
| BigQuery destination table | 查询结果写入临时/目标表，后续 SQL 直接引用 | 结果物化 + 引用，而不是把行塞进请求 |
| Databricks result cache / `CACHE TABLE` | 结果缓存到内存/磁盘，后续计算复用 | 缓存与失效策略 |
| DuckDB / Arrow | 进程内 OLAP，DataFrame/Arrow 直接注册为表 | ChatBI Local Skill 执行 |
| OpenAI Code Interpreter / E2B / Jupyter | 沙箱内执行 Python，输入 DataFrame/文件 | 本地 Python 插件的隔离执行 |
| Substrait / Ibis | 逻辑计划跨引擎编译 | 同一逻辑 DAG 编译到本地/远程 |
| OpenLineage | 任务/列级血缘 | 结果血缘与审计 |

结论：

- **结果集应作为一等数据集**（`result_id`），而不是把行数据内联进 DAG；
- **同一逻辑 DAG** 应能编译到 Local Skill / OneQuery / Pipeline；
- **沙箱是执行方式，不是另一套语义**；
- 结果必须有版本、TTL、权限与血缘。

---

## 3. 设计原则

| 原则 | 要求 |
|---|---|
| 结果即数据集 | 用 `result_id + version` 引用，不内联行 |
| 单一语义 | 同一逻辑 DAG 编译到本地/远程，不使用两套算子 |
| 执行归 ChatBI 调度 | 已有结果由 ChatBI Local Skill 执行；需要新数据/join/超限时升级 OneQuery/Engine |
| 版本固定 | DAG 固定结果版本，回放不漂移 |
| 权限继承 | 结果继承原查询的租户/域/列权限 |
| 可失效 | TTL、源数据变更、手动失效；失效后可重建 |
| 可审计 | 谁基于哪个结果做了什么分析 |

---

## 4. 结果目录（Result Catalog）

### 4.1 结果对象

```json
{
  "result_id": "rs_20261112_001",
  "version": 3,
  "conversation_id": "conv_123",
  "query_id": "q_001",
  "tenant": "t1",
  "owner": "u1",
  "schema": [
    {"name": "device_id", "type": "string", "role": "dimension"},
    {"name": "ts", "type": "timestamp", "role": "time"},
    {"name": "in_bps", "type": "decimal", "role": "metric"}
  ],
  "rows": 4821,
  "bytes": 912345,
  "created_at": "2026-11-12T10:00:00+08:00",
  "expires_at": "2026-11-13T10:00:00+08:00",
  "storage": "session_cache",
  "lineage": {"source_tables": ["device_traffic_5m"], "query_dag": "q_001"},
  "policy": {"policy_ref": "policy:netops.default", "masked_columns": []}
}
```

### 4.2 生命周期

```text
CREATED → MATERIALIZED → ACTIVE → EXPIRED / INVALIDATED
                          ↑            │
                          └── REBUILD ─┘
```

| 状态 | 说明 |
|---|---|
| CREATED | 元数据已登记，数据未就绪 |
| MATERIALIZED | 数据可读（Arrow/临时表/缓存） |
| ACTIVE | 可被 DAG 引用 |
| EXPIRED | 超过 TTL |
| INVALIDATED | 源数据变更/手动失效 |

### 4.3 存储形态

| 形态 | 适用 | 说明 |
|---|---|---|
| Arrow / 内存 | ≤5,000 行 | 低延迟，进程内/会话缓存 |
| 临时表（DuckDB/SQLite） | ≤100 万行 | 本地 SQL 复用 |
| 分布式临时表（Spark/StarRocks） | 大规模 | 下推引擎 |
| 对象存储（Parquet） | 长期/共享 | 可重建、可审计 |

> 具体阈值由 Q-12 穿刺校准。

---

## 5. 逻辑 DAG：result_source

新增标准 source 插件 `result_source`，与 `logical_source` 并列，仍然物理无关。

```json
{
  "id": "src_prev",
  "kind": "source",
  "plugin": "result_source",
  "version": "1.0",
  "params": {
    "result_id": "rs_20261112_001",
    "version": 3,
    "columns": ["device_id", "ts", "in_bps"],
    "selection": {
      "type": "row_ids",
      "ids": ["row_3"]
    },
    "sample": {"type": "head", "n": 5000}
  }
}
```

| 参数 | 必填 | 说明 |
|---|---|---|
| `result_id` | 是 | 结果集 ID |
| `version` | 是 | 固定版本，保证回放 |
| `columns` | 否 | 投影列 |
| `selection` | 否 | 子集选择（见第 6 节） |
| `sample` | 否 | 抽样/截断策略 |
| `schema_ref` | 否 | 显式 schema 引用 |

禁止：

- 内联 `rows`/`data`（体积、权限、审计问题）；
- 物理路径/格式/表名；
- 未授权的跨租户结果引用。

### 5.1 完整 DAG 示例

```json
{
  "dag_version": "1.0",
  "query_id": "q_followup_001",
  "model_version": "netops@2026.11",
  "nodes": [
    {
      "id": "src_prev",
      "kind": "source",
      "plugin": "result_source",
      "version": "1.0",
      "params": {
        "result_id": "rs_20261112_001",
        "version": 3,
        "columns": ["device_id", "ts", "in_bps"],
        "selection": {"type": "predicate", "expr": "in_bps > 0"}
      }
    },
    {
      "id": "anomaly",
      "kind": "analysis",
      "plugin": "anomaly_detect",
      "version": "1.0",
      "inputs": ["src_prev"],
      "params": {"value_column": "in_bps", "time_column": "ts", "threshold": 3.5}
    },
    {
      "id": "chart",
      "kind": "sink",
      "plugin": "chart",
      "version": "1.0",
      "inputs": ["anomaly"],
      "params": {"chart": "line", "x": "ts", "y": "in_bps"}
    }
  ],
  "outputs": [{"id": "chart", "node": "chart", "mode": "preview"}],
  "security": {"policy_ref": "policy:netops.default"}
}
```

---

## 6. 子集选择模型

用户说“某部分数据”，需要可执行的 selection：

| 类型 | 参数 | 适用 |
|---|---|---|
| `row_ids` | `ids: ["row_3", ...]` | 用户在表格中勾选行 |
| `predicate` | `expr: "region = 'east'"` | 条件过滤 |
| `range` | `offset`, `limit` | 分页/前 N 行 |
| `sample` | `method`, `n`, `seed` | 抽样 |
| `columns` | 列投影 | 只看部分列 |
| `all` | 全量（≤5,000） | 默认 |

要求：

- 行 ID 必须稳定（结果表带隐藏 `_row_id` 或主键）；
- UI 勾选 → `row_ids`；条件筛选 → `predicate`；
- 选择必须有上限（≤5,000 行）；
- 选择结果可再次作为新 `result_id` 物化（便于追踪）。

---

## 7. 执行路径：Local Skill 还是 OneQuery/Engine？

### 7.1 结论

> **已有问数结果的二次分析，在 ChatBI 的 Local Skill Engine 执行。**
>
> 需要新数据、join 数仓、超过结果上限或敏感域时，升级到 OneQuery（P1）或 Pipeline（P2）。

```text
ChatBI
  → logical_dag(result_source + analysis/sink)
  → Execution Orchestrator
       ├─ P3：Local Skill Engine（≤5,000 行，零外部访问）
       ├─ P1：OneQuery（需要新数据、≤2W 行、AI 算子）
       └─ P2：DAG→Pipeline→OneQuery 改写→Engine（大规模/复杂 join）
  → 结果/事件回 ChatBI
```

### 7.2 路由矩阵

| 条件 | 执行路径 |
|---|---|
| 全部 source 为 result_source，≤5,000 行 | P3 Local Skill |
| 结果 ≤5,000 行，但需要 join 数仓/新查询 | P1 OneQuery |
| 结果 + 新数据，且 >2W 行 / 复杂 join / 任意 Python | P2 Pipeline |
| 跨租户/敏感域 | P2（强制策略与审计） |
| 结果已过期 | 先重建 result_id，再执行 |

### 7.3 为什么 P3 只限已有结果

| 约束 | 说明 |
|---|---|
| 零外部访问 | Local Skill 只读 Result Catalog，不连数仓 |
| 权限继承 | 结果已按原查询策略过滤/掩码 |
| 审计 | 记录 result_id/version/selection/操作人 |
| 语义一致 | 与 P1/P2 共用插件 manifest、code artifact、算子语义 |
| 可复现 | 结果固定版本；本地执行结果写回新 result_id |

超过上限或需要新数据时，不允许本地“偷偷查库”，必须升级 P1/P2。

### 7.4 Local Skill 要求

- 同一插件 manifest 与参数 Schema；
- 同一逻辑算子/AI 算子语义；
- Python 插件必须在沙箱执行，禁网/只读/资源限制；
- 结果写回 Result Catalog，记录 `result_id`；
- 超过 5,000 行或需要外部数据时，升级 P1/P2；
- 执行审计与前端长任务监控由 ChatBI 统一负责。

---

## 8. 多结果与“结果中的结果”

场景：历史里有很多结果，用户指向其中一个子集。

### 8.1 结果定位

| 线索 | 解析 |
|---|---|
| “刚才那张表” | 最近一个 ACTIVE result |
| “第 3 行/选中的 5 行” | row_ids |
| “华东区那部分” | predicate + schema |
| “按品类拆” | 在原结果上做 aggregate |
| “和上一个结果对比” | 两个 result_source + join |

### 8.2 多结果 DAG

```json
{
  "nodes": [
    {"id": "a", "kind": "source", "plugin": "result_source", "version": "1.0",
     "params": {"result_id": "rs_a", "version": 1}},
    {"id": "b", "kind": "source", "plugin": "result_source", "version": "1.0",
     "params": {"result_id": "rs_b", "version": 2}},
    {"id": "j", "kind": "transform", "plugin": "join", "version": "1.0",
     "inputs": ["a", "b"], "params": {"on": ["device_id"], "type": "inner"}},
    {"id": "sink", "kind": "sink", "plugin": "table", "version": "1.0",
     "inputs": ["j"], "params": {"mode": "preview"}}
  ]
}
```

### 8.3 结果版本与失效

- DAG 固定 `result_id@version`；
- 结果过期：返回 `RESULT_EXPIRED`，可选择重建（重跑原 DAG）或改用源表；
- 结果失效：禁止静默替换，必须显式重建并生成新版本；
- 结果共享：同租户/授权用户可读；跨租户默认禁止。

---

## 9. 安全与治理

| 项 | 要求 |
|---|---|
| 权限继承 | 结果继承原查询策略；列掩码继续生效 |
| 行级安全 | selection 不得绕过原策略 |
| 审计 | 记录 result_id、version、selection、使用人、用途 |
| 数据量 | 单结果 ≤5,000 行（可配置）；超限截断/抽样 |
| PII | 结果中的敏感列按策略掩码 |
| TTL | 默认 24h；报告/共享结果可延长 |
| 血缘 | result → 原 query → 源表/列 |

---

## 10. 业界映射

| 本项目 | 业界对应 |
|---|---|
| `result_source` | Snowflake `RESULT_SCAN`、BigQuery destination table |
| Result Catalog | 查询结果缓存/临时表目录 |
| Local Skill | ChatBI 本地沙箱（DuckDB/Arrow） |
| Python 沙箱 | Code Interpreter / E2B / Jupyter |
| 逻辑 DAG 编译 | Substrait/Ibis 跨引擎计划 |
| 血缘 | OpenLineage |

---

## 11. 技术穿刺

| ID | 优先级 | 问题 | 方法 | 交付物 | 验收 | 人日 |
|---|---|---|---|---|---|---|
| R-01 | P0 | 结果目录如何建模/存储/TTL/版本？ | 结果对象 + 缓存 + 失效 | 目录 Schema、PoC | 结果可引用、过期可重建 | 4 |
| R-02 | P0 | 子集选择（row_ids/predicate）如何稳定执行？ | 行 ID + 选择编译器 | selection 规范、测试 | 选择结果可复现、不越权 | 4 |
| R-03 | P1 | 多结果 join 与版本固定如何做？ | result_source 多输入 + 版本校验 | 多结果 DAG 示例 | 结果可对比、版本不漂移 | 3 |
| R-04 | P1 | 结果血缘/审计如何记录？ | 事件 + lineage | 血缘模型 | 可追溯到原查询/源表 | 3 |

合计 14 人日；P0 约 8 人日。

---

## 12. 验收清单

| 项 | 标准 |
|---|---|
| DAG | 使用 `result_source`，不内联行数据 |
| 执行 | 已有结果走 P3 Local Skill；需新数据/超限升级 P1/P2 |
| 子集 | row_ids/predicate/columns 可执行、可复现 |
| 版本 | 固定 result_id@version，过期可重建 |
| 安全 | 权限继承、无越权、审计完整 |
| 一致性 | 同一 DAG 本地/远程结果误差 <0.1% |
| 性能 | 5,000 行 Local Skill 分析 P95 ≤2s |
