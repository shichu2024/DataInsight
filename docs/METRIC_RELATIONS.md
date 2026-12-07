# 指标关系、知识与根因探索设计

| 项目 | 内容 |
|---|---|
| 文档版本 | v1.0 |
| 日期 | 2026-11-12 |
| 所属层 | ChatBI + MetaOnt |
| 状态 | 目标设计 |
| 关联文档 | [DESIGN.md](../DESIGN.md)、[METADATA_ONTOLOGY.md](METADATA_ONTOLOGY.md)、[TASK_PLANNING.md](TASK_PLANNING.md)、[NETOPS_SCENARIOS.md](NETOPS_SCENARIOS.md) |

---

## 1. 问题

基础异常检测与趋势分析是标准算子，但用户经常要求：

```text
设备时延升高是不是丢包导致的？
退款率上升和缺货有关系吗？
为什么华东区的客单价下降，但订单量没变？
```

要回答这些问题，系统需要知道：

1. 指标之间**是什么关系**（派生、依赖、影响、相关、同实体）；
2. 关系**如何表达**（元数据/本体/知识规则）；
3. 关系**如何驱动探索**（先查什么、后查什么、何时停止）；
4. 如何避免把“相关”说成“因果”。

---

## 2. 业界做法

| 领域 | 做法 | 借鉴 |
|---|---|---|
| 语义层/指标平台 | dbt Semantic Layer、Cube、LookML、MetricFlow | 指标公式、维度、join 关系显式化 |
| 知识图谱/本体 | RDF/OWL、属性图（Neo4j） | 实体-关系-规则可查询 |
| 根因分析（RCA） | Google SRE、Netflix、Honeycomb | 时间对齐、拓扑、变更关联 |
| 因果推断 | Pearl 因果图、Granger、DoWhy | 区分相关/因果，需机制与干预证据 |
| 数据血缘 | OpenLineage、Marquez | 指标→源表→任务 |
| 可观测性 | USE/RED、拓扑依赖图 | 指标关系与影响面 |

结论：**指标关系 = 语义层（公式/维度/join）+ 本体（实体/拓扑）+ 知识规则（条件/动作/置信度）+ 统计证据**。

---

## 3. 关系类型

| 类型 | 含义 | 示例 | 可生成的探索 |
|---|---|---|---|
| `derived_from` | 派生关系 | `aov = gmv / orders` | 分解公式，定位分子/分母 |
| `decomposes_to` | 维度/层级分解 | `gmv → category → product` | 下钻/贡献拆解 |
| `depends_on` | 拓扑/服务依赖 | `service → link → port` | 上下游传播 |
| `impacted_by` | 影响假设（有方向/时滞） | `latency ← packet_loss` | 时序对齐、滞后相关 |
| `correlates_with` | 统计相关（无因果） | `refund_rate ~ stockout_rate` | 相关性/条件切片 |
| `same_entity` | 同实体不同指标 | `device.in_bps / device.cpu` | 同对象多指标对比 |
| `precedes` | 时间先后 | `change → anomaly` | 事件窗口对比 |
| `constrained_by` | 约束/阈值 | `utilization < 80%` | 阈值判定 |

关系必须带：

- `direction`：正向/负向/双向；
- `lag`：时滞（秒/分钟/小时）；
- `confidence`：先验置信度；
- `source`：谁定义（语义层/拓扑/知识/人工）；
- `version`：关系版本。

---

## 4. 表示方式

### 4.1 指标图（Metric Graph）

```json
{
  "metrics": [
    {"id": "latency", "unit": "ms", "entity": "link"},
    {"id": "packet_loss", "unit": "%", "entity": "link"},
    {"id": "utilization", "unit": "%", "entity": "link"},
    {"id": "aov", "formula": "gmv / orders", "entity": "order"}
  ],
  "relations": [
    {
      "from": "latency",
      "to": "packet_loss",
      "type": "impacted_by",
      "direction": "positive",
      "lag": "5m",
      "confidence": 0.8,
      "source": "netops.runbook"
    },
    {
      "from": "aov",
      "to": "gmv",
      "type": "derived_from",
      "direction": "positive",
      "confidence": 1.0,
      "source": "semantic_layer"
    }
  ]
}
```

### 4.2 本体图（Ontology Graph）

```json
{
  "classes": ["Device", "Port", "Link", "Service", "Alarm", "Change"],
  "relations": [
    {"from": "Port", "to": "Device", "type": "belongs_to"},
    {"from": "Link", "to": "Port", "type": "connects"},
    {"from": "Service", "to": "Link", "type": "depends_on"},
    {"from": "Alarm", "to": "Device", "type": "raised_on"},
    {"from": "Change", "to": "Device", "type": "affects"}
  ]
}
```

### 4.3 知识规则（Rule）

```json
{
  "id": "R_LATENCY_LOSS",
  "when": {
    "all": [
      {"metric": "packet_loss", "op": ">", "value": 1.0},
      {"metric": "latency", "op": ">", "baseline": "p95", "multiplier": 1.5},
      {"time_order": ["packet_loss", "latency"], "max_lag": "10m"}
    ]
  },
  "then": {
    "candidate": "packet_loss",
    "relation": "impacted_by",
    "confidence": 0.75
  },
  "exclude": ["maintenance_window", "planned_change"],
  "evidence": ["packet_loss 先升，latency 后升", "同一链路", "无割接"],
  "source": "runbook:netops.latency"
}
```

### 4.4 元数据来源

| 来源 | 提供 |
|---|---|
| 语义层 | 指标公式、维度、join |
| 血缘 | 指标→表→任务 |
| 拓扑 | 设备/端口/链路/服务依赖 |
| 变更/告警 | 事件与对象 |
| Runbook | 规则、阈值、处置 |
| 历史故障 | 相似案例、根因 |
| 人工标注 | 关系确认/否定 |

---

## 5. 探索逻辑

### 5.1 总体流程

```text
1. 标准检测：异常/趋势/阈值（确定性）
2. 关系扩展：从异常指标出发，沿 metric graph + ontology 取 1–2 跳
3. 候选排序：规则匹配 + 时间一致性 + 影响覆盖 + 先验置信
4. 生成证据：按关系类型生成对应查询 DAG
5. 执行证据：ChatBI 路由到 OneQuery / Pipeline / Local
6. 评分淘汰：证据强度、滞后、覆盖、反证
7. 输出：根因候选 + 证据 + 置信度；不足则标注不确定
```

### 5.2 关系 → 查询映射

| 关系 | 证据查询 |
|---|---|
| `derived_from` | 分解公式，分别看分子/分母趋势与贡献 |
| `decomposes_to` | 按维度/层级下钻，找贡献最大子项 |
| `depends_on` | 沿拓扑查上游/下游指标与状态 |
| `impacted_by` | 时间序列对齐 + 滞后相关 + 前后对比 |
| `correlates_with` | 相关性、条件切片、控制变量（不做因果断言） |
| `same_entity` | 同对象多指标对比，排除采集异常 |
| `precedes` | 事件窗口前后对比 |
| `constrained_by` | 阈值越界统计 |

### 5.3 探索规则

| 规则 | 内容 |
|---|---|
| E-01 | 先检测后归因，异常未确认不进入根因 |
| E-02 | 每轮最多扩展 1 跳，总跳数 ≤2 |
| E-03 | 每轮候选 ≤5，证据查询 ≤8 |
| E-04 | 优先 `derived_from` / `decomposes_to`（可解释） |
| E-05 | `impacted_by` 必须检查时间先后与滞后 |
| E-06 | `correlates_with` 不得单独作为根因 |
| E-07 | 每轮必须有反证检查（排除维护/割接/采集） |
| E-08 | 证据不足时停止并标注“不确定” |
| E-09 | 预算耗尽即停，输出当前最优候选 |
| E-10 | 结论必须带证据 ID 与置信度 |

### 5.4 评分

```text
score = 0.30*规则匹配 + 0.25*时间一致性 + 0.20*影响覆盖
      + 0.15*证据强度 + 0.10*先验置信
```

- 规则匹配：命中知识规则；
- 时间一致性：因先于果，且在 lag 窗口内；
- 影响覆盖：能解释异常幅度/范围；
- 证据强度：样本量、显著性、稳定性；
- 先验置信：关系/历史案例。

### 5.5 因果护栏

| 护栏 | 规则 |
|---|---|
| 相关≠因果 | `correlates_with` 只做提示，不下因果结论 |
| 机制要求 | 因果候选需有拓扑/公式/规则机制 |
| 时间要求 | 因必须先于果 |
| 干预证据 | 变更/割接/配置修改可作为强证据 |
| 反证 | 必须检查替代解释 |
| 表述 | 使用“可能/证据支持/不确定”，不绝对化 |

---

## 6. 示例

### 6.1 NetOps：时延升高

```text
异常：link L1 latency ↑ 3x
关系：latency impacted_by packet_loss（lag 5m）
      packet_loss depends_on port P1
      P1 belongs_to device D1
规则：R_LATENCY_LOSS
证据：
  - packet_loss 先升（t-4m）
  - 同一链路
  - 无割接
  - 上游端口错包率上升
结论：packet_loss 是候选根因（置信 0.78），建议检查 P1 光模块/链路质量
```

### 6.2 零售：客单价下降

```text
异常：aov ↓ 8%
关系：aov derived_from gmv/orders
      aov decomposes_to category
证据：
  - orders 持平，gmv 下降
  - 品类 A 客单价下降，品类 B 上升
  - 促销折扣率上升
结论：品类 A 折扣加深导致客单价下降（置信 0.72）
```

---

## 7. 与 ChatBI 的集成

- 规划阶段读取关系子图，生成候选假设；
- 每个假设编译为逻辑 DAG（`result_source`/`logical_source` + analysis + sink）；
- 执行交给 OneQuery；
- 结论由模型生成，但必须引用证据对象；
- 关系/规则版本记录在 `analysis_plan`，可回放。

---

## 8. 技术穿刺

| ID | 优先级 | 问题 | 方法 | 交付物 | 验收 | 人日 |
|---|---|---|---|---|---|---|
| K-01 | P0 | 指标关系/本体如何统一表达？ | 图模型 + 语义层/拓扑导入 | Schema、样例图 | 支持 5 类关系、可查询 | 5 |
| K-02 | P0 | 知识规则如何表达与应用？ | 规则 DSL + 版本 + 排除项 | 规则引擎 PoC | 规则可执行、可解释 | 5 |
| K-03 | P0 | 探索算法如何控制跳数/预算/停止？ | 图扩展 + 评分 + 预算 | 探索器 PoC | 3 跳内、无死循环、可终止 | 6 |
| K-04 | P1 | 如何防止相关被说成因果？ | 护栏 + 证据模板 + 评测 | 护栏规则、评测集 | 因果误报率 <5% | 4 |

合计 20 人日；P0 约 16 人日。

---

## 9. 验收清单

| 项 | 标准 |
|---|---|
| 关系 | 指标/实体/规则可查询、可版本化 |
| 探索 | 先检测后归因，1–2 跳，预算内停止 |
| 证据 | 每个候选有证据查询与结果 |
| 因果 | 相关不单独下结论，有机制/时间/反证 |
| 可回放 | 关系/规则版本固定 |
| 可解释 | 结论带证据 ID、置信度、关系路径 |
