# 元数据与本体管理模块设计

| 项目 | 内容 |
|---|---|
| 文档版本 | v1.0 |
| 日期 | 2026-11-12 |
| 所属层 | 共享支撑（支撑 ChatBI / OneQuery / Compute Engine） |
| 状态 | 目标设计 |
| 关联文档 | [DESIGN.md](../DESIGN.md)、[LOGICAL_PIPELINE.md](LOGICAL_PIPELINE.md)、[archive/LAYERED_ARCHITECTURE.md](archive/LAYERED_ARCHITECTURE.md) |

---

## 1. 定位

元数据与本体管理模块（Metadata & Ontology Service，简称 **MetaOnt**）是三层共同的“语义与契约中心”：

```text
ChatBI      ── 逻辑模型/指标/维度/关系/插件/本体/知识 ──┐
OneQuery    ── 物理数据集/映射/策略/统计/插件能力 ──────┤── MetaOnt
Engine      ── 插件包/代码产物/物理连接/Schema ─────────┘
```

它解决三个问题：

1. **口径唯一**：同一个指标在 ChatBI、OneQuery、Engine 中定义一致；
2. **契约唯一**：逻辑 DAG、插件、物理映射、安全策略都有唯一注册源；
3. **可推理**：为异常检测、根因分析提供本体、拓扑、依赖与规则。

---

## 2. 职责边界

| 负责 | 不负责 |
|---|---|
| 逻辑模型、数据集、指标、维度、层级、关系定义 | 执行查询、计算指标 |
| 物理数据集映射（位置、格式、分区、列） | 存储实际数据 |
| 标准插件 manifest、版本、参数 Schema | 插件运行时（Engine） |
| 代码产物（code artifact）登记与版本 | 代码执行沙箱（Engine） |
| 本体（类/属性/关系）与拓扑 | 业务结论生成（ChatBI） |
| 知识、规则、阈值、事件日历 | 权限判定执行（OneQuery 策略中心） |
| 版本、发布、废弃、影响分析、血缘 | 报表渲染 |

原则：

- **单一事实源**：ChatBI 不维护自己的指标副本；OneQuery 不维护自己的逻辑表副本；
- **逻辑与物理分域**：ChatBI 只读逻辑域，OneQuery 读物理映射；
- **只读消费 + 治理写入**：消费方只读，变更走发布流程；
- **版本化**：模型/插件/代码/策略均可回放。

---

## 3. 元数据域模型

### 3.1 逻辑域

| 对象 | 关键字段 | 示例 |
|---|---|---|
| Domain | id, name, owner | `netops`、`retail` |
| Logical Dataset | id, domain, grain, columns, default_time | `device_traffic_5m` |
| Column | name, type, role, nullable, unit | `in_bps: decimal/metric/bps` |
| Metric | id, formula, aggregation, filters, unit, owner | `utilization = in_bps / capacity_bps` |
| Dimension | id, hierarchy, default | `device`、`site`、`region` |
| Hierarchy | levels, default_drill_path | `region → site → device → port` |
| Relationship | from, to, cardinality, join_keys | `port.device_id → device.id` |
| Time Semantics | time column, granularity, timezone | `ts`、5m、Asia/Shanghai |

### 3.2 物理域

| 对象 | 关键字段 |
|---|---|
| Physical Dataset | id, type(hdfs/starrocks/…), location, format, columns, partitions, owner |
| Binding | logical_dataset → physical_dataset, column mapping, filters |
| Statistics | row_count, bytes, ndv, min/max, updated_at |
| Partition Policy | column, granularity, retention |
| Quality | freshness, null_rate, tests, last_check |
| Lineage | source → target, job, column-level |

> 物理域只对 OneQuery/Engine 可见；ChatBI 不可见。

### 3.3 插件域

| 对象 | 关键字段 |
|---|---|
| Plugin Manifest | name, kind(source/transform/analysis/sink), version, params_schema, input/output, deterministic, requires_python, cost_class, engine_support |
| Code Artifact | code_id, version, sha256, entry, requirements, status, tests, owner |
| Capability | projection/filter/aggregate pushdown, streaming, batch |
| Execution Scope | onequery_ai / pipeline / local_skill；限行数/算子/引擎版本 |
| Compatibility | dag_version, model_version, engine versions |

### 3.4 本体域（Ontology）

面向根因与拓扑推理：

| 对象 | 说明 | NetOps 示例 |
|---|---|---|
| Class | 实体类型 | `Device`、`Port`、`Link`、`Service`、`Alarm`、`Change` |
| Property | 属性/指标 | `device.vendor`、`port.utilization` |
| Relation | 关系 | `Port belongs_to Device`、`Link connects Port`、`Service depends_on Link` |
| Rule | 推理/诊断规则 | 流量突增 + 端口 up + 无变更 → 可能攻击/异常流量 |
| Constraint | 约束 | 利用率 > 80% 持续 15 分钟告警 |
| Taxonomy | 分类 | 设备类型/厂商/区域层级 |

本体 JSON 示例：

```json
{
  "classes": [
    {"id": "Device", "props": ["id", "vendor", "site_id", "role"]},
    {"id": "Port", "props": ["id", "device_id", "capacity_bps", "status"]},
    {"id": "Link", "props": ["id", "a_port_id", "z_port_id", "latency_ms"]},
    {"id": "Service", "props": ["id", "name", "sla"]}
  ],
  "relations": [
    {"from": "Port", "to": "Device", "type": "belongs_to", "cardinality": "n:1"},
    {"from": "Link", "to": "Port", "type": "connects", "cardinality": "1:2"},
    {"from": "Service", "to": "Link", "type": "depends_on", "cardinality": "n:m"}
  ],
  "rules": [
    {"id": "R_TRAFFIC_SPIKE", "when": "in_bps > 3 * baseline_7d", "then": "candidate_anomaly"},
    {"id": "R_LINK_DOWN", "when": "link.status == 'down'", "then": "service_impact"}
  ]
}
```

### 3.5 知识域

| 对象 | 说明 |
|---|---|
| Metric Dictionary | 指标口径、单位、责任人 |
| Business Rule | 阈值、口径、排除条件 |
| Event Calendar | 大促、割接、维护窗口 |
| Runbook | 故障处置步骤 |
| Known Incident | 历史故障、根因、修复 |
| Glossary | 同义词、业务术语 |

### 3.6 安全域

| 对象 | 说明 |
|---|---|
| Policy | 行过滤、列掩码、租户/域 |
| Policy Binding | 绑定到数据集/列/角色 |
| Data Classification | 敏感级别 |
| Access Log | 谁在何时读取了哪些元数据 |

> 策略执行在 OneQuery；MetaOnt 只提供策略定义与绑定关系。

---

## 4. 关键功能

| 功能 | 说明 | 消费方 |
|---|---|---|
| 注册与发布 | 模型/数据集/指标/插件/代码的 CRUD 与发布 | 全员 |
| 版本与快照 | 语义版本、快照、回滚、兼容性检查 | ChatBI/OneQuery |
| 解析与校验 | `resolve(table/metric/dimension)`、SQL/列校验 | ChatBI |
| 映射解析 | 逻辑→物理、列映射、分区策略 | OneQuery |
| 关系/拓扑 | join 图、依赖图、上下游传播 | ChatBI/OneQuery |
| 本体查询 | 类/属性/关系子图、层级钻取路径 | ChatBI |
| 插件目录 | manifest 查询、参数 Schema、能力协商 | ChatBI/OneQuery/Engine |
| 执行范围 | OneQuery AI 算子范围、Pipeline 算子、Local Skill 能力 | ChatBI 路由 |
| 代码产物 | code artifact 登记、hash、状态、测试 | ChatBI/Engine |
| 影响分析 | 改指标/表/插件影响哪些 DAG/报表 | 治理 |
| 血缘 | 表/列/任务级血缘 | 治理/审计 |
| 搜索 | 按名称/同义词/标签检索 | ChatBI |
| 质量与新鲜度 | 完整性、时效、测试结果 | OneQuery |
| 审计 | 元数据变更与访问审计 | 安全 |

---

## 5. API 轮廓

```text
GET  /v1/models/{model_version}
GET  /v1/datasets/{name}?model_version=
GET  /v1/metrics/{name}
GET  /v1/dimensions/{name}
GET  /v1/relationships?from=&to=
GET  /v1/hierarchies/{name}
GET  /v1/ontology/subgraph?root=&depth=
GET  /v1/plugins?kind=&version=
GET  /v1/plugins/{name}/manifest
GET  /v1/operators?engine=&scope=
GET  /v1/code-artifacts/{code_id}/{version}
POST /v1/resolve                      # 逻辑引用解析
POST /v1/validate/logical-sql         # 逻辑 SQL 校验
POST /v1/impact                       # 影响分析
POST /v1/admin/publish                # 治理写入（审批后）
```

解析示例：

```http
POST /v1/resolve
```

```json
{
  "model_version": "netops@2026.11",
  "refs": [
    {"type": "dataset", "name": "device_traffic_5m"},
    {"type": "metric", "name": "utilization"},
    {"type": "dimension", "name": "device"}
  ]
}
```

返回逻辑 schema、物理映射摘要（仅 OneQuery）、策略标签。

---

## 6. 版本、发布与治理

### 6.1 版本

| 对象 | 版本策略 |
|---|---|
| 模型 | `domain@YYYY.MM`，整体快照 |
| 指标/维度 | 语义版本，主版本不兼容需迁移 |
| 插件 | semver；旧版本保留用于回放 |
| 代码产物 | 不可变递增版本 + sha256 |
| 物理映射 | 与模型版本绑定，可独立热更新 |

### 6.2 发布流程

```text
草稿 → 校验（Schema/依赖/影响分析） → 评审 → 发布 → 订阅通知
```

- 发布前必须通过：字段完整性、类型、SQL 可解析、插件 Schema、映射可达；
- 发布后生成快照，ChatBI/OneQuery 按版本读取；
- 废弃对象保留只读，禁止新 DAG 引用。

### 6.3 质量门槛

| 项 | 要求 |
|---|---|
| 指标口径 | 100% 有公式、单位、负责人 |
| 逻辑数据集 | 100% 有 grain、默认时间列 |
| 物理映射 | P0 数据集 100% 可达 |
| 插件 | 100% 有 params_schema 与输入/输出 |
| 本体 | P0 实体/关系覆盖核心拓扑 |
| 血缘 | P0 指标可追溯到物理列 |

---

## 7. 与三层的集成

### 7.1 ChatBI

- 读取逻辑模型、指标、维度、层级、关系；
- 读取插件目录与 manifest，生成逻辑 DAG；
- 读取本体子图与规则，做根因假设；
- 读取知识/事件日历，做解释；
- **不读取物理映射**。

### 7.2 OneQuery

- 读取物理数据集、列映射、分区、统计；
- 读取策略绑定，做分权分域改写；
- 读取插件能力，做路由与编译；
- 读取 code artifact，做下推打包。

### 7.3 Compute Engine

- 读取插件包/代码产物、依赖清单；
- 读取物理连接配置（经密钥服务）；
- 上报运行指标与血缘事件。

---

## 8. 非功能要求

| 项 | 要求 |
|---|---|
| 可用性 | 99.9%；只读缓存可降级 |
| 延迟 | 解析 P95 ≤50ms；本体子图 P95 ≤200ms |
| 一致性 | 发布后秒级可见；快照隔离 |
| 缓存 | 客户端缓存 + 服务端缓存；版本变更失效 |
| 安全 | 读鉴权、写审批、审计、敏感字段脱敏 |
| 多租户 | 域隔离；跨域引用需授权 |
| 可观测 | 解析失败率、缓存命中、发布事件 |

---

## 9. 技术穿刺列表

| ID | 优先级 | 穿刺问题 | 方法 | 交付物 | 验收标准 | 人日 |
|---|---|---|---|---|---|---|
| M-01 | P0 | 元数据模型如何同时表达逻辑/物理/本体且不混淆？ | 领域建模 + 3 个域样例（零售/NetOps） | Schema、样例、评审记录 | ChatBI 只读逻辑域，OneQuery 可解析物理映射 | 6 |
| M-02 | P0 | 版本与快照如何保证 DAG 可回放？ | 快照 + 语义版本 + 兼容性矩阵 | 版本方案、回放验证 | 固定版本可复现 schema 与映射 | 5 |
| M-03 | P0 | 逻辑 SQL/字段校验如何做到低延迟？ | 解析器 + Schema 缓存 + 预编译 | 校验服务 PoC | P95 ≤50ms，错误可定位 | 4 |
| M-04 | P1 | 本体子图与层级钻取如何支撑根因？ | 图存储/邻接表 + 子图 API | 子图 API、钻取样例 | 3 跳内查询 P95 ≤200ms | 5 |
| M-05 | P1 | 插件 manifest 与代码产物如何治理？ | Manifest Schema + 状态机 + 审批 | 注册中心 PoC | 未批准代码无法被生产 DAG 引用 | 4 |
| M-06 | P1 | 影响分析如何覆盖指标/表/插件变更？ | 依赖图 + 反向遍历 | 影响分析报告 | 改指标可列出受影响 DAG/报表 | 4 |
| M-07 | P1 | 多租户下元数据隔离与共享怎么做？ | 域模型 + 授权 + 视图 | 隔离方案 | 跨域默认不可见，授权可共享 | 3 |
| M-08 | P2 | 血缘采集与列级追溯如何落地？ | 事件 + 解析 + 图存储 | 血缘模型、采集方案 | P0 指标可追溯到物理列 | 5 |

合计约 36 人日；P0 约 15 人日。

---

## 10. 验收清单

| 项 | 标准 |
|---|---|
| 单一事实源 | ChatBI/OneQuery 不再各自维护指标副本 |
| 逻辑/物理隔离 | ChatBI API 不返回物理路径/格式 |
| 可回放 | 固定 `model_version` 可复现 DAG 校验结果 |
| 插件治理 | 所有插件有 manifest/版本/参数 Schema |
| 代码治理 | 代码产物不可变、有 hash、有状态、有测试 |
| 本体 | 核心实体/关系/规则可查询 |
| 安全 | 元数据读鉴权、写审批、审计完整 |
| 性能 | 解析 P95 ≤50ms，子图 P95 ≤200ms |
