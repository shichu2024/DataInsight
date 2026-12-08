# 逻辑 DAG YAML 定义优化设计（v2）

> **2026-12-08 起本文已被取代。** 这里描述的实现（`layered/`、`onequery/`、`compute_engine/` 及相关接口和脚本）已从工程中移除，由逻辑 DAG 引擎 `dag_engine/` 接替，当前的说法见 [../DAG_ENGINE.md](../DAG_ENGINE.md)。本文保留作为设计过程的记录，其中的运行方式、接口地址和目录不再有效。

| 项目 | 内容 |
|---|---|
| 文档版本 | v1.0 |
| 日期 | 2026-11-27 |
| 状态 | 设计先行稿，随后实现 |
| 参考 | `pipeline-demo.yaml`（物理数据集 + 执行引擎 Pipeline） |
| 关联 | [DESIGN.md](../DESIGN.md)、[LOGICAL_PIPELINE.md](LOGICAL_PIPELINE.md)、[LAYERS_IMPLEMENTATION.md](LAYERS_IMPLEMENTATION.md) |
| 目标 | 用 YAML 统一描述逻辑 DAG，吸收物理 Pipeline 的 stage/port/schema/connection 设计，同时保持物理无关 |

---

## 1. 为什么优化

当前逻辑 DAG 是 JSON `nodes[] + inputs[]`：

```json
{
  "dag_version": "1.0",
  "nodes": [
    {"id": "src", "kind": "source", "plugin": "sql_source", "params": {}},
    {"id": "op", "kind": "analysis", "plugin": "anomaly_detect", "inputs": ["src"], "params": {}}
  ]
}
```

问题：

| 问题 | 影响 |
|---|---|
| 边只有 `inputs` 节点 ID | 多输入 join 无法表达“哪个输入接哪个端口” |
| 无输出端口 | 一个算子多个输出（如 ALERT normal/alert）无法表达 |
| 无显式 schema | 上下游类型校验弱，LLM 生成容易字段错位 |
| 无 stage 名称/显示名 | UI 与排障只能看内部 ID |
| 无 logical dataset 引用 | source 参数散落，模型版本不可追踪 |
| 无 configs/security 顶层 | 执行预算、超时、策略不统一 |
| 只有 JSON | 人工评审、版本 diff、产品集成不友好 |

`pipeline-demo.yaml` 的成熟做法：

- 顶层 `name/displayName/type/modelVersion/configs`；
- `tasks[].stages[]` 每 stage 有 `id/name/inputs/outputs/plugin`；
- `outputs[].port` + `schema.fields[]`；
- `connections[]` 显式 `from(stage,port) -> to(stage,port)`；
- `plugin` 带 `stageType/version/properties`；
- 多 stage 可多输入、多输出、分支。

逻辑 DAG 应吸收这些**结构能力**，但去掉物理属性（`engineType`、`dataset.type`、`spark.*`、`sink.mode` 等）。

---

## 2. 设计目标

1. **YAML 一等公民**：逻辑 DAG 可直接用 YAML 编写、评审、版本化；
2. **显式端口与连接**：支持多输入、多输出、分支；
3. **schema 契约**：stage 输出声明字段/类型/角色，供校验与 UI；
4. **逻辑数据集引用**：source 引用 `datasets[]`，不写物理表/路径；
5. **执行配置与安全分层**：`configs`/`security` 在 spec 顶层；
6. **物理无关**：不出现引擎、格式、分区、Spark、JDBC；
7. **兼容现状**：v1 JSON 继续可用；内部统一转 canonical DAG；
8. **可校验**：结构、端口、schema、DAG、插件、策略；
9. **可执行**：转换后直接进入现有 P1/P2/P3 路由。

---

## 3. 总体结构

```yaml
apiVersion: datainsight/v2
kind: LogicalDag
metadata:
  name: netops_insight_demo
  displayName: 网络运维智能见解
  version: 1.0.0
  labels:
    domain: netops
spec:
  modelVersion: netops@2026.11
  queryId: q_20261127_001
  type: insight
  configs:
    execution.mode: auto
    execution.maxRows: "20000"
    task.timeout: 10m
    analysis.maxSubtasks: "5"
  security:
    policyRef: policy:netops.default
    purpose: 网络巡检
  datasets: []
  stages: []
  connections: []
  outputs: []
```

### 3.1 顶层字段

| 字段 | 必填 | 说明 |
|---|---|---|
| `apiVersion` | 是 | `datainsight/v2` |
| `kind` | 是 | `LogicalDag` |
| `metadata.name` | 是 | 机器名，snake_case |
| `metadata.displayName` | 否 | 展示名 |
| `metadata.version` | 是 | DAG 版本（semver） |
| `metadata.labels` | 否 | 域/场景标签 |
| `spec.modelVersion` | 是 | 逻辑模型版本 |
| `spec.queryId` | 是 | 幂等请求 ID |
| `spec.type` | 否 | `query` / `insight` / `pipeline` |
| `spec.configs` | 否 | 执行配置（非物理） |
| `spec.security` | 是 | 策略引用/用途；不含租户谓词 |
| `spec.datasets` | 否 | 逻辑数据集引用 |
| `spec.stages` | 是 | 节点 |
| `spec.connections` | 是 | 端口级边 |
| `spec.outputs` | 是 | 对外输出 |

---

## 4. Stage 定义

```yaml
stages:
  - id: src_kpi
    name: 读取设备 KPI
    kind: source
    operator:
      name: sql_source
      version: "1.0"
      params:
        datasetRef: ds_device_kpi
        columns: [ts, device_id, metric, value]
    inputs: []
    outputs:
      - port: output
        schema:
          name: device_kpi
          type: record
          fields:
            - {name: ts, type: string, role: time}
            - {name: device_id, type: string, role: dimension}
            - {name: metric, type: string, role: dimension}
            - {name: value, type: double, role: measure}
```

| 字段 | 必填 | 说明 |
|---|---|---|
| `id` | 是 | DAG 内唯一 |
| `name` | 否 | 显示名 |
| `kind` | 是 | source / transform / analysis / sink |
| `operator.name` | 是 | 注册插件名 |
| `operator.version` | 是 | 插件版本 |
| `operator.params` | 是 | 逻辑参数 JSON |
| `inputs` | 是 | 输入端口声明 `{port,name}`；source 为空 |
| `outputs` | 否 | 输出端口 + schema；sink 为空 |

### 4.1 与物理 stage 的差异

| 物理 Pipeline | 逻辑 DAG |
|---|---|
| `plugin.name: FILE` | `operator.name: logical_source` / `file_source` |
| `plugin.engineType: sparkBatch` | 不出现 |
| `plugin.properties.dataset.name` | `datasets[]` + `datasetRef` |
| `plugin.properties.sink.mode` | 不出现；由执行层决定 |
| `plugin.stageType` | `kind` |
| `stage.id: Stage_xxx` | 稳定语义 ID（如 `src_kpi`） |
| 无 modelVersion | `spec.modelVersion` |

---

## 5. Connection 与端口

```yaml
connections:
  - from: {stage: src_kpi, port: output}
    to: {stage: anomaly, port: input}

  - from: {stage: anomaly, port: alert}
    to: {stage: alert_sink, port: input}

  - from: {stage: anomaly, port: normal}
    to: {stage: normal_sink, port: input}
```

规则：

- `from.stage` 必须存在且声明该输出端口；
- `to.stage` 必须存在且声明该输入端口；
- 同一输入端口只能有一条入边；
- 同一输出端口可 fan-out 多条；
- 连接必须构成 DAG；
- 至少一个 sink 可达 source。

### 5.1 多输出语义

逻辑层保留多输出端口。转换到当前 canonical DAG 时：

- 所有下游共享同一算子输出 DataFrame；
- `port` 记录在 `output_ports`/`input_ports`，供未来 ALERT 分支执行；
- 当前执行器不按端口拆分数据，文档明确“端口路由已建模、分支执行后续实现”。

这样既兼容 `pipeline-demo.yaml` 的 ALERT 双输出结构，又不会被物理实现绑死。

---

## 6. 逻辑数据集

```yaml
datasets:
  - id: ds_device_kpi
    model: device_kpi
    grain: device/metric/5min
    columns:
      - {name: ts, type: timestamp, role: time}
      - {name: device_id, type: string, role: dimension}
      - {name: metric, type: string, role: dimension}
      - {name: value, type: double, role: measure}
```

- `id` 是 DAG 内引用名；
- `model` 指向 MetaOnt 逻辑模型；
- 不写 `format/path/jdbc/table` 物理属性；
- source 可以用 `datasetRef`，也可以保留 `sql`/`table` 兼容。

---

## 7. Canonical 映射

YAML 先转换为内部 canonical DAG（v1 结构），不重写执行器：

```text
spec.stages[]       -> nodes[]
  id                -> id
  kind              -> kind
  operator.name     -> plugin
  operator.version  -> version
  name              -> title
  operator.params   -> params
  outputs[0].schema -> output_schema
  outputs           -> output_ports
  inputs            -> input_ports

spec.connections[]  -> nodes[].inputs（按 to.stage 聚合，保持连接顺序）
spec.outputs[]      -> outputs[]
spec.configs        -> configs
spec.security       -> security
metadata/spec       -> dag_version/query_id/model_version/meta
```

映射后仍走：

```text
logical_to_pipeline -> rewrite_pipeline -> P1/P2/P3
```

---

## 8. 校验规则

| 类别 | 规则 |
|---|---|
| 顶层 | apiVersion/kind/metadata/spec 必填；version 合法 |
| stage | ID 唯一、kind 合法、operator 必填、params 为对象 |
| 端口 | connection 两端 stage/port 存在；输入端口唯一入边 |
| DAG | 无环；至少一个 sink；sink 可达 source |
| schema | 字段名唯一；type 在允许集合；source 输出 schema 必填（建议） |
| 数据集 | datasetRef 存在；model 非空；不出现物理键 |
| 安全 | policyRef 必填；出现 tenant 谓词拒绝 |
| 物理禁入 | engineType、spark.*、format、path、jdbc、partition 等 |
| 输出 | outputs 至少一个；from/port 有效 |

---

## 9. 兼容策略

1. `POST /api/layers/execute` 继续接受 `logical_dag`（v1 JSON）；
2. 新增 `dag_yaml`/`logical_dag_yaml` 字段，接受 v2 YAML 字符串；
3. 新增 `/api/insight/dag/validate`、`/api/insight/dag/compile`；
4. `scripts/validate_logical_dag.py` 支持 CLI 校验；
5. 现有 planner 仍产出 v1 canonical；后续可切换为 YAML 模板；
6. `pipeline-demo.yaml` 不直接执行，只作为结构参考。

---

## 10. 实施计划

| 步骤 | 内容 |
|---|---|
| 1 | 本文档 + `logical-dag-demo.yaml` 示例 |
| 2 | `layered/yaml_dag.py`：load/validate/convert |
| 3 | API：`/api/insight/dag/validate`、`/api/insight/dag/compile`；layers/insight 接受 YAML |
| 4 | CLI：`scripts/validate_logical_dag.py` |
| 5 | 测试：`scripts/smoke_logical_yaml.py` |
| 6 | 更新 LOGICAL_PIPELINE §4、DESIGN v3.3、README |
| 7 | 回归 smoke_layers / insight_sources / app smoke；提交 |

---

## 11. 非目标

- 不实现物理 Pipeline YAML 的调度、Spark 资源池、checkpoint；
- 不实现多输出端口的数据拆分执行（只建模与校验）；
- 不把 `engineType` 写入逻辑 DAG；
- 不允许 YAML 直接携带任意 Python 代码（`python_plugin` 仍走 code 参数与校验）；
- 不改变 P1/P2/P3 路由规则。

---

## 12. 验收

- YAML 示例可通过 `validate`；
- 转换后的 canonical DAG 可被 `/api/layers/execute` 执行；
- 多输入/多输出连接校验正确；
- 物理键出现在逻辑 DAG 时被拒绝；
- v1 JSON 不回归；
- 文档/测试/提交完成。
