# ChatBI 逻辑 Pipeline DAG 设计规范

> **2026-12-08 更新。** 本文是逻辑 DAG 的早期设计；其中提到的 `layered/yaml_dag.py`、`/api/insight/*`、OneQuery 三路径等实现已移除，由逻辑 DAG 引擎 `dag_engine/` 实现，当前的 DSL、接口和规划方式见 [DAG_ENGINE.md](DAG_ENGINE.md) 和 [dag_engine/README.md](../dag_engine/README.md)。其余内容保留作为设计记录。

| 项目 | 内容 |
|---|---|
| 文档版本 | v1.1 |
| 日期 | 2026-11-27 |
| 所属层 | ChatBI（控制面） |
| 状态 | 目标设计 + YAML v2 实现 |
| 关联文档 | [DESIGN.md](../DESIGN.md)、[archive/LAYERED_ARCHITECTURE.md](archive/LAYERED_ARCHITECTURE.md) |

---

## 1. 为什么要单独定义逻辑 DAG

ChatBI 的职责是“把业务问题拆成可分析的任务”，而不是“决定数据从哪读、用什么格式、在哪台引擎跑”。如果 ChatBI 生成的 DAG 里出现：

- `hdfs://.../sales/parquet`
- `jdbc:starrocks://...`
- `format: "parquet"`
- `warehouse_sql` / `spark.sql` / 物理表名
- 内联 Python 代码

那么 ChatBI 就被物理实现绑死：换存储、换引擎、加权限都要改 ChatBI，无法独立演进。

因此本规范定义一层**物理无关**的逻辑 Pipeline DAG：

```text
业务问题
  → 逻辑数据表 + 逻辑读取 SQL
  → 标准 source / transform / analysis / sink 插件
  → 逻辑 DAG
  → ChatBI 调度：OneQuery 物理绑定/改写，或 Pipeline→Engine，或 Local Skill
```

ChatBI 只感知：**逻辑模型、逻辑表、逻辑列、逻辑算子、逻辑输出**。

---

## 2. 设计原则

| 原则 | 要求 |
|---|---|
| 物理无关 | DAG 中不得出现存储路径、文件格式、引擎名、JDBC、分区路径 |
| 逻辑表优先 | source 必须引用逻辑模型中的 dataset/table，不允许物理表名 |
| SQL 是逻辑 SQL | 只允许 ANSI 子集 + 逻辑对象；参数化；无方言 Hint |
| 标准插件 | source/transform/analysis/sink 四类插件统一契约、统一注册、统一版本 |
| 无代码内联 | DAG 不携带 Python/Java 源码；只引用已注册插件或版本化 code artifact |
| 可校验 | 提交前可完成结构、类型、语义、权限引用、物理词禁入校验 |
| 可编译 | 可被 OneQuery（P1）、标准 Pipeline（P2）、Local Skill（P3）执行 |
| 可回放 | DAG + 模型版本 + 插件/代码版本 + 参数可完整复现 |

---

## 3. 逻辑模型引用

DAG 不直接引用物理表，而是引用逻辑模型对象：

| 对象 | 引用方式 | 示例 |
|---|---|---|
| 逻辑数据集/表 | `table` | `retail_sales` |
| 逻辑列 | `columns` | `order_date`、`region`、`revenue` |
| 指标 | `metric` | `gmv`、`refund_rate` |
| 维度 | `dimension` | `region`、`category` |
| 时间窗口 | `time_window` | `last_n_months(3)` 或显式起止 |
| 安全策略 | `policy_ref` | `policy:retail.default` |

逻辑模型负责：

- 指标口径（如 `gmv = sum(revenue)`，排除取消订单）；
- 维度层级与默认时间字段；
- 逻辑表到物理数据集的映射（OneQuery 维护）；
- 行/列权限策略（OneQuery 改写，Engine/Local 校验）。

DAG 顶层记录 `model_version`，保证回放时口径一致。

---

## 4. DAG 结构

### 4.0 推荐格式：YAML v2（新增）

逻辑 DAG 推荐用 YAML 编写，吸收物理 Pipeline 的 stage/port/schema/connection 结构，但不含物理属性：

```yaml
apiVersion: datainsight/v2
kind: LogicalDag
metadata: {name: netops_insight, version: 1.0.0}
spec:
  modelVersion: netops@2026.11
  queryId: q_001
  security: {policyRef: policy:netops.default}
  stages:
    - id: src_kpi
      kind: source
      operator: {name: sql_source, version: "1.0", params: {datasetRef: ds_device_kpi}}
      inputs: []
      outputs:
        - port: output
          schema:
            fields: [{name: ts, type: string, role: time}]
    - id: anomaly
      kind: analysis
      operator: {name: anomaly_detect, version: "1.0", params: {valueColumn: value}}
      inputs: [{port: input}]
      outputs: [{port: output}]
  connections:
    - from: {stage: src_kpi, port: output}
      to: {stage: anomaly, port: input}
  outputs:
    - {name: result, from: anomaly, port: output}
```

要点：

- `stages[]` 对应节点，`operator` 对应插件；
- `connections[]` 显式表达端口级边，支持多输入/多输出；
- `outputs[].schema` 声明字段/类型/角色；
- `spec.datasets[]` 引用逻辑模型，不写物理表/路径；
- 禁止 `engineType`、`spark.*`、`jdbc`、`partition` 等物理字段；
- 早期的 YAML v2 转换器已随 `layered/` 移除；当时的规范存档在 [archive/LOGICAL_DAG_YAML.md](archive/LOGICAL_DAG_YAML.md)。

> 下方 canonical JSON 仍是内部/兼容格式；YAML 是推荐创作格式。

### 4.1 顶层字段

```json
{
  "dag_version": "1.0",
  "query_id": "q_20261112_0001",
  "model_version": "retail@2026.11",
  "nodes": [],
  "outputs": [],
  "security": {"policy_ref": "policy:retail.default", "purpose": "经营分析"},
  "meta": {"created_by": "chatbi", "trace_id": "tr_001"}
}
```

| 字段 | 必填 | 说明 |
|---|---|---|
| `dag_version` | 是 | DAG 规范版本 |
| `query_id` | 是 | 一次分析请求的幂等 ID |
| `model_version` | 是 | 逻辑模型版本 |
| `nodes` | 是 | 节点列表 |
| `outputs` | 是 | 对外输出（至少一个 sink） |
| `security` | 是 | 策略引用与用途，不含租户谓词 |
| `meta` | 否 | 生成来源、trace、标签 |

### 4.2 节点通用字段

```json
{
  "id": "agg_region",
  "kind": "transform",
  "plugin": "aggregate",
  "version": "1.0",
  "title": "按大区汇总 GMV",
  "inputs": ["filter_window"],
  "params": {},
  "output_schema": []
}
```

| 字段 | 必填 | 说明 |
|---|---|---|
| `id` | 是 | DAG 内唯一，snake_case |
| `kind` | 是 | `source` / `transform` / `analysis` / `sink` |
| `plugin` | 是 | 注册表中的插件名 |
| `version` | 是 | 插件版本（semver） |
| `title` | 否 | 给用户看的节点标题 |
| `inputs` | 是 | 上游节点 ID；source 为空 |
| `params` | 是 | 插件参数，必须通过插件 JSON Schema |
| `output_schema` | 否 | 显式声明输出列，便于校验 |

### 4.3 边与依赖

- YAML v2 用显式 `connections[]` 表达端口级边；
- canonical JSON 仍由 `inputs` 隐式表达，不单独维护 `edges`；
- 必须是有向无环图；
- 一个节点可消费多个上游（join/union）；
- sink 节点无下游；
- 输出节点必须可达 source。

### 4.4 输出

```json
{
  "outputs": [
    {"id": "tbl", "node": "sink_table", "mode": "preview", "schema_ref": "agg_region"},
    {"id": "chart", "node": "sink_chart", "mode": "preview"}
  ]
}
```

ChatBI 用 `outputs` 组织 KPI、图表、表格、结论和报告，不关心物理落点。

---

## 5. 四类节点与标准插件

### 5.1 source：标准逻辑读取插件

标准 source 有五个：

| 插件 | 用途 |
|---|---|
| `logical_source` | 从逻辑模型/逻辑表读取（正常问数） |
| `result_source` | 引用已有问数结果（≤5,000 行，追问/二次分析） |
| `api_source` | 从 REST API 读取，标准入参/出参并拍平为二维表（NL2API） |
| `sql_source` | 从数据库执行 SQL 读取（NL2SQL 抽象） |
| `file_source` | 从临时文件读取问数/Skill 结果，供进一步分析 |

`logical_source`/`result_source` 只描述逻辑数据；`api_source`/`file_source` 描述受限的数据获取方式（URL/路径），但不暴露引擎与物理分区。

#### 5.1.1 logical_source

职责：声明“从哪张逻辑表、用哪段逻辑 SQL 读哪些列”，不声明格式与位置。

```json
{
  "id": "src_sales",
  "kind": "source",
  "plugin": "logical_source",
  "version": "1.0",
  "params": {
    "table": "retail_sales",
    "sql": "SELECT order_date, region, revenue FROM retail_sales",
    "columns": ["order_date", "region", "revenue"],
    "time_window": {
      "column": "order_date",
      "start": "2026-08-01",
      "end": "2026-10-31"
    },
    "filters": ["status != 'cancelled'"]
  }
}
```

| 参数 | 必填 | 说明 |
|---|---|---|
| `table` | 是 | 逻辑表/数据集名 |
| `sql` | 否 | 逻辑 SELECT；缺省时读取 `columns` |
| `columns` | 否 | 投影列；缺省由 SQL 推断 |
| `time_window` | 否 | 逻辑时间窗口 |
| `filters` | 否 | 逻辑过滤表达式（AND 组合） |

**禁止**：`path`、`format`、`url`、`jdbc`、`engine`、`partition`、`compression`、`options` 中的物理键。

#### 5.1.2 result_source

引用已有问数结果，用于追问、二次分析、子集分析。结果集由 Result Catalog 管理，DAG 只引用 `result_id + version`，不内联行数据。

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
    "selection": {"type": "row_ids", "ids": ["row_3", "row_4"]},
    "sample": {"type": "head", "n": 5000}
  }
}
```

| 参数 | 必填 | 说明 |
|---|---|---|
| `result_id` | 是 | 结果集 ID |
| `version` | 是 | 固定版本，保证回放 |
| `columns` | 否 | 投影列 |
| `selection` | 否 | `row_ids` / `predicate` / `range` / `sample` / `all` |
| `sample` | 否 | 抽样/截断 |
| `schema_ref` | 否 | 显式 schema 引用 |

规则：

- 单结果 ≤5,000 行（可配置），超限抽样或拒绝；
- 结果过期/失效返回 `RESULT_EXPIRED`，需显式重建；
- 权限继承原查询；selection 不得绕过策略；
- 禁止内联 `rows/data`、物理路径、跨租户未授权引用；
- 执行路径由 ChatBI 决定：≤2W 且 AI 算子→OneQuery；大规模→Pipeline；已有结果→Local。

#### 5.1.3 api_source / sql_source / file_source

`api_source`（NL2API 标准化）：

```json
{
  "id": "src_api",
  "kind": "source",
  "plugin": "api_source",
  "version": "1.0",
  "params": {
    "url": "https://api.example.com/v1/kpi",
    "method": "GET",
    "headers": {"Authorization": "Bearer ${secret:api_token}"},
    "query": {"device_id": "SW-01"},
    "data_path": "data",
    "columns": ["ts", "device_id", "value"],
    "flatten": true
  }
}
```

| 参数 | 必填 | 说明 |
|---|---|---|
| `url` | 是 | REST 地址 |
| `method` | 否 | GET/POST/PUT/PATCH |
| `headers/query/body` | 否 | 标准请求参数，secret 引用不落明文 |
| `data_path` | 否 | 从响应 JSON 提取记录，如 `data.items` |
| `columns` | 否 | 输出列投影 |
| `flatten` | 否 | 嵌套 JSON 拍平（默认 true） |

规则：响应必须是 JSON；数组/`data/items/records/rows` 自动识别；嵌套对象用点号拍平；数组字段转 JSON 字符串；API 超时/非 2xx 返回标准错误。

`sql_source`（NL2SQL 标准化）：

```json
{
  "id": "src_sql",
  "kind": "source",
  "plugin": "sql_source",
  "version": "1.0",
  "params": {
    "datasource": "DTE",
    "sql": "SELECT ts, device_id, value FROM device_kpi WHERE metric = 'in_bps'",
    "table": "device_kpi"
  }
}
```

`sql` 为逻辑 SQL，由 OneQuery/DTE 做物理数据集改写与分域；本地 Demo 直接执行 SQLite。

`file_source`（问数/Skill 结果二次分析）：

```json
{
  "id": "src_file",
  "kind": "source",
  "plugin": "file_source",
  "version": "1.0",
  "params": {
    "path": "insight_results/inputs/q1.json",
    "format": "json",
    "data_path": "data",
    "limit": 5000
  }
}
```

规则：仅允许 `data/` 与系统临时目录；支持 CSV/JSON/JSONL/Parquet；问数/Skill 结果先经 `/api/dag/inputs` 保存到 `dag_inputs/`。

#### 5.1.4 source 插件契约

```text
LogicalSource.resolve(params, model) -> LogicalRelation
ResultSource.resolve(params, result_catalog) -> LogicalRelation
ApiSource.resolve(params, connector) -> LogicalRelation
SqlSource.resolve(params, onequery) -> LogicalRelation
FileSource.resolve(params, storage) -> LogicalRelation
LogicalRelation:
  schema: [{name, type, role, nullable}]
  grain: [logical columns]
  row_estimate_class: unknown | small | medium | large
  capabilities: {projection, filter, aggregate_pushdown}
```

`row_estimate_class` 只是量级提示，精确预估由 OneQuery 完成。

### 5.2 transform：标准逻辑算子

只允许以下标准算子，参数均为逻辑语义：

| 插件 | 作用 | 关键参数 |
|---|---|---|
| `filter` | 行过滤 | `expr`（逻辑表达式/参数） |
| `project` | 列选择/重命名 | `columns`、`rename` |
| `join` | 逻辑关联 | `with`、`on`、`type`（inner/left/right/full） |
| `aggregate` | 分组聚合 | `group_by`、`metrics`（引用逻辑指标） |
| `window` | 窗口/同环比 | `partition_by`、`order_by`、`function`、`frame` |
| `union` | 合并 | `mode`（all/distinct） |
| `sort` | 排序 | `by`、`desc` |
| `limit` | 截断 | `count` |

示例：

```json
{
  "id": "agg_region",
  "kind": "transform",
  "plugin": "aggregate",
  "version": "1.0",
  "inputs": ["filter_window"],
  "params": {
    "group_by": ["region"],
    "metrics": [
      {"metric": "gmv", "as": "gmv"},
      {"metric": "orders", "as": "orders"}
    ]
  }
}
```

规则：

- `metrics` 必须引用逻辑模型指标，不允许写 `SUM(revenue)` 物理表达式；
- `group_by` 必须是维度或维度层级；
- `window` 的 `order_by` 必须是时间维度；
- `join` 必须引用逻辑模型已声明的关系，不允许任意字段拼接。

### 5.3 analysis：标准分析插件

分析插件是“注册在册的逻辑能力”，ChatBI 只引用名称、版本、参数，不携带实现代码。

```json
{
  "id": "anomaly",
  "kind": "analysis",
  "plugin": "anomaly_detect",
  "version": "1.0",
  "inputs": ["src_monthly"],
  "params": {
    "value_column": "gmv",
    "time_column": "month",
    "method": "robust_z",
    "threshold": 3.5,
    "window": 6
  },
  "output_schema": [
    {"name": "month", "type": "date", "role": "time"},
    {"name": "value", "type": "decimal", "role": "metric"},
    {"name": "z_score", "type": "decimal", "role": "metric"},
    {"name": "is_anomaly", "type": "boolean", "role": "flag"}
  ]
}
```

标准分析插件清单（P0）：

| 插件 | 说明 | 可下推 |
|---|---|---|
| `quality_check` | 空值/重复/负值/缺失 | 视实现 |
| `anomaly_detect` | 异常点/水平偏移 | 是 |
| `trend_analyze` | 线性趋势/同比/动量 | 是 |
| `threshold_detect` | 动态阈值/持续越界 | 是 |
| `contribution_split` | 结构贡献/增量拆解 | 是 |
| `forecast_linear` | 线性+季节预测 | 是 |
| `forecast` | 线性预测 + lower/upper 区间 | 是 |
| `period_compare` | 当前/上一等长周期对比、delta/pct | 是 |
| `correlation` | 指标两两相关、Top 对 | 是 |
| `record_extremes` | 记录级 top/bottom 极值 | 是 |
| `proactive_scan` | 主动扫描多指标异常候选 | 视实现 |
| `drilldown` | 维度/层级下钻与占比 | 是 |
| `factor_attribution` | 维度贡献与根因候选 | 是 |
| `metric_tree` | 指标树归因（别名） | 视实现 |
| `python_plugin` | 标准 Python 分析插件（内联 code，沙箱/超时） | 否 |
| `custom:<name>` | 注册的自定义分析插件 | 由 ChatBI 按算子能力路由 |

分析插件 manifest 必须声明：

```json
{
  "name": "anomaly_detect",
  "version": "1.0",
  "kind": "analysis",
  "title": "异常检测",
  "params_schema": {},
  "input": {"min": 1, "schema": "relation", "requires": ["time", "metric"]},
  "output": {"schema": "relation", "adds": ["z_score", "is_anomaly"]},
  "deterministic": true,
  "requires_python": false,
  "cost_class": "low",
  "engine_support": ["local", "engine"]
}
```

`requires_python` 是能力声明，用于 ChatBI 路由；DAG 中不出现代码。

### 5.4 sink：标准逻辑写出插件

sink 只声明“输出成什么形态”，不声明文件格式/路径/表引擎。

| 插件 | 模式 | 说明 |
|---|---|---|
| `table` | `preview` / `materialize` | 表格结果；`materialize` 需给逻辑数据集名 |
| `chart` | `preview` | 图表规格；由 ChatBI 渲染 |
| `dataset` | `materialize` | 物化为逻辑数据集，供后续查询/报告 |
| `export` | `export` | 导出请求；物理格式由 OneQuery/Engine 决定 |
| `file` | `export` | 写入 `data/insight_results/<task_id>/`，输出 CSV/JSON/Parquet + schema sidecar |
| `report` | `report` | 登记为报告数据源 |

> `file` 是本地 Demo 的受限实现：只允许 `data/insight_results/`，路径由 Engine/OneQuery 校验；生产环境应替换为对象存储/结果集服务。

```json
{
  "id": "sink_chart",
  "kind": "sink",
  "plugin": "chart",
  "version": "1.0",
  "inputs": ["agg_region"],
  "params": {
    "chart": "bar",
    "x": "region",
    "y": "gmv",
    "title": "各大区 GMV"
  }
}
```

物化示例：

```json
{
  "id": "sink_dataset",
  "kind": "sink",
  "plugin": "dataset",
  "version": "1.0",
  "inputs": ["agg_region"],
  "params": {
    "target": "logical_dataset:gmv_by_region",
    "write_mode": "overwrite"
  }
}
```

**禁止**：`path`、`format`、`jdbc`、`table`（物理表）、`hdfs`、`starrocks`。

### 5.5 python_plugin：标准 Python 分析插件

ChatBI 支持 LLM 生成 Python 代码，但**不允许把源码内联进 DAG**。标准做法是：

```text
LLM 生成代码 → 静态检查 → 沙箱测试 → 发布为不可变 code artifact
            → DAG 只引用 code_ref + 输入/输出 schema + 参数
```

#### 5.5.1 节点定义

```json
{
  "id": "py_traffic_features",
  "kind": "analysis",
  "plugin": "python_plugin",
  "version": "1.0",
  "inputs": ["src_traffic"],
  "params": {
    "code_ref": "code://netops/traffic_features@3",
    "entry": "run",
    "input_schema": [
      {"name": "df", "type": "relation",
       "columns": [
         {"name": "ts", "type": "timestamp", "role": "time"},
         {"name": "device_id", "type": "string", "role": "dimension"},
         {"name": "in_bps", "type": "decimal", "role": "metric"},
         {"name": "out_bps", "type": "decimal", "role": "metric"}
       ]}
    ],
    "output_schema": [
      {"name": "df", "type": "relation",
       "columns": [
         {"name": "ts", "type": "timestamp", "role": "time"},
         {"name": "device_id", "type": "string", "role": "dimension"},
         {"name": "utilization", "type": "decimal", "role": "metric"},
         {"name": "burst_score", "type": "decimal", "role": "metric"}
       ]}
    ],
    "requirements": ["pandas>=2.0", "numpy>=1.26"],
    "timeout_ms": 60000,
    "memory_mb": 2048,
    "deterministic": true
  }
}
```

| 参数 | 必填 | 说明 |
|---|---|---|
| `code_ref` | 是 | 不可变代码引用：`code://<namespace>/<name>@<version>` 或 `artifact://sha256:<hash>` |
| `entry` | 否 | 入口函数，默认 `run` |
| `input_schema` | 是 | 每个输入的名称、列、类型、语义角色 |
| `output_schema` | 是 | 输出关系必须严格匹配 |
| `requirements` | 否 | 受限依赖清单，由运行时校验 |
| `timeout_ms` | 否 | 超时，默认 60s，上限由平台控制 |
| `memory_mb` | 否 | 内存上限，默认 2GB |
| `deterministic` | 否 | 是否可复现；非确定性需记录随机种子 |

**禁止**：`code`（内联源码）、`path`、`format`、`engine`、`jdbc`、`secrets`。

#### 5.5.2 入参标准

```python
def run(ctx: PluginContext) -> PluginResult:
    ...
```

`PluginContext` 标准字段：

| 字段 | 类型 | 说明 |
|---|---|---|
| `ctx.inputs` | `dict[str, pandas.DataFrame]` | key 为上游节点 ID，顺序与 `inputs` 一致 |
| `ctx.params` | `dict` | 节点参数（不含 code_ref 本身） |
| `ctx.schemas` | `dict[str, list[ColumnSpec]]` | 输入列元数据 |
| `ctx.logger` | `Logger` | 结构化日志，自动带 trace_id |
| `ctx.runtime` | `dict` | 只读：租户、节点 ID、超时、资源 |
| `ctx.emit_metric(name, value)` | `callable` | 上报运行指标 |

输入约束：

- 每个 DataFrame 的列必须与 `input_schema` 完全一致（名称/类型/顺序）；
- 不允修改输入 DataFrame（运行时传副本）；
- 空输入、空表、全 NULL 必须可处理；
- 时间列统一为 timestamp，金额/流量统一为 decimal。

#### 5.5.3 出参标准

```python
@dataclass
class PluginResult:
    data: dict[str, pandas.DataFrame]   # key 为输出名；单输出可省略为 {"out": df}
    metrics: dict[str, float | int | str] = field(default_factory=dict)
    artifacts: list[dict] = field(default_factory=list)  # 表格摘要/图表规格等逻辑产物
    logs: str = ""
```

约束：

- 输出 DataFrame 必须匹配 `output_schema`，否则任务失败；
- 不允许 NaN/Inf 出现在指标列（需显式填充或报错）；
- `metrics` 只能放标量，键名 snake_case；
- `artifacts` 只能是逻辑产物（表格、图表规格、文本摘要），不得包含物理路径；
- 返回行数受 DAG/租户预算限制。

#### 5.5.4 代码产物（Code Artifact）

```json
{
  "code_id": "netops/traffic_features",
  "version": 3,
  "sha256": "9f2c...",
  "entry": "run",
  "language": "python",
  "requirements": ["pandas>=2.0", "numpy>=1.26"],
  "input_schema_ref": "schema://traffic_in@1",
  "output_schema_ref": "schema://traffic_features@1",
  "created_by": "llm",
  "model": "deepseek-flash",
  "prompt_hash": "p_7d1...",
  "status": "approved",
  "tests": [{"name": "sample_10k", "passed": true}],
  "owner": "netops-data"
}
```

规则：

- 不可变：同一 `code_id@version` 不允许覆盖，只能发新版本；
- `status`：`draft` / `sandbox_passed` / `approved` / `deprecated`；
- 生产 DAG 只能引用 `approved`；探索模式可引用 `sandbox_passed`；
- DAG 记录 `code_ref`，回放时解析到同一 hash。

#### 5.5.5 LLM 生成与准入流程

```text
1. 生成：根据 input_schema/output_schema/params/样本（脱敏）生成代码
2. 静态检查：AST 白名单、import 白名单、禁用 eval/exec/open/subprocess/socket
3. 依赖检查：requirements 必须在平台白名单内
4. 沙箱测试：用样本数据跑通，校验输出 schema、空值、边界
5. 发布：写入 code registry（sha256、版本、测试记录）
6. 引用：DAG 使用 code_ref；按风险决定自动批准或人工审核
7. 执行：Engine/Local 沙箱内运行，禁网、只读挂载、资源限制
8. 回退：失败时回退到已注册 analysis 插件或模板
```

业务控制点：

| 控制点 | 规则 |
|---|---|
| 生成范围 | 只允许“非标准分析/特征工程”；标准指标、过滤、聚合必须用标准算子 |
| 代码审核 | 生产默认人工审核；低风险只读分析可自动批准 |
| 资源 | 超时/内存/行数上限；超限终止 |
| 安全 | 禁网、禁文件、禁密钥；容器隔离 |
| 可追溯 | 记录模型、prompt hash、代码 hash、测试结果 |
| 回放 | code artifact 不可变；DAG 固定引用 |

#### 5.5.6 何时使用 python 插件

| 场景 | 建议 |
|---|---|
| 标准聚合/过滤/窗口 | 用 transform 标准算子，不用 Python |
| 已注册的分析算法（异常/趋势/贡献） | 用 analysis 插件，不用 Python |
| 领域特征工程（流量突变分数、拓扑传播） | 可用 Python，需 schema + 测试 |
| 一次性探索脚本 | 探索模式 + sandbox，不进入生产 DAG |
| 含外部 API/文件/密钥 | 禁止；应由 Engine Connector 提供 |

---

## 6. 逻辑 SQL 规范

`logical_source.params.sql` 是逻辑 SQL：

| 项 | 允许 |
|---|---|
| 语句 | 单条 `SELECT`（可含 `WITH`） |
| 子句 | `SELECT/FROM/WHERE/GROUP BY/HAVING/ORDER BY/LIMIT` |
| 标识符 | 逻辑表、逻辑列、逻辑维度 |
| 函数 | 白名单：`SUM/COUNT/AVG/MIN/MAX/ROUND/COALESCE/CAST/SUBSTR/DATE_TRUNC` |
| 参数 | `:start_date`、`:end_date`、`:tenant` 等命名参数 |
| 关联 | 仅逻辑模型声明的关系 |

禁止：

- DDL/DML、`PRAGMA`、`ATTACH`；
- 物理表名、路径、文件格式、引擎 Hint；
- 分号多语句、注释注入；
- 直接写租户/区域谓词（由 OneQuery 注入）。

示例：

```sql
SELECT order_date, region, revenue
FROM retail_sales
WHERE order_date BETWEEN :start_date AND :end_date
  AND status <> 'cancelled'
```

> SQL 只描述“要什么”，不描述“从哪读、怎么读”。

---

## 7. 插件注册表与版本

### 7.1 注册表条目

```json
{
  "name": "logical_source",
  "kind": "source",
  "versions": ["1.0"],
  "params_schema": {},
  "output": "LogicalRelation",
  "physical_agnostic": true
}
```

### 7.2 版本策略

- 插件 semver；DAG 固定 `version`；
- 主版本不兼容时，注册表保留旧版本用于回放；
- 新版本上线前必须通过契约测试（schema/参数/输出）。

### 7.3 能力协商

ChatBI 生成 DAG 时只使用注册表中已发布的能力。路由阶段：

1. 算子超出 OneQuery AI 范围 → 转 P2 Pipeline；
2. Engine 不支持某算子 → 选择等价实现或拒绝，并给出建议；
3. 不支持的 source/sink → 拒绝并提示。

ChatBI 感知“算子能力”，但不感知物理实现；执行路由见 [archive/EXECUTION_ROUTING.md](archive/EXECUTION_ROUTING.md)。

---

## 8. 校验规则

提交前必须通过：

| 类别 | 规则 |
|---|---|
| 结构 | DAG 无环、ID 唯一、source 无 inputs、sink 无下游 |
| 插件 | 插件存在、版本兼容、参数符合 JSON Schema；`python_plugin` 支持内联 `code` 或已批准 `code_ref` |
| 代码 | `python_plugin` 的 `code` 必须通过 `validate_code` 静态检查、禁止危险 import，并有超时；`code_ref` 需 hash 可解析 |
| 类型 | 上游输出 schema 与下游输入兼容 |
| 模型 | 逻辑表/列/指标/维度存在且版本匹配；`result_source` 的 `result_id@version` 存在且未过期 |
| 逻辑 SQL | 可解析、单 SELECT、函数白名单、参数已绑定 |
| 安全 | `policy_ref` 存在；不含租户谓词 |
| 物理禁入 | `logical_source`/`result_source` 禁止路径、格式、引擎、JDBC、物理表名；`api_source`/`file_source` 仅允许受限的 `url`/`path`/`format` 字段 |

`api_source`/`file_source` 的受限字段必须经过域名白名单、`data/` 路径校验与权限检查；不得借此绕过逻辑模型。
| 输出 | 至少一个 sink；output 引用有效 |

物理禁入建议用“字段名 + 值”双重扫描：

```text
字段名：path/format/engine/jdbc/url/partition/compression
值：hdfs:// s3:// file:// parquet orc avro jdbc: starrocks hive spark
```

校验失败返回：

```json
{
  "code": "CB_DAG_INVALID",
  "node_id": "src_sales",
  "message": "source 不允许声明 format 字段",
  "hint": "移除 format，由 OneQuery 绑定物理格式"
}
```

---

## 9. 执行路径与契约

逻辑 DAG 不携带执行引擎信息；ChatBI 的 Execution Orchestrator 按规模/算子/来源选择路径。

### 9.1 P1：OneQuery（≤2W 行 + AI 算子范围）

ChatBI：

```http
POST /v1/execute
`

`json
{
  "request_id": "q_001",
  "logical_dag": {},
  "security_context": {
    "tenant": "t1", "user": "u1", "roles": ["analyst"], "domains": ["east"]
  },
  "options": {"max_rows": 20000}
}
```

OneQuery 返回：

```json
{
  "job_id": "j_001",
  "status": "QUEUED",
  "estimate": {"rows": 12000, "bytes": 7340032},
  "operators": ["aggregate", "anomaly_detect"],
  "policy": {"applied": true}
}
```

### 9.2 P2：Pipeline → OneQuery 改写 → Engine

ChatBI 先把逻辑 DAG 转标准 Pipeline，再请求改写：

```http
POST /v1/pipeline/rewrite
`

`json
{
  "pipeline": {"pipeline_version": "1.0", "nodes": []},
  "security_context": {"tenant": "t1", "user": "u1", "roles": ["analyst"], "domains": ["east"]}
}
```

OneQuery 返回 `rewritten_pipeline + estimate + policy`；ChatBI 再调用：

```http
POST /v1/pipeline/execute
`

`json
{"pipeline": {"...": "rewritten"}, "job_id": "j_002"}
```

Engine 只执行重写后的 Pipeline，不解析逻辑 DAG。

### 9.3 P3：Local Skill

- 输入全部为 `result_source`，且 ≤5,000 行；
- ChatBI Local Skill Engine 在沙箱执行；
- 不访问外部数据源；
- 结果写回 Result Catalog；
- 超出上限/需 join 数仓时升级 P1/P2。

### 9.4 原则

- **ChatBI 决定路由，不决定物理 SQL**；
- ChatBI 不接收物理路径/格式；
- OneQuery 负责逻辑→物理/分权分域改写；
- Engine 只认标准 Pipeline；
- 结果通过 `outputs[].id` 与逻辑 DAG 对齐；
- 三路径结果误差 <0.1%。

完整决策树、接口、失败升级见 [archive/EXECUTION_ROUTING.md](archive/EXECUTION_ROUTING.md)。

---

## 10. 示例

### 10.1 聚合分析：近 3 个月各大区 GMV

```json
{
  "dag_version": "1.0",
  "query_id": "q1",
  "model_version": "retail@2026.11",
  "nodes": [
    {
      "id": "src",
      "kind": "source",
      "plugin": "logical_source",
      "version": "1.0",
      "params": {
        "table": "retail_sales",
        "sql": "SELECT order_date, region, revenue FROM retail_sales",
        "columns": ["order_date", "region", "revenue"],
        "time_window": {"column": "order_date", "start": "2026-08-01", "end": "2026-10-31"}
      }
    },
    {
      "id": "f",
      "kind": "transform",
      "plugin": "filter",
      "version": "1.0",
      "inputs": ["src"],
      "params": {"expr": "status != 'cancelled'"}
    },
    {
      "id": "agg",
      "kind": "transform",
      "plugin": "aggregate",
      "version": "1.0",
      "inputs": ["f"],
      "params": {"group_by": ["region"], "metrics": [{"metric": "gmv", "as": "gmv"}]}
    },
    {
      "id": "tbl",
      "kind": "sink",
      "plugin": "table",
      "version": "1.0",
      "inputs": ["agg"],
      "params": {"mode": "preview", "title": "各大区 GMV"}
    },
    {
      "id": "chart",
      "kind": "sink",
      "plugin": "chart",
      "version": "1.0",
      "inputs": ["agg"],
      "params": {"chart": "bar", "x": "region", "y": "gmv", "title": "各大区 GMV"}
    }
  ],
  "outputs": [
    {"id": "table", "node": "tbl", "mode": "preview"},
    {"id": "chart", "node": "chart", "mode": "preview"}
  ],
  "security": {"policy_ref": "policy:retail.default", "purpose": "经营分析"}
}
```

### 10.2 明细查询：10 个客户

```json
{
  "id": "src_customers",
  "kind": "source",
  "plugin": "logical_source",
  "version": "1.0",
  "params": {
    "table": "customers",
    "sql": "SELECT customer_id, customer_name, segment, region, lifetime_value FROM customers ORDER BY lifetime_value DESC LIMIT 10",
    "columns": ["customer_id", "customer_name", "segment", "region", "lifetime_value"]
  }
}
```

明细查询只产出 `table/preview` sink，不触发分析插件。

### 10.3 洞察：异常 + 趋势

```json
{
  "nodes": [
    {"id": "src_monthly", "kind": "source", "plugin": "logical_source", "version": "1.0",
     "params": {"table": "retail_monthly", "sql": "SELECT month, gmv FROM retail_monthly", "columns": ["month", "gmv"]}},
    {"id": "trend", "kind": "analysis", "plugin": "trend_analyze", "version": "1.0",
     "inputs": ["src_monthly"], "params": {"value_column": "gmv", "time_column": "month"}},
    {"id": "anomaly", "kind": "analysis", "plugin": "anomaly_detect", "version": "1.0",
     "inputs": ["src_monthly"], "params": {"value_column": "gmv", "time_column": "month", "threshold": 3.5}},
    {"id": "chart", "kind": "sink", "plugin": "chart", "version": "1.0",
     "inputs": ["trend"], "params": {"chart": "line", "x": "month", "y": "gmv"}}
  ]
}
```

### 10.4 报告数据源

```json
{
  "id": "sink_report",
  "kind": "sink",
  "plugin": "report",
  "version": "1.0",
  "inputs": ["agg"],
  "params": {"section": "structure", "title": "各品类贡献"}
}
```

报告版式与渲染仍由 ChatBI 负责，sink 只登记数据源。

---

## 11. LLM 生成与修复

ChatBI 的 Planner 负责生成逻辑 DAG：

1. Prompt 注入：逻辑模型、插件注册表、DAG JSON Schema、用户问题与计划；
2. 模型只输出逻辑 DAG，不输出物理信息；
3. 解析后执行第 8 节校验；
4. 失败时做一次“结构化修复”（只允许改字段，不允许引入物理信息）；
5. 仍失败则降级为模板 DAG 或向用户澄清。

建议约束：

- 使用 JSON Schema/函数调用；
- 温度 0.1；
- 生成后先做 schema 校验，再做语义校验；
- 记录 `source=llm/template` 与失败原因，便于评测。

---

## 12. 反模式

| 反模式 | 问题 | 正确做法 |
|---|---|---|
| source 写 `format/path` | ChatBI 绑定物理存储 | 交给 OneQuery 绑定 |
| source 写物理表名 | 换库要改 ChatBI | 引用逻辑表 |
| 内联结果行 | 体积大、权限/审计不可控 | 用 `result_source` 引用 `result_id` |
| 内联 Python 代码 | 无法治理/审计/复用 | 发布为 code artifact，DAG 引用 `code_ref` |
| sink 指定 CSV/Parquet | 输出格式侵入语义层 | 只声明 preview/materialize/export |
| 在 DAG 中写租户谓词 | 权限逻辑分散、易绕过 | `policy_ref` + OneQuery 注入 |
| 使用引擎 Hint | 锁死引擎 | 逻辑算子 + 编译期优化 |
| 指标写 `SUM(revenue)` | 口径不一致 | 引用逻辑指标 `gmv` |

---

## 13. 与早期 Demo 插件任务流的映射

> 早期 Demo 的插件任务流（`pipeline/` 目录和 `/api/pipeline/*`）已从工程移除，当前实现是逻辑 DAG 引擎，见 [DAG_ENGINE.md](DAG_ENGINE.md)。下表保留作为设计过程的记录。

| 当前 Demo | 目标层 | 处理 |
|---|---|---|
| `warehouse_sql`（SQLite） | ChatBI 逻辑 source | 改为 `logical_source`，物理绑定下沉 OneQuery |
| `csv_source` / `api_source` | OneQuery/Engine | 注册为逻辑外部表，DAG 仍只引用逻辑表 |
| `python_transform`（内联代码） | ChatBI analysis | 注册为版本化 analysis 插件，代码在 Engine |
| `table_sink` / `chart_sink` | ChatBI sink | 保留为逻辑 sink |
| `json_sink` / `csv_sink` | ChatBI sink `export` / `dataset` | 物理格式由下游决定 |
| `report_sink` | ChatBI sink `report` | 保留 |
| 自研 `pipeline` DAG JSON | ChatBI/Pipeline | ChatBI 生成标准 Pipeline，OneQuery 改写，Engine 执行 |

---

## 14. 演进与版本兼容

- `dag_version` 与插件 `version` 独立演进；
- 旧 DAG 在新版本下可回放：注册表保留旧插件版本与旧逻辑模型；
- 新增节点类型/字段必须向后兼容（可选字段 + 默认值）；
- 重大不兼容变更提升 `dag_version` 主版本，并提供迁移器。

---

## 15. 验收清单

| 项 | 通过标准 |
|---|---|
| 物理无关 | DAG 中搜索不到路径/格式/引擎/JDBC/物理表名 |
| 逻辑表 | 所有 source 引用逻辑模型已注册表 |
| 逻辑 SQL | 可解析、参数化、函数白名单、无 DML |
| 插件标准 | source/analysis/sink 均有 manifest 与版本 |
| 类型 | 上下游 schema 兼容 |
| 安全 | `policy_ref` 有效，无租户谓词 |
| 可编译 | OneQuery 能把示例 DAG 编译为本地与引擎两条计划 |
| 可回放 | 固定模型/插件/代码版本可复现结果 |
| Python 插件 | `code_ref` 可解析、schema 匹配、沙箱测试通过、无内联代码 |
| LLM 生成 | 50 题集一次合法率 ≥95%，修复后 ≥99% |
