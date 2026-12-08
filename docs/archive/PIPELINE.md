# Pipeline 插件运行时

> 智能见解 Agent 的扩展层：把自然语言分析意图编译成可执行的插件任务流。

> **2026-12-08 起本文已被取代。** 这里描述的插件任务流（`pipeline/` 目录、`/api/pipeline/*` 接口、自定义 Python 插件和相关脚本）已从工程中移除，智能见解的分析改由逻辑 DAG 引擎执行，当前的做法见 [DAG_ENGINE.md](../DAG_ENGINE.md)。本文保留作为设计过程的记录，其中的运行方式、接口地址和目录不再有效。

## 1. 能力概览

| 需求 | 实现 | 位置 |
|---|---|---|
| 生成 pipeline 任务流 | `pipeline_design` skill + `pipeline/designer.py` | 确定性模板 / 远程模型生成 |
| 标准数据读取插件 | 5 个 source 插件 | `pipeline/sources.py` |
| 标准算子分析插件 | 20 个 operator 插件，均声明标准参数 | `pipeline/operators.py` |
| 标准 Python 插件（执行生成代码） | `python_transform` | `pipeline/python_plugin.py` |
| 标准写数据 sink 与查看 | 5 个 sink 插件 + `pipeline_sink_view` | `pipeline/sinks.py` |
| 自定义 Python 插件 | 名称 + 参数 + 代码，持久化 | `pipeline/custom.py` |

一次典型的洞察运行现在包含 15 个步骤，其中插入了：

```text
intent → knowledge → scale → load → quality
      → pipeline_design → pipeline_validate → pipeline_execute → pipeline_sink_view
      → anomaly → trend → threshold → contribution → forecast → synthesize
```

## 2. 插件模型

每个插件由 `PluginSpec` 描述：

```python
PluginSpec(
    name="zscore_anomaly",
    title="稳健异常检测",
    kind="operator",            # source | operator | python | custom | sink
    description="...",
    params=[ParamSpec("column", "检测字段", "column", default="revenue"),
            ParamSpec("threshold", "Z 阈值", "number", default=3.5, min=1, max=10)],
    tags=["statistics", "anomaly"],
    output="table",
    category="statistics",
    origin="builtin",           # builtin | custom
)
```

参数类型：`string`、`number`、`integer`、`boolean`、`enum`、`json`、`column`、`columns`、`code`。

执行契约：

```python
handler(node, inputs: list[PluginOutput], ctx) -> PluginOutput
```

`PluginOutput` 包含 `frame`、`metrics`、`artifacts`、`files`、`note`、`error`。

## 3. 插件目录

### 3.1 数据读取（source）

| 插件 | 说明 | 关键参数 |
|---|---|---|
| `warehouse_sql` | 只读数仓读取，支持预设或自定义 SQL | `preset`、`sql`、`start`、`end`、`limit` |
| `csv_source` | 读取 `data/` 下 CSV | `path`、`encoding`、`limit` |
| `inline_source` | 内联行数据 | `rows` |
| `api_source` | 远程 HTTP 读取 / Mock 分页读取 | `mode`、`url`、`preset`、`page_size`、`pages` |
| `memory_source` | 复用本次会话已加载数据集 | `key` |

预设数据集：`monthly`、`daily`、`category`、`region`、`channel`、`segment`、`product`。

### 3.2 分析算子（operator）

| 插件 | 说明 | 关键参数 |
|---|---|---|
| `filter_rows` | 条件过滤 | `column`、`op`、`value`、`value2` |
| `select_columns` | 字段选择 | `columns` |
| `rename_columns` | 字段重命名 | `mapping` |
| `sort_limit` | 排序与 TopN | `by`、`ascending`、`limit` |
| `dedupe` | 去重 | `subset`、`keep` |
| `fill_missing` | 缺失填充 | `column`、`method`、`value` |
| `derive_metric` | 安全表达式派生指标 | `name`、`expr`、`round` |
| `ratio_metric` | 比率指标 | `numerator`、`denominator`、`name`、`scale` |
| `groupby_agg` | 分组聚合 | `by`、`metrics` |
| `rolling_stats` | 滚动统计 | `column`、`window`、`agg`、`shift` |
| `zscore_anomaly` | 稳健异常检测 | `column`、`window`、`threshold`、`method`、`iqr_k` |
| `trend_fit` | 趋势拟合 | `column`、`x`、`name` |
| `threshold_band` | 动态阈值 | `column`、`window`、`k`、`min_periods` |
| `contribution_split` | 贡献度拆解 | `dim`、`value`、`split`、`top_n` |
| `forecast_linear` | 线性预测 | `column`、`horizon`、`seasonal`、`x`、`band` |
| `describe_stats` | 描述统计 | `columns`、`quantiles` |
| `quality_check` | 质量检查 | `keys`、`non_negative` |
| `join_frames` | 数据集关联 | `on`、`how`、`suffix` |
| `rank_values` | 排名与占比 | `by`、`ascending`、`rank_name`、`share_name` |
| `pivot_table` | 透视 | `index`、`columns`、`values`、`aggfunc` |

`metrics` 参数格式：`column:agg[:alias]`，逗号分隔，例如 `revenue:sum:gmv,orders:count:orders`；也接受 JSON 数组。

### 3.3 Python 插件

| 插件 | 说明 | 关键参数 |
|---|---|---|
| `python_transform` | 执行生成或手写 Python 代码 | `code`、`description`、`timeout_ms`、`max_rows` |

代码约定：

```python
df = df.copy()                       # 上游 DataFrame
value = pd.to_numeric(df['revenue'], errors='coerce').fillna(0)
result = pd.DataFrame([...])         # 输出
metrics = {'cv': ...}                # 可选指标
```

可用对象：`df`、`params`、`pd`、`np`、`math`、`json`、`date`、`datetime`、`timedelta`，以及安全内置函数。

### 3.4 自定义插件

持久化在 `data/custom_plugins.json`，通过 API 注册后立即进入插件目录。

内置两个示例：

| 插件 | 说明 | 参数 |
|---|---|---|
| `weekday_profile` | 星期分布指数 | `time_column`、`value_column` |
| `concentration_hhi` | HHI / CR3 集中度 | `dimension`、`value_column` |

### 3.5 写出（sink）

| 插件 | 说明 | 关键参数 |
|---|---|---|
| `table_sink` | 表格写出与查看 | `title`、`limit`、`note` |
| `chart_sink` | 图表写出与查看 | `chart`、`x`、`y`、`title` |
| `json_sink` | JSON 文件，可下载 | `name`、`limit` |
| `csv_sink` | CSV 文件，可下载 | `name`、`limit` |
| `report_sink` | 登记为报告数据源 | `name`、`description` |

文件写入 `data/pipeline_outputs/`，通过 `GET /api/pipeline/outputs/<file>` 下载。

## 4. Pipeline 规范

```json
{
  "name": "insight_pipeline",
  "description": "洞察任务流",
  "nodes": [
    {"id": "src_monthly", "plugin": "warehouse_sql", "title": "读取月度经营数据",
     "params": {"preset": "monthly"}, "inputs": []},
    {"id": "trend", "plugin": "trend_fit", "title": "趋势拟合",
     "params": {"column": "revenue"}, "inputs": ["src_monthly"]},
    {"id": "sink", "plugin": "chart_sink", "title": "趋势图",
     "params": {"x": "month", "y": "revenue"}, "inputs": ["trend"]}
  ]
}
```

规则：

1. source 节点 `inputs: []`。
2. 非 source 节点必须声明上游；省略时默认接上一个节点（join 默认接前两个）。
3. 必须有至少一个 sink。
4. 禁止环路，节点数 ≤ 40。
5. 参数必须匹配插件声明；运行时按类型自动转换。

校验输出：

```json
{
  "ok": true,
  "issues": [],
  "warnings": [{"code": "NO_SINK", "message": "..."}],
  "order": ["src_monthly", "trend", "sink"],
  "node_count": 3,
  "checks": [{"label": "插件已注册", "pass": true}, ...]
}
```

## 5. 生成策略

### 5.1 模板生成（默认，离线可用）

`design_with_template` 根据意图与关键词组合：

- 基础：月度读取 → 滞后基线 → 平滑 → 异常 → 趋势 → Python 指标 → 趋势图 / 摘要表 / 异常 JSON。
- 日粒度：日读取 → 动态阈值 → 自定义星期分布 → 日统计 Python → 日趋势图 / 星期图 / 摘要。
- 结构：品类读取 → 排名 → 自定义集中度 → 品类图 / 集中度表。
- 贡献：品类前后半段拆解 → 贡献图。
- 预测：线性预测 → 预测图。
- 代码：额外插入自定义 Python 节点。

### 5.2 模型生成（配置 Key 后）

`design_with_llm` 把插件目录、用户问题、解析后的意图发给模型，要求返回 Pipeline JSON，随后：

1. `Pipeline.from_dict` 解析；
2. `validate` 全量校验；
3. 任一失败 → 回退模板。

这样模型负责“编排”，统计仍由确定性插件执行。

## 6. API

| 方法 | 路径 | 说明 |
|---|---|---|
| GET | `/api/pipeline/plugins` | 插件目录（含标准参数） |
| GET | `/api/pipeline/plugins/{name}` | 单个插件定义 |
| GET | `/api/pipeline/custom` | 自定义插件列表 |
| POST | `/api/pipeline/custom` | 注册/更新自定义插件 |
| DELETE | `/api/pipeline/custom/{name}` | 删除自定义插件 |
| POST | `/api/pipeline/validate` | 校验 `{question}` 或 `{pipeline}` |
| POST | `/api/pipeline/run` | 校验并执行，返回节点结果与产物 |
| GET | `/api/pipeline/outputs/{file}` | 下载写出文件 |

### 6.1 生成并执行

```powershell
curl.exe -s -X POST http://127.0.0.1:8765/api/pipeline/run `
  -H "Content-Type: application/json" `
  -d '{"question":"分析近 24 个月 GMV 的异常与趋势","llm":false}'
```

响应包含 `ok`、`run.nodes[]`、`run.files[]`、`validation`、`artifacts`。

### 6.2 执行导入的任务流

```json
POST /api/pipeline/run
{"pipeline": {"name":"demo","nodes":[...]}}
```

### 6.3 注册自定义插件

```json
POST /api/pipeline/custom
{
  "name": "pct_change_demo",
  "title": "环比变化",
  "description": "计算数值字段的环比百分比",
  "params": [{"name": "column", "label": "字段", "type": "column", "default": "revenue"}],
  "code": "col = params.get('column') or 'revenue'\ndf = df.copy()\ndf['pct'] = (pd.to_numeric(df[col], errors='coerce').pct_change()*100).round(2)\nresult = df[['pct']].fillna(0)\nmetrics = {'max_abs_pct': float(result['pct'].abs().max())}\n",
  "tags": ["custom", "change"]
}
```

注册后即可在目录中看到，并可被任务流引用。

## 7. 安全模型

Python 插件多层防护：

1. **AST 白名单**：禁止 `import os/sys/subprocess`、`__dunder__`、`eval/exec/open/compile/getattr`、`global/nonlocal`。
2. **受限内置函数**：只暴露安全内置与 `pd/np/math/json/datetime`。
3. **执行时限**：默认 8 秒，通过 trace hook 中断。
4. **行数与体积上限**：代码 20,000 字符、输出 20,000 行。

> 这不是强沙箱。多租户或不可信代码应放到子进程/容器中执行，见 `DESIGN.md` 第 20 章。

## 8. 验证

```powershell
# 单元级：设计、校验、执行、安全、环路、自定义插件
python scripts/smoke_pipeline.py

# HTTP 级：目录、校验、运行、下载、自定义插件、CSV 往返
python scripts/smoke_test_pipeline.py
```

覆盖点：

- 5 类插件均可执行；
- Python 节点产出代码与指标；
- 自定义插件注册、暴露参数、执行、删除；
- 非法代码被拒绝；
- 未知插件、环路、缺 sink 被识别；
- 文件写出与下载；
- CSV 读取 → 聚合 → CSV 写出往返一致。
