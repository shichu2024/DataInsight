---
title: Pipeline 任务流设计规范
category: playbook
tags: [pipeline, 任务流, 插件, 算子, python, sink, 读取]
---
# Pipeline 任务流设计规范

智能见解 Agent 会把分析意图编译成一条可执行的插件任务流（pipeline）：

```text
数据读取 source → 标准算子 operator → Python 脚本 python/custom → 写出 sink
```

## 1. 插件类型

| 类型 | 说明 | 标准插件 |
|---|---|---|
| source | 读取数据，无上游 | `warehouse_sql`、`csv_source`、`inline_source`、`api_source`、`memory_source` |
| operator | 表进表出 + 指标 | `filter_rows`、`groupby_agg`、`zscore_anomaly`、`trend_fit`、`threshold_band`、`contribution_split`、`forecast_linear` |
| python | 执行生成的 Python 代码 | `python_transform` |
| custom | 带名称与参数的自定义 Python 插件 | `weekday_profile`、`concentration_hhi` |
| sink | 写出与查看 | `table_sink`、`chart_sink`、`json_sink`、`csv_sink`、`report_sink` |

## 2. 设计约束

1. 必须有至少一个 source 和一个 sink。
2. 每个非 source 节点必须声明上游 `inputs`。
3. 禁止环路；节点数不超过 40。
4. 参数必须来自插件声明的标准参数，类型匹配。
5. 异常检测使用滞后基线（shift(1)），避免持续下跌被自身窗口吸收。
6. 动态阈值窗口 28 天、2.2σ，连续 3 天越界才算持续异常。
7. 预测使用线性趋势 × 月度季节因子，输出区间。
8. Python 节点只允许 pandas/numpy/math/json/re/datetime，禁止文件与系统调用。

## 3. Python 插件的约定

代码中可以访问：

- `df`：上游 DataFrame
- `params`：参数字典
- 每个参数名本身也是变量
- `pd`、`np`、`math`、`json`

必须产出 `result`（或覆盖 `df`），可选 `metrics` 字典：

```python
df = df.copy()
value = pd.to_numeric(df['revenue'], errors='coerce').fillna(0)
result = pd.DataFrame([{'metric': '变异系数', 'value': round(float(value.std() / value.mean() * 100), 1)}])
metrics = {'cv': round(float(value.std() / value.mean() * 100), 1)}
```

## 4. 写出与查看

- `table_sink`：表格预览。
- `chart_sink`：自动识别折线/柱状/排行/占比。
- `json_sink` / `csv_sink`：落盘到 `data/pipeline_outputs/`，通过 `/api/pipeline/outputs/<file>` 下载。
- `report_sink`：把结果登记为报告 Agent 的数据源。

## 5. 自定义插件

自定义 Python 插件持久化在 `data/custom_plugins.json`，暴露：

- `name`：插件名（snake_case）
- `title` / `description`
- `params`：标准参数数组
- `code`：Python 代码

通过 `POST /api/pipeline/custom` 注册，注册后立即出现在插件目录与任务流设计中。
