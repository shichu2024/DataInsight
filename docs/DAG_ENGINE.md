# 逻辑 DAG 引擎：应用接入说明

| 项目 | 内容 |
|---|---|
| 文档版本 | v1.2 |
| 日期 | 2026-12-10 |
| 引擎设计 | [dag_engine/README.md](../dag_engine/README.md)、[../DESIGN.md](../DESIGN.md) 第 17 节 |
| 状态 | 已接入应用，替换了早期的分层 Demo（`layered/`、`onequery/`、`compute_engine/`） |

本文说明应用如何使用逻辑 DAG 引擎：怎么启动、界面上能做什么、有哪些接口、DSL 怎么写、怎么验证。
引擎内部的实现见 `dag_engine/` 目录下的文档。

---

## 1. 组成

```text
应用（DataInsight）                       逻辑 DAG 引擎（dag_engine/，不引用应用代码）
┌──────────────────────────────┐          ┌──────────────────────────────────────────┐
│ web/dag.html + js/dag.js     │  HTTP    │ DSL 解析 → 规则校验 → 字符 DAG 图         │
│   DAG 工作台                  │ ───────► │   → 选择执行器 → 逐个节点执行 → 结果存储  │
├──────────────────────────────┤          │                                          │
│ server/dag_api.py            │          │ 执行器：QE（单表 sql、sink）              │
│   /api/dag/* 接口             │ ───────► │        Local（全部节点）                  │
├──────────────────────────────┤          │        Spark（全部节点、pipeline 子任务） │
│ server/dag_service.py        │          │                                          │
│   按应用配置生成引擎、运行记录 │ ───────► │ 外部组件都是接口，当前用本地替身：        │
│   输出下载、保存输入          │          │   QE → 本地 QE 替身     接口 → urllib      │
├──────────────────────────────┤          │   文件 → 数据目录      存储 → 本地目录    │
│ agent/insight_planner.py     │          │   pipelinemgr → 进程内                   │
│   一句话 → DSL               │ ───────► │                                          │
│ agent/insight_summarizer.py  │          │                                          │
│   运行结果 → 结论和证据       │ ◄─────── │                                          │
└──────────────────────────────┘          └──────────────────────────────────────────┘
```

应用中只有 `server/dag_service.py`、`server/dag_routing.py` 和 `agent/insight_operators.py` 引用 `dag_engine`。`dag_service` 把应用的数据目录、QE 地址、接口地址交给引擎，`dag_routing` 读取路由配置文件：

| 应用的配置 | 交给引擎的对象 |
|---|---|
| `config.QE_BASE_URL`（环境变量 `DATAINSIGHT_QE_BASE_URL`，默认为空） | QE 的地址。为空时用应用自己提供的 QE 替身（见 3.4）；设置后连接真实的 QE |
| `config.QE_TOKEN`（环境变量 `DATAINSIGHT_QE_TOKEN`，默认为空） | 调用 QE 时带的令牌（`Authorization: Bearer`），只在设置了 QE 地址时有意义 |
| `config.DATA_DIR` | 文件读取的根目录；file 节点只能读 `dag_inputs/`、`pipeline_inputs/`、`demo/` 之下的文件 |
| 应用自己的地址和端口 | api 节点的基地址；只能访问 `/api/demo/` 开头的接口 |
| `config.DAG_OUTPUT_DIR`（`data/dag_outputs/`） | 各个执行器写入结果的地方（`hdfs/`、`hofs/`、`sync/`） |
| `config.DAG_INPUT_DIR`（`data/dag_inputs/`） | `/api/dag/inputs` 保存查询结果的地方 |
| `config.DAG_MAX_TABLE_ROWS`（默认 500000） | 单个节点产出的表的行数上限，超过就报错，不截断 |
| `config.DAG_ROUTING_FILE`（环境变量 `DATAINSIGHT_DAG_ROUTING`，默认为空） | 路由规则：执行器的先后顺序、各自适合的数据规模、停用的执行器。为空时使用默认规则 |

逻辑表名到物理表名的映射（`retail_sales` → `fact_orders`、`customers` → `dim_customer` 等）也登记在 `dag_service.py`。

---

## 2. 启动与界面

```powershell
python app.py --port 8765
```

启动时日志里会打印引擎的结构图和 5 个示例 DAG 的字符图，之后每次运行前打印这次运行的 DAG 图，运行中逐个节点打印状态。
打开 <http://127.0.0.1:8765/dag.html>（左侧栏的「DAG 工作台」）：

| 区域 | 能做什么 |
|---|---|
| 左：编辑 | 从示例载入 DSL；或输入一句话的问题和可选的 context，由规划器生成 DSL。可以直接修改 DSL。「校验并画图」列出违规项并画出图。 |
| 中：DAG 图 | 字符画出的 DAG，每个节点旁有状态标记：`..` 未开始、`>>` 执行中、`OK` 成功、`!!` 失败、`--` 未执行。下方是选中的执行器、被排除的执行器及原因、逐条事件。可以放慢速度（0 / 250 / 800 毫秒）观察节点状态的变化。 |
| 右：输出 | 运行结束后按输出项切换查看：表格（带预览和 CSV 下载）、图表、统计结论。下方是最近 50 次运行，点击可以回看和载入它当时的 DSL。 |

---

## 3. 接口

所有接口都在 `/api/dag/` 之下。请求体里的 `dsl` 可以是 JSON 对象，也可以是一段 JSON 文本（界面上的编辑框）。
请求无法处理时返回 400，错误码 `BAD_REQUEST`，说明写清了原因（例如「DSL 不是合法的 JSON」）。

| 方法 | 地址 | 请求 | 返回 |
|---|---|---|---|
| GET | `/api/dag/catalog` | — | 算子、逻辑表、执行器、校验规则、示例 |
| POST | `/api/dag/validate` | `dsl`、`name` | `ok`、`violations`、`graph`、`route`。校验不通过时 `route` 为空，`graph` 是只含结构的图 |
| POST | `/api/dag/graph` | `dsl`、`name`、`statuses`、`engine` | 按节点状态画出的 `graph` |
| POST | `/api/dag/run` | `dsl`、`name` | 完整的运行结果，含 `events` |
| POST | `/api/dag/stream` | `dsl`、`name`、`delay_ms`（0–2000） | 每产生一个事件推送一行 JSON（NDJSON），每行附上此时的 `graph`；最后一行是 `type=result` |
| GET | `/api/dag/runs` | — | 最近的运行，新的在前；不含 DSL 和数据预览 |
| GET | `/api/dag/runs/{run_id}` | — | 一次运行的完整结果，含 DSL |
| GET | `/api/dag/runs/{run_id}/outputs/{name}` | — | 下载一项输出：表格是 CSV，其余是 JSON |
| POST | `/api/dag/plan` | `question`、`context` | `plan`（数据源、复杂度、步骤、DSL、规划本身的提示）和引擎的 `check` |
| POST | `/api/dag/plan/run` | `question`、`context`、`webhook`（可选） | `plan`、`check`、`result`、`summary`、`pushed` |
| POST | `/api/dag/inputs` | `rows`（对象数组）、`name` | 保存成 `dag_inputs/<名称>.json`，返回 `file_path`，file 节点可以直接读取 |

运行结果的结构：

```text
run_id、name、status（succeeded / failed）、graph、route（engine、候选、被排除的执行器及原因）
outputs   每项输出的 kind、rows、location 和预览
error     失败时的错误码、节点、说明
events    逐个节点的事件：run_start、route、subtask_start、node_start、node_detail、node_ok、node_error、node_skipped、subtask_end、run_end
```

`/api/bootstrap` 的 `dag` 一段给出引擎是否可用、示例数量和结果目录。

`/api/dag/catalog` 中与路由有关的是三项：`engines`（参与路由的执行器及其先后顺序）、`executors`（每个执行器的声明）、`routing`（当前的路由规则）。

### 3.1 规划

规划器把一句话变成一份 DSL，是确定性的，不做推理：

1. **判断数据来源**。`context` 里的说明优先（`url` → 接口，`file_path` → 文件，`result_id` → 已有的查询结果），其次看问题里有没有网址或文件名，都没有就用数仓（`context.table`，默认 `retail_sales`）。`context.filters` 和 `time_range` 会变成 sql 节点的过滤条件和时间范围。
2. **识别分析步骤**。按问题里出现的关键词找出要做哪些分析（巡检、异常、趋势、对比、极值、下钻、关联、预测），按出现的先后排列，最多 5 个。
3. **生成 DSL**。数据源节点在第一个子任务里，分析节点在第二个子任务里，最后是 sink。每个分析步骤对应一个内置算子：按时间或维度的汇总用 `groupby_agg`，取极值用 `filter_sort`，统计描述用 `summary_stats`。

`context` 中可以用来说明问题的字段：

| 字段 | 作用 |
|---|---|
| `table` | 数仓中的逻辑表名 |
| `value_column`、`time_column`、`dimension` | 指标列、时间列、分组维度 |
| `filters` | 过滤条件数组：`{name, operator, values}` |
| `time_range` | `{start, end}` |
| `url`、`method`、`file_path`、`result_id` | 指定数据来源 |

规划器在 `plan.validation` 里列出它自己发现的问题，例如没有识别出要做的分析、已有的查询结果需要先通过 `/api/dag/inputs` 保存。
DSL 能否执行由引擎判断，结论在 `check` 里。

### 3.2 总结

`/api/dag/plan/run` 的 `summary` 只根据实际的运行结果生成：`headline`（一句话结论）、`findings`（取值最高的对象、统计结论）、`evidence`（每项输出的位置和行数，失败时是错误）、`recommendations`、`confidence`。

| 情况 | 置信度 |
|---|---|
| 运行失败 | 0.2 |
| 运行成功但没有数据（没有输出，或表格一行都没有） | 0.3 |
| 运行成功，只有统计结论和图表，没有表格 | 0.7 |
| 运行成功，返回了表格 | 0.8 |

### 3.3 主动巡检

`scripts/proactive_scan.py` 通过 `/api/dag/plan/run` 巡检一张指标表，并把总结推送到指定的 `webhook`。不加 `--once` 时每隔 `--interval` 秒（默认 300）巡检一次：

```powershell
python scripts/proactive_scan.py --table device_kpi --metric in_bps --webhook http://127.0.0.1:9000/hook --once
```

### 3.4 QE 接口的本地替身

引擎的 sql 节点通过 QE 的查询接口取数：`POST /rest/dte/v1/queryengine/query/sql`。当前项目没有真实的 QE，应用在自己的服务上提供了这个接口的替身（`server/qe_mock.py`），引擎按同样的地址和格式调用它。对接真实的 QE 时，把环境变量 `DATAINSIGHT_QE_BASE_URL` 指向真实的 QE，引擎、DSL 和 `/api/dag/*` 接口都不用改。

| 项目 | 约定 |
|---|---|
| 方法和地址 | `POST /rest/dte/v1/queryengine/query/sql`，例如 `http://127.0.0.1:8765/rest/dte/v1/queryengine/query/sql` |
| 请求体 | `query`（查询语句，必填）、`args`（按顺序绑定到 `?` 的参数值）、`routingPolicy`（路由信息，`dataSourceName` 必须是已登记的逻辑表或数仓中的表）、`context`（`limit` 是本次最多返回的行数，`marker` 是上一页返回的翻页标记）、`dataSourceVariables`、`partitions`。各字段的长度上限和格式按接口文档校验 |
| 成功 | 状态码 200。`retCode` 为 0，`data.columns` 是各列的类型，`data.results` 是查询结果（每行一个对象），`data.queryId` 是本次查询的编号，还有下一页时 `data.marker` 是翻页标记 |
| 失败 | 状态码 500。`retCode` 为 1001（请求不合法）、2001（SQL 执行失败）或 2002（数据源不存在），`retInfo` 是原因 |

```powershell
Invoke-RestMethod -Method Post -Uri http://127.0.0.1:8765/rest/dte/v1/queryengine/query/sql `
  -ContentType "Application/json" -Body '{"query": "select region, sum(revenue) as revenue from fact_orders group by region", "routingPolicy": [{"dataSourceName": "retail_sales", "dataGranularity": "15m"}], "context": {"limit": 100}}'
```

替身按请求中的 SQL 查询本地数仓 `data/warehouse.db`：数仓只读打开，只执行 SELECT 或 WITH 开头的语句。接口文档中的动态参数视图（`@{参数}`）、`SEARCH_AFTER` 翻页和分区查询，替身只校验请求格式，不做模拟。

出错时的 `retCode` 取值和翻页的含义是接口文档没有写明、这里自行约定的内容，对接真实的 QE 时需要核对（`dag_engine/docs/00_QUESTIONS.md` 的 Q85–Q90）。

### 3.5 执行器与路由规则

引擎自带 QE、Local 和 Spark 三个执行器，当前项目直接使用它们。自带的执行器可以关闭、替换，也可以从外部增加执行器（写法见 [DAG_ROUTING.md](DAG_ROUTING.md)）。要调整执行器的先后顺序、各自适合的数据规模，或者停用某个执行器，写一个 JSON 文件，用环境变量 `DATAINSIGHT_DAG_ROUTING` 指向它，重启应用后生效：

```json
{"priority": ["local"], "disabled": ["spark"]}
```

写法、路由的过程和常见配置的效果见 [DAG_ROUTING.md](DAG_ROUTING.md)。

---

## 4. DSL 速查

DSL 是一个 JSON 对象，每个键是一个子任务，值是节点数组；`{"pipeline": true, "nodes": [...]}` 表示这个子任务交给 pipelinemgr 执行。

```json
{
  "取数": [
    {"id": "sales", "type": "sql", "params": {"table": "retail_sales", "columns": ["region", "channel", "revenue"],
                                                "timeRange": {"timestamp": "order_date", "start": "2026-10-01", "end": "2026-10-31"}}}
  ],
  "分析": [
    {"id": "by_channel", "type": "python", "operator": "groupby_agg", "inputs": [{"ref": "${sales}"}],
     "params": {"group_by": ["channel"], "aggs": {"revenue": ["sum", "mean"], "profit": "sum"}}},
    {"id": "stats", "type": "python", "operator": "summary_stats", "inputs": [{"ref": "${by_channel}"}],
     "params": {"columns": ["revenue"]}},
    {"id": "out", "type": "sink", "outputs": ["data", "chart", "text"],
     "inputs": [{"ref": "${by_channel}"}, {"ref": "${stats.chart}"}, {"ref": "${stats.text}"}]}
  ]
}
```

| 节点类型 | 参数 | 说明 |
|---|---|---|
| `sql` | `table`、`columns`、`joins`、`timeRange`、`filter`、`criteria`、`dataGranularity` | 从数仓取数，由 QE 执行 |
| `api` | `url`、`method`、`body`、`columns` | 调用接口，只写路径，基地址和白名单在引擎配置里 |
| `file` | `path`、`format`、`limit` | 读取允许目录内的 CSV / JSON / JSONL / Parquet |
| `python` | `operator`、`params` | 一个算子。内置 `filter_sort`、`groupby_agg`、`missing_values`、`summary_stats` |
| `sink` | `outputs`、`inputs` | 最后一个节点，声明这次运行对外给出哪些输出 |

引用写成 `${节点 id}` 或 `${节点 id.输出键}`（例如 `summary_stats` 产出 `chart`、`stats`、`text` 三个键）。
引用别的子任务里的节点时，只能引用那个子任务的最后一个节点。

最常用的规则：

- sink 必须是最后一个子任务的最后一个节点；pipeline 子任务里不能有 sink。
- 节点的参数必须符合算子登记的参数清单，多写或少写都通不过校验。
- file 节点的路径必须在允许的目录内，api 节点的地址必须在白名单内。

完整的规则表（V0–V18）和路由规则见 [dag_engine/README.md](../dag_engine/README.md)，5 个可以直接运行的示例在 `dag_engine/examples/`。

---

## 4.1 智能见解如何用到引擎

聊天里的“智能数据见解”已经跑在引擎上。一次提问对应一个名为“经营洞察”的 DAG，子任务按计划里的算子增减：

| 子任务 | 内容 |
|---|---|
| 取数 | 一个 sql 节点：按分析窗口（窗口不足 90 天时往前多取 56 天作基线）和过滤条件读取订单 |
| 日指标分析 | 按天汇总，接质量检查、异常检测、动态阈值 |
| 月指标分析 | 按月汇总，接趋势分析、走势预测 |
| 品类贡献分析 | 窗口前后两段的品类收入变化 |
| 结果输出 | sink：一张表（有月度数据时是月度表）和各项结论 |

分工：`agent/insight_dag.py` 把计划翻译成 DSL；`agent/insight_operators.py` 里的 8 个算子登记到引擎的算子注册表（引擎不认识它们的业务含义，只按登记的参数和列名做校验）；`skills/dag_flow.py` 的三个技能依次生成、校验、执行，每有一个节点开始或结束，就把带最新状态的字符图推给聊天界面原地更新。之后的分析技能只读取引擎写出的结论，不再自己取数和计算。

明细类问题和不需要分析的问题不生成 DAG。

---

## 5. 验证

```powershell
# 引擎的单元测试和应用层的测试（接口、规划、总结、通过真实 HTTP 服务的集成）
python -m pytest -q

# DAG 工作台的浏览器测试（Playwright），截图保存在 tests/e2e/artifacts/
node tests/e2e/dag_page.mjs

# 聊天界面里智能见解的浏览器测试：DAG 卡片实时更新节点状态，最后全部成功
node tests/e2e/chat_insight.mjs

# DSH 插件工具
node scripts/dev/test_dsh_plugin.mjs
```

| 测试文件 | 覆盖的内容 |
|---|---|
| `dag_engine/tests/` | 引擎：DSL 解析、校验、字符图、路由、执行器注册表、三个执行器、算子、外部组件的替身 |
| `tests/test_dag_service.py` | 引擎按应用配置生成（包括 QE 地址）、DSL 的读取、运行记录、保存输入、读取输出、示例都能校验和运行 |
| `tests/test_qe_mock.py` | QE 接口的本地替身：请求的校验、查询结果和列类型、翻页、出错的返回、通过 HTTP 调用；引擎的 sql 节点通过这个接口取数 |
| `tests/test_dag_routing.py` | 应用读取路由配置文件、使用引擎自带的执行器、清单接口中的执行器声明和路由规则 |
| `tests/test_dag_api.py` | `/api/dag/*` 的路由、校验、运行、实时推送、运行记录、输出下载、规划、保存输入 |
| `tests/test_insight_planner.py` | 数据来源的判断、分析步骤、复杂度、生成的 DSL 能被引擎校验和运行、总结 |
| `tests/test_app_http.py` | 启动真实的 HTTP 服务：健康检查、概况、静态页面、DAG 接口、api 节点访问应用自己的接口、旧接口已移除 |
| `tests/test_insight_dag_flow.py` | 智能见解：8 个算子、DSL 的生成与校验、技能链在引擎上跑通、聊天接口的推送里带 DAG 和它的进度、端口被占用时拒绝启动 |
| `tests/e2e/dag_page.mjs` | 浏览器里走一遍：打开工作台、载入示例、校验、运行并看到节点状态变化、查看输出、回看运行记录、一句话生成 DSL、错误提示 |
| `tests/e2e/chat_insight.mjs` | 浏览器里提问，看到 DAG 卡片从执行中变成全部成功，执行器路由、各项分析和洞察卡片依次出现 |

---

## 6. 已知限制

1. QE 目前是应用自己提供的接口替身，引擎通过 HTTP 调用它；对接真实的 QE 时设置 `DATAINSIGHT_QE_BASE_URL`（见 3.4）。替身只支持本地数仓上的单条查询，不模拟动态参数视图、`SEARCH_AFTER` 翻页和分区查询。接口服务、文件读取、结果存储、pipelinemgr 仍是本地替身，对接真实组件时替换 `EngineConfig` 中对应的对象，DSL 和接口不变。
2. api 节点只能访问 `/api/demo/` 开头的接口，file 节点只能读取 `dag_inputs/`、`pipeline_inputs/`、`demo/` 之下的文件，这是应用层的配置。
3. 规划器只认识关键词，对应 4 个内置算子；更复杂的分析需要直接编写 DSL，或登记新的算子。
4. 「停止显示」只是断开界面上的推送，服务端这次运行会继续到结束。
5. 运行记录保存在内存中，最多 50 条，应用重启后清空；输出文件保留在 `data/dag_outputs/`。
