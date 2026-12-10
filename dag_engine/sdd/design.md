# SDD 设计：通用逻辑 DAG 引擎

| 项目 | 内容 |
|---|---|
| 版本 | v0.2 |
| 日期 | 2026-12-10 |
| 依据 | [requirements.md](requirements.md)、[../docs/02_OVERVIEW.md](../docs/02_OVERVIEW.md) |
| 关联 | [tasks.md](tasks.md) |

本文只记录设计文档之外、实现时新增的设计。各执行器的流程以 `docs/` 中的设计文档为准。

## 1. 目录

```text
dag_engine/
  errors.py        错误类型
  model.py         DAG 模型：Dag、Subtask、Node、Ref
  config.py        EngineConfig
  engine.py        DagEngine：校验、试运行、执行
  dsl/             parser（解析）、refs（引用占位符）、validator（校验规则）
  router/          动态路由、路由规则（rules）、数据规模的判定（scale）
  render/          ascii（字符 DAG 图）
  runtime/         context（执行上下文）、registry（算子注册表）、events（事件）
  operators/       builtin（v1 的四个算子）
  clients/         sql_builder、qe_client、api_client、file_reader、result_store、pipeline_manager
  executors/       base（骨架）、qe、local 和 spark（自带的三个）、registry（执行器注册表）
  examples/        示例 DSL
  tests/           单元测试
  sdd/             本目录
```

## 2. 处理流程

```text
DagEngine.run(dsl)
  1. parse       JSON → Dag 模型
  2. validate    规则表中的每条规则，全部执行后汇总违规项
  3. render      画出字符 DAG 图，写入日志
  4. route       能力过滤 → 规模判定 → 按优先级选择
  5. execute     执行器逐个子任务、逐个节点执行，产生事件
  6. output      sink 的每项输出写入 ResultStore，返回位置
```

第 1 到第 4 步合起来是 `prepare`。只调用 `prepare` 就是试运行（R10）。

## 3. 设计上的几个做法

这部分是设计文档之外自行补充的内容，标注为待评审。

### 3.1 校验规则表

校验规则不写成一个大函数，而是每条规则登记为一个对象：规则编号、说明、检查函数。校验器遍历规则表，收集全部违规项后再返回，一次指出所有问题。新增规则时只增加一条登记。字段的结构检查（必填字段、未知字段、类型）也在解析阶段按"每种节点的字段表"完成。

### 3.2 字符 DAG 图

`render.ascii` 把 DAG 画成字符图，写入日志，也随接口返回给界面。

- 每个节点按它在 DAG 中距数据源的最长路径长度分到一个列，同一个子任务的节点排在相邻的行。
- 节点画成方框，方框内写节点 id 和类型，右侧留一格显示执行状态。
- 引用画成连线：相邻两列之间的引用直接连线；跨多列或跨行的引用走节点之间的"总线行"。行与行之间有两条总线行，上面一条接收指向本节点的连线，下面一条发出本节点出发的连线，两者不会混在一起。
- 子任务用带圈数字标注在节点 id 前面，图下方列出每个子任务包含的节点。pipeline 子任务的数字后面加 `*`。
- 图的下方列出全部引用，形式为"上游 → 下游"。
- 同一个画图函数带上节点状态后可以重新画图，界面据此实时显示执行进度。

### 3.3 事件流

执行器每做一步都产生事件，事件的字段有：序号、类型、时间、子任务、节点、附加信息。`DagEngine.run` 接受回调函数 `on_event`，界面通过接口按事件流的方式取得进度（R6、R11）。

### 3.4 可以解释的路由

路由的结论是一个 `RouteDecision` 对象，包含选中的执行器、能力过滤后剩下的执行器、每个被排除的执行器及原因、规模判定的依据。它随结果返回，界面可以显示"为什么选了这个执行器"。

路由模块里不出现执行器的名称。执行器用类属性声明自己的能力，登记在执行器注册表 `ExecutorRegistry`（`executors/registry.py`）中；先后顺序、各自适合的数据规模和停用与否由路由规则 `RoutingRules`（`router/rules.py`）给出。注册表和规则都可以从引擎外部提供，引擎自带 QE、Local 和 Spark 三个执行器，它们可以关闭，也可以被外部注册的同名执行器替换（D56、D57）。设计见 [../docs/06_ROUTING.md](../docs/06_ROUTING.md)，用法见 [../../docs/DAG_ROUTING.md](../../docs/DAG_ROUTING.md)。

### 3.5 执行上下文按引用计数释放

解析 DAG 时统计每个节点被哪些下游节点引用。一个节点的输出被它的全部下游节点取用之后，就从执行上下文中移除，控制内存占用（对应 `04_LOCAL_ENGINE.md` 第 5 节）。

### 3.6 外部组件都用接口

QE、接口服务、文件存储、结果存储、数据集存储、pipelinemgr、DataCube 在引擎中都是接口（Python 的 `Protocol`），当前项目为每个接口提供进程内的替身。对接真实组件时增加一个实现类，通过 `EngineConfig` 传入，引擎的其他部分不用改。

## 4. 执行器

执行器共用 `executors.base` 中的执行骨架：按键的顺序逐个子任务执行，节点顺序就是 DSL 中的书写顺序（校验规则 V5、V6 已保证被引用的节点排在前面）。每个节点经过同样的五步：解析引用、合并多个输入、执行、校验列名、保存输出。

| 执行器 | 支持的节点 | 结果写入 |
|---|---|---|
| QE | 单表 sql、sink | HDFS 对应的 `ResultStore` |
| Local | sql、file、api、python、sink | HOFS 对应的 `ResultStore` |
| Spark | 全部节点，含 pipeline 子任务和多表 sql | 取数后上传数据集，改写成 pipeline 交给 `PipelineManager`，等待 `ResultSync` 同步后写入 |

执行器遇到不支持的节点类型时抛出 `UnsupportedNode`，路由阶段已经排除这种情况，这里是第二道保护。

上表是引擎自带的三个执行器，当前项目直接使用它们。自带的执行器可以用 `EngineConfig.create(builtin_executors=...)` 关闭（全部关闭，或者按名称关闭其中一部分）；注册一个名称相同的执行器就替换了原来的那个。

## 5. 算子的参数

设计文档只规定了入口 `run_operator(name, df, **params)` 和 `groupby_agg` 的输出列名规则，其余算子的参数在这里定下（待评审）。

| 算子 | 类型 | 参数 | 输出 |
|---|---|---|---|
| `filter_sort` | 表型 | `filters`：条件列表，写法与 sql 节点的 `conditions` 相同；`criteria`：可选；`sort_by`：可选，`[{"name": 列, "desc": true}]`；`limit`：可选 | 表 |
| `groupby_agg` | 表型 | `group_by`：可选，分组的列；`aggs`：`{列: 聚合方式 或 [聚合方式]}` | 表，列名按设计文档的规则 |
| `missing_values` | 表型 | `columns`：可选，不填时检查全部列 | 表，每个候选列一行：列名、缺失数、缺失率、行数 |
| `summary_stats` | 总结型 | `columns`：必填，数值列 | 结论对象，含 `chart`（柱状图规格）、`stats`（统计量）、`text`（一句话结论） |

聚合方式：`sum`、`mean`、`min`、`max`、`count`、`nunique`、`std`、`median`。

列名校验（V4）：算子在注册表中声明哪些参数位置上是列名，节点执行前引擎按这个声明对照输入的列。

## 6. SQL 组装规则（Q54 的默认做法）

| 参数 | 组装 |
|---|---|
| `table` | `FROM "表名"`。表名先经过引擎配置中的逻辑表到物理表的映射 |
| `columns` | `SELECT` 的列表；不填时为 `*` |
| `timeRange` | `WHERE "时间列" BETWEEN 起点 AND 终点` |
| `dataGranularity` | 校验写法（如 `15m`、`1h`、`1d`），不改变 SQL，并产生一条告警事件 |
| `filter` | 按 `criteria` 把 `conditions` 组成条件表达式；不填 `criteria` 时各条件用 `and` 连接 |

- 标识符只允许字母、数字和下划线，可以带一层 `表名.列名` 的前缀，统一加双引号。不符合的标识符直接报错，所以参数不会被拼进 SQL 造成注入。
- 时间表达式支持三种写法：`now`；`now-数量单位`，单位为 `s`、`m`、`h`、`d`、`w`、`mo`（或它们的英文全称，如 `7days`）；`YYYY-MM-DD` 或带时分秒的写法。`now` 在组装 SQL 时取当前时间。
- 起点和终点哪个在前都可以：组装时把较早的一个作为起点，并产生一条告警事件。
- 条件的 `operator` 取值：`eq`、`ne`、`gt`、`ge`、`lt`、`le`、`in`、`not_in`、`like`、`not_like`、`is_null`、`not_null`、`between`。
- 条件的值：写成数字的不加引号，其余作为字符串加单引号，单引号本身写成两个单引号。
- `criteria` 中可以用 `and`、`or`、`not` 和括号，条件用它的 `id` 引用。
- 多张逻辑表的关联：`table` 写成表名数组，`joins` 是一个数组，每个元素对应后面的一张表：`{"on": [["表A.列", "表B.列"]], "type": "inner"}`。`type` 可以是 `inner`、`left`、`right`，默认 `inner`。`joins` 的长度必须等于 `table` 的长度减一。

## 7. Spark 执行器的 pipeline 格式（Q70 的默认做法）

```json
{
  "name": "dag",
  "steps": [
    {"id": "节点id", "kind": "operator", "operator": "算子", "params": {}, "inputs": ["数据集名"]},
    {"id": "节点id", "kind": "join", "tables": ["数据集名"], "joins": [{"on": [["列", "列"]], "type": "inner"}]}
  ]
}
```

每个数据源节点的数据上传为一个数据集，名称就是节点 id。python 节点对应一个 `operator` 步骤，多表 sql 节点对应一个 `join` 步骤。`InProcessPipelineManager` 是替身：它在引擎进程内按步骤的顺序执行，步骤的结果仍然保存为数据集。

## 8. 应用的接入

| 接口 | 作用 |
|---|---|
| `GET /api/dag/catalog` | 算子清单、逻辑表清单、执行器的声明和路由规则（`executors`、`routing`）、示例列表 |
| `POST /api/dag/validate` | 只校验：返回违规项、DAG 图、路由结论 |
| `POST /api/dag/run` | 开始一次运行，立即返回运行编号 |
| `GET /api/dag/runs/{id}` | 查询运行状态、事件和结果 |
| `GET /api/dag/stream?dsl=...` | 以 NDJSON 流的方式边执行边返回事件，最后一个事件是运行结果 |
| `GET /api/dag/runs/{id}/outputs/{name}` | 读取一项输出 |
| `POST /api/dag/plan` | 把一个自然语言问题转成 DSL（只校验和试运行，不执行） |

应用的适配层在 `server/dag_service.py`：它把引擎配置和 DataInsight 的资源连起来（本地数仓作为 QE 的替身、`data/` 作为文件目录、本机服务作为 api 节点的基地址、`data/dag_outputs/` 作为输出目录）。`server/warehouse.py` 属于应用层，引擎通过 `QEClient` 接口使用它。

## 9. 测试

| 层次 | 内容 | 位置 |
|---|---|---|
| 引擎单元测试 | 解析、引用、校验的每条规则、画图、路由、四个算子、SQL 组装、各个替身、执行器注册表、三个执行器、引擎入口 | `dag_engine/tests/` |
| 应用接口测试 | `/api/dag/*` 的每个接口，含事件流 | `tests/test_dag_api.py` |
| 规划器测试 | 问题到 DSL 的转换 | `tests/test_insight_planner.py` |
| 界面测试 | 用 Playwright 打开 DAG 页面，载入示例，执行，检查实时状态和输出，保存截图 | `tests/e2e/dag_page.spec.mjs` |
