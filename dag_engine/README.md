# 通用逻辑 DAG 引擎

| 项目 | 内容 |
|---|---|
| 文档版本 | v1.2 |
| 日期 | 2026-12-10 |
| 状态 | 设计稿，待评审，尚未实现 |
| 位置 | `dag_engine/`（独立目录，初期随 DataInsight 一起演进） |
| 关联 | [设计梳理记录与已确认的决策](docs/00_QUESTIONS.md)、被替换的旧实现说明（已归档）[docs/archive/LAYERS_IMPLEMENTATION.md](../docs/archive/LAYERS_IMPLEMENTATION.md)、应用接入说明 [docs/DAG_ENGINE.md](../docs/DAG_ENGINE.md) |

---

## 1. 目标

- 实现一套新的**通用逻辑 DAG 引擎**。"通用"先定为与业务域无关，算子可以注册。
- 用独立的目录和独立的文档承载。目标是替换 `layered/` 中现有的逻辑引擎（已替换，旧实现已移除）。
- 新引擎不直接依赖现有代码；实现时如需现有代码，直接复制到本目录内使用。
- 初期与当前系统一起演进；实现成熟后迁移到独立仓库。
- 输入必须符合新的 DSL 格式，不兼容现有的 v1 JSON 和 YAML v2。校验从严，不符合 DSL 的输入一律拒绝。
- 对外的 HTTP 接口属于应用层，不在本引擎范围内；替换现有逻辑引擎时接口会重新设计。

已确认的决策和待确认的问题见 [00_QUESTIONS.md](docs/00_QUESTIONS.md)。

## 2. 目录规划

```text
dag_engine/
  README.md              本文件：目标、索引、文档写法、约束、术语
  docs/
    00_QUESTIONS.md      设计梳理记录、待确认问题、已确认的决策
    01_DSL.md            第 1 部分：DAG 输入的 DSL 格式
    02_OVERVIEW.md       第 2 部分：执行引擎整体概览
    03_QE_ENGINE.md      第 3 部分：QE 引擎执行器
    04_LOCAL_ENGINE.md   第 4 部分：Local 引擎执行器
    05_SPARK_ENGINE.md   第 5 部分：Spark 引擎执行器
    06_ROUTING.md        第 6 部分：动态路由与执行器注册
```

代码目录的规划见第 2 部分的 2.2 节，待评审。

## 3. 文档索引与写法

| 部分 | 文档 | 内容 | 状态 |
|---|---|---|---|
| 1 | [01_DSL.md](docs/01_DSL.md) | DAG 输入的 DSL 格式 | 设计稿，待评审。SQL 组装规则留到细分时确认 |
| 2 | [02_OVERVIEW.md](docs/02_OVERVIEW.md) | 模块划分、执行流程、动态路由 | 设计稿，待评审。数据规模的判定方法待评审 |
| 3 | [03_QE_ENGINE.md](docs/03_QE_ENGINE.md) | QE 引擎执行器 | 设计稿，待评审。调用 QE 的接口等四项留到实现前确认 |
| 4 | [04_LOCAL_ENGINE.md](docs/04_LOCAL_ENGINE.md) | Local 引擎执行器 | 设计稿，待评审 |
| 5 | [05_SPARK_ENGINE.md](docs/05_SPARK_ENGINE.md) | Spark 引擎执行器 | 设计稿，待评审。pipelinemgr 的接口留到实现前确认 |
| 6 | [06_ROUTING.md](docs/06_ROUTING.md) | 执行器的声明、执行器注册表、路由规则、路由的步骤 | 设计稿，待评审。依据 D56，留待确认的做法 Q91–Q95。用法见 [../docs/DAG_ROUTING.md](../docs/DAG_ROUTING.md) |

文档的写法：

- 五个部分是依据已确认的决策写成的设计文档。决策的编号（Dn）和问题的编号（Qn）记录在 [00_QUESTIONS.md](docs/00_QUESTIONS.md)，正文只引用编号。
- 设计中没有经过确认的内容，在正文中标注【待评审】。评审时请重点看这些内容。
- 留到实现前或细分时才确认的内容，在各部分末尾的"留待确认的内容"中列出。

## 4. 设计约束（已采纳）

以下 6 条约束于 2026-12-08 确认采纳，对应现有逻辑 DAG 实现中实测到的问题：

| 编号 | 约束 |
|---|---|
| C1 | 所有入口统一校验：无论 DAG 由人还是模型编写、从哪个接口进入，都经过同一套校验。 |
| C2 | 校验包含语义：算子必须在算子注册表中，数据引用必须存在，上下游的列和类型必须兼容。 |
| C3 | DAG 中声明的安全、配置和版本信息在执行时必须生效。 |
| C4 | 物理细节不进入逻辑 DAG：存储路径、引擎参数由引擎决定；外部访问（URL、文件路径）要有白名单。 |
| C5 | 失败必须可见：未知算子、环路、悬空分支要报错或告警，不能静默成功。 |
| C6 | 可测试：校验、编译、引擎选择和各引擎的执行器都有独立的单元测试。 |

两点说明（2026-12-08 确认，见 [00_QUESTIONS.md](docs/00_QUESTIONS.md) 的 D14、D20）：

- C2 中列和类型是否兼容，在节点执行时校验，不能在执行前完成。
- C3 所述的安全、配置和版本字段，DSL 中暂不设计，留待以后考虑。

## 5. 术语表

| 术语 | 含义 |
|---|---|
| 逻辑 DAG | 与物理存储、执行引擎无关的分析任务描述 |
| DSL | 逻辑 DAG 的输入格式，见 [01_DSL.md](docs/01_DSL.md) |
| 通用 | 与业务域无关，算子可以注册 |
| 子任务 | DAG 顶层的一个键值对，包含一组节点。分为普通子任务和 pipeline 子任务 |
| 表型算子 | 输出一张表的算子，如 `filter_sort`、`groupby_agg` |
| 总结型算子 | 输出一个结论对象的算子，如 `summary_stats`，只能被 sink 节点引用 |
| 动态路由 | 分析 DAG 的特征，为整个 DAG 选择一个执行引擎。默认的先后顺序是 QE、Local、Spark，可以由路由规则调整（[docs/06_ROUTING.md](docs/06_ROUTING.md)） |
| QE 引擎 | Query Engine（查询引擎）类型的执行器。对应现有的 OneQuery 执行路径；后续对接内部查询引擎，在当前项目中是 mock |
| QE | 引擎之外的查询引擎，执行 SQL，底层对接 Druid、HDFS、GaussDB |
| Local 引擎 | 在引擎进程内执行算子的执行器。适合小规模数据，支持逻辑表、文件、接口三类数据源，结果写入 HOFS |
| Spark 引擎 | 对接内部 Spark pipeline 的执行器。适合大规模数据、pipeline 子任务和多张逻辑表的关联，结果经 HDFS 同步到 HOFS |
| HOFS | 华为研发的对象存储。Local 引擎和 Spark 引擎从其中读取 file 数据源的文件，DAG 的执行结果写入其中 |
| HDFS | 左侧的分布式文件存储。QE 引擎的结果写入其中；Spark 引擎用它保存数据集和计算结果。它与 HOFS 不是同一种存储 |
| DataCube | 把 HDFS 中的计算结果同步到 HOFS 的组件，不属于 DAG 引擎 |
| pipelinemgr | 实际执行 Spark pipeline 的组件，不属于 DAG 引擎 |
