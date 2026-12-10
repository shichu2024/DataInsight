# 第 5 部分：Spark 引擎执行器

| 项目 | 内容 |
|---|---|
| 文档版本 | v1.1 |
| 日期 | 2026-12-10 |
| 状态 | 设计稿，待评审 |
| 关联 | [README.md](../README.md)、[02_OVERVIEW.md](02_OVERVIEW.md)、[04_LOCAL_ENGINE.md](04_LOCAL_ENGINE.md)、[00_QUESTIONS.md](00_QUESTIONS.md) |

---

标注了【待评审】的内容是本稿自行补充的设计，还没有经过确认。其余内容依据已确认的结论编写，结论的编号（Dn、Qn）见 [00_QUESTIONS.md](00_QUESTIONS.md)。

## 1. 定位与适用范围

Spark 引擎执行器对接内部的 Spark pipeline 引擎，适用于以下任务：

- 大规模数据的计算。
- DAG 中含有 pipeline 子任务。
- sql 节点需要关联多张逻辑表（D34、D36）。

在当前项目的三个执行器中，它的 `priority` 最大，排在最后。先后顺序可以由路由规则调整，见 [06_ROUTING.md](06_ROUTING.md)。DAG 中含有 Local 引擎无法处理的内容，或者数据规模超过 Local 引擎的处理能力时，由动态路由选中它。

Spark pipeline 只能计算 HDFS 数据集中的数据。DAG 中的逻辑表、API 和文件三类数据源，都要先取数并上传到左侧的 HDFS，才能参加计算。计算结果默认保存在左侧的 HDFS 中，需要同步到右侧的 HOFS 之后，才能被下游使用。

## 2. 整体结构

系统分为左右两侧，中间是系统和职责的边界：

| 侧 | 组件 | 职责 |
|---|---|---|
| 右侧 | Sub Agent | 推理任务、生成 DSL、触发执行 |
| 右侧 | 逻辑 DAG 引擎（Spark 执行器） | 取数、上传数据、改写 DAG、下发 pipeline、回收结果 |
| 右侧 | HOFS | file 节点的文件从这里读取，DAG 的执行结果写到这里 |
| 左侧 | 产品 API 服务 | 提供 API 查询 |
| 左侧 | QE | 执行 SQL，底层对接 Druid、HDFS、GaussDB |
| 左侧 | HDFS | 保存计算用的数据集，也保存计算结果 |
| 左侧 | pipelinemgr | 实际执行 Spark pipeline |

两侧 HDFS 与 HOFS 之间的文件同步由 DataCube 完成。DataCube 属于左侧，同步结果这件事与 DAG 引擎无关（D50）。

## 3. 组成

| 模块 | 职责 |
|---|---|
| SQL 组装器、QE 客户端 | 处理 sql 节点，与其他两个执行器共用 |
| API 客户端、文件读取器 | 取 api 节点和 file 节点的数据 |
| 数据集上传器 | 把取到的数据上传到左侧 HDFS 的数据集 |
| pipeline 改写器 | 把 DSL 改写成 Spark pipeline |
| pipelinemgr 客户端 | 把 pipeline 交给 pipelinemgr，查询执行状态 |
| 同步等待 | 等待 DataCube 把结果同步到右侧 HOFS |

## 4. 执行流程

```text
右侧（BIEngine 侧）                              左侧（产品/数据侧）
Sub Agent
  │ ① 推理任务，生成 DSL，触发执行
逻辑 DAG 引擎（Spark 执行器）
  │ ②a 调用接口取数          ─────────────────► 产品 API 服务
  │ ②b 从右侧 HOFS 读出文件
  │ ②c 组装 SQL，交给 QE 取数 ────────────────► QE
  │ ②d 把取到的数据上传到数据集 ──────────────► HDFS
  │ ③ 把 DAG 改写成 pipeline
  │ ④ 下发 pipeline          ─────────────────► pipelinemgr
  │ ⑤ 等待执行完成，取回结果  ◄───────────────── HDFS 中的计算结果
  │ ⑥ 等待结果同步完成        ◄───────────────── DataCube 把结果同步到右侧
  │
HOFS（右侧，保存 DAG 的执行结果）
```

1. **准备数据。** 引擎取齐 DAG 中各个数据源的数据，上传到左侧 HDFS 的数据集：
   - api 节点：调用产品 API 服务取数（D47）。
   - file 节点：从右侧的 HOFS 读出文件（D47）。
   - sql 节点：组装 SQL，交给 QE 取回数据（D51）。
2. **改写 DAG。** pipeline 改写器把 DAG 改写成 Spark pipeline 可以执行的形式。
3. **执行 pipeline。** 引擎把 pipeline 下发给 pipelinemgr，由 pipelinemgr 执行。
4. **取回结果。** 计算结果保存在左侧的 HDFS 中。
5. **同步结果。** DataCube 把计算结果同步到右侧的 HOFS，引擎等待同步完成。DAG 的执行结果就是右侧 HOFS 中的文件（D52）。

## 5. 各类节点的处理

| 节点 | 取数 | 在 pipeline 中的处理 |
|---|---|---|
| sql 节点，读取一张逻辑表 | 组装 SQL，交给 QE 取回数据 | 上传到 HDFS 的数据集，作为 pipeline 的输入 |
| sql 节点，关联多张逻辑表 | 各张表分别交给 QE 取回数据 | 上传到各自的数据集，改写成 pipeline 中的 SQL 步骤，由 pipelinemgr 完成关联 |
| file 节点 | 从右侧 HOFS 读出文件 | 上传到 HDFS 的数据集，作为 pipeline 的输入 |
| api 节点 | 调用产品 API 服务取数 | 上传到 HDFS 的数据集，作为 pipeline 的输入 |
| python 节点 | 不取数 | 改写成 pipeline 中的一个步骤，由 pipelinemgr 执行（D49） |
| sink 节点 | 不取数 | 对应 pipeline 的输出，结果保存在左侧 HDFS |

Spark pipeline 可以处理 SQL 节点，也可以执行算子（D48、D49）。pipeline 子任务作为一个整体改写，见第 6 节。

## 6. DAG 到 pipeline 的改写

改写的规则如下。pipeline 的具体格式取决于 pipelinemgr 的接口（Q70）。【待评审】

| DSL 中的内容 | pipeline 中的对应物 |
|---|---|
| 数据源节点 | 一个数据集，作为 pipeline 的输入 |
| python 节点 | 一个步骤。`inputs` 是这个步骤的输入，`params` 是这个步骤的参数 |
| 多张逻辑表关联的 sql 节点 | 一个 SQL 步骤 |
| 子任务 | pipeline 中连续的一段。子任务内节点的依赖关系保持不变 |
| 子任务之间的引用 | 前一个子任务的产出保存为数据集，作为后一个子任务的输入 |
| sink 节点 | pipeline 的输出。每项输出对应一个结果文件 |

## 7. 结果的同步

计算结果先保存在左侧的 HDFS 中，由 DataCube 同步到右侧的 HOFS，引擎只等待同步完成（D52）。【待评审】

- 同步超时或失败时，DAG 报告执行失败，不把左侧 HDFS 中的结果当作执行结果。
- 同步完成后，引擎向调用方返回每项输出在右侧 HOFS 中的位置。

## 8. 错误处理

| 情形 | 处理 |
|---|---|
| 调用接口、读取文件或调用 QE 失败 | 节点报错，不下发 pipeline |
| 上传数据集失败 | 节点报错 |
| DAG 无法改写成 pipeline | 报错，指明无法改写的节点 |
| pipelinemgr 执行失败 | 报告执行失败 |
| 结果同步超时或失败 | 报告执行失败 |

任何一个环节出错，整个 DAG 失败。引擎停止后面的步骤，向调用方返回错误，指明子任务、节点和原因（约束 C5）。

## 9. 与 QE、Local 引擎的差异

| 项目 | QE 引擎 | Local 引擎 | Spark 引擎 |
|---|---|---|---|
| 数据源 | 逻辑表 | 逻辑表、文件、接口 | 逻辑表、文件、接口 |
| 取回的数据 | 交给 sink 写入 | 直接参加算子计算 | 上传到 HDFS 的数据集 |
| 算子 | 没有 | 在引擎进程内执行 | 作为 pipeline 的步骤执行 |
| DAG 是否需要改写 | 不需要 | 不需要 | 需要改写成 pipeline |
| 多张逻辑表的关联 | 不支持 | 不支持 | 支持 |
| 结果存储 | HDFS | HOFS | HOFS，经 HDFS 同步 |

## 10. 留待确认的内容

以下内容见 [00_QUESTIONS.md](00_QUESTIONS.md)：

- Q70：pipelinemgr 的接口和 Spark pipeline 的格式，包括引擎如何得知执行状态。留到实现前确认。
- Q63：唯一的 sink 节点放在哪个子任务中，如何引用其他子任务的结果。本稿把它放在最后一个子任务的末节点，待评审。
- Q16：pipeline 子任务内部节点的完整写法。
- Q25：api 节点的基地址、认证方式和 `columns` 是否必填。待定。
- Q47：调用 QE 的接口。留到实现前确认。
- Q49：sink 写入的细节。Spark 引擎的结果经 DataCube 同步到 HOFS，路径和文件格式如何确定，留到实现前确认。
