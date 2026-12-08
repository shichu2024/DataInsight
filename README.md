# DataInsight

> 多智能体数据分析工作台 · 基于 DeepSeek Harness 的 Agent Loop / Skill / Subagent 设计基线

DataInsight 是一个可本地运行的数据分析 Agent 演示应用：用自然语言查询数仓、自动做异常/趋势/动态阈值分析、并把对话直接变成一份原生可编辑 PPT。

它不是一个“把 LLM 接在 SQL 上”的聊天框，而是一个完整的多智能体运行时：

- **Query Agent**：意图识别 → 知识检索 → 表列检索 → SQL 生成 → 数据查询 → UI 呈现
- **Insight Agent**：意图拆解 → 数据规模探测 → 本地/Spark 路由 → 异常 → 趋势 → 动态阈值 → 贡献度 → 预测 → 洞察综合
- **Report Agent**：汇总对话 → 规划 7 页叙事 → 渲染原生 PPTX → 交付校验
- **对话感知报告**：在已有分析对话里说“生成报告”，会自动复用上一轮业务主题，而不是分析“生成报告”这句话
- **共享底座**：BM25 知识检索、语义表列检索、只读 SQL 网关、数据规模路由

![欢迎页](docs/screenshots/welcome.png)

完整设计文档（含远程 API、知识注入、表列注入、管理 API、安全与部署）见 [DESIGN.md](DESIGN.md)。

面向使用者的配置手册（远程模型、知识/Schema 注入、扩展能力、排障）见 [USAGE.md](USAGE.md)。

## 1. 快速开始

### Windows（推荐）

```powershell
.\run.ps1
# → http://127.0.0.1:8765
```

脚本会自动发现 DeepSeek 桌面端自带的 Python；也可以指定：

```powershell
.\run.ps1 -Port 8765 -Python "C:\path\to\python.exe"
```

### 任意平台

```bash
python -m pip install -r requirements.txt
python app.py --port 8765
```

要求 Python 3.11+，依赖 `pandas`、`numpy`、`python-pptx`、`PyYAML`。
首次启动会自动生成 17 万行零售数仓（约 5 秒，生成一次后复用 `data/warehouse.db`），并补充 `device_kpi` / `alarm_events` 两个 NetOps 验证表。

### 逻辑 DAG 引擎与 DAG 工作台

启动应用后打开 <http://127.0.0.1:8765/dag.html>（左侧栏的「DAG 工作台」）。

- 引擎：`dag_engine/`，独立的 Python 包，不引用应用代码。解析 DSL、按规则校验、画出字符 DAG 图、选择执行器（QE / Local / Spark）、逐个节点执行、写入结果存储。
- 日志：应用启动时打印引擎的结构图和 5 个示例 DAG 的字符图；每次运行前打印这次运行的 DAG 图，运行中逐个节点更新状态。
- 工作台：载入示例或直接编辑 DSL → 校验并看图 → 运行，图中的节点实时显示 未开始 / 执行中 / 成功 / 失败 / 未执行；运行后查看表格、图表和结论，下载 CSV，回看最近 50 次运行。
- 一句话生成 DSL：输入问题（可选 context），由规划器生成 DSL，再交给引擎校验和运行。
- 接口：`/api/dag/catalog`、`validate`、`graph`、`run`、`stream`、`plan`、`plan/run`、`runs`、`inputs`。

详见 [docs/DAG_ENGINE.md](docs/DAG_ENGINE.md) 和 [dag_engine/README.md](dag_engine/README.md)。

### DSH 插件

工程内 `dsh-plugin/` 已作为 Host bundle 接入当前 DSH profile：

```text
datainsight_dag_catalog
datainsight_dag_plan
datainsight_dag_plan_run
datainsight_dag_run
datainsight_dag_run_status
```

详见 [docs/DSH_INTEGRATION.md](docs/DSH_INTEGRATION.md)。

### 体验路径

打开页面后，建议按顺序试：

1. **选择 Query + Insight + Report 三个 Agent**，输入：
   > 分析近 24 个月 GMV 的异常、趋势与动态阈值，找出增长拐点并预测未来 3 个月，最后生成 PPT 报告。
2. 观察左侧 Agent 选择、顶部执行计划、右侧运行轨迹与步骤进度。
3. 在回复中查看意图识别、知识命中、表列召回、SQL、KPI、图表、异常清单与洞察卡。
4. 点击报告卡的 **预览全篇** 或 **下载 PPTX**。
5. 在左侧历史中回看三条真实生成的示例对话。

也可以直接用分享链接运行示例：

```text
http://127.0.0.1:8765/?ask=分析近24个月GMV的异常与趋势，并生成PPT&agents=insight,report
```

## 2. 能力清单

| 需求 | 实现 |
|---|---|
| 对话入口、多子 Agent 选择、历史 | 会话侧栏、Agent 多选、流式事件、历史回看、置顶/删除/搜索 |
| **复用 Harness 大模型** | 自动读取 `$DSH_HOME` 账号 token 与 profile 默认模型，无需再配 API Key |
| **自适应分析计划** | 先规划再执行：按真实意图决定算子、时间窗口与任务流，短问题不强行分析 |
| 智能数据查询 | 知识检索 → 表列召回 → **LLM 推理 NL2SQL**（校验/窗口合规，失败回退模板）→ SQLite → KPI/图表/表格；支持“查询 10 个客户”这类明细/列表查询 |
| 智能数据见解 | 计划驱动的工作流、异常、趋势、动态阈值、贡献度、预测；明细问题走 rows 链路 |
| **运行日志** | 滚动文件 + 控制台 + 内存环形缓冲，`/api/logs` 与 UI 实时查看 |
| **Pipeline 任务流** | 把意图编译成插件 DAG：读取 → 算子 → Python → 写出，逐节点可回放；模型选分支，确定性构建 |
| **插件体系** | 5 读取 / 20 算子 / 1 Python / 自定义 / 5 写出，共 33 个，均声明标准参数 |
| **自定义 Python 插件** | 暴露名称与参数，持久化到 `data/custom_plugins.json`，API 可增删 |
| **写数据与查看** | 表格、图表、JSON/CSV 文件下载、报告数据源 |
| 动态算力路由 | 扫描行数 ≥ 120,000 自动下推 Mock Spark，展示 Scan/Aggregate/Shuffle/Collect |
| 智能报告 | 汇总 → 7 页叙事设计（模型生成标题）→ 原生 PPTX → 校验；复用 ppt-master 设计规范 |
| 公共能力 | 三个 Agent 共享知识检索、表列检索、查询网关与指标口径 |
| **逻辑 DAG 引擎** | 独立的 `dag_engine/`：DSL 解析、规则校验、字符 DAG 图、执行器路由（QE / Local / Spark）、事件流、结果存储 |
| **DAG 工作台** | 编辑或载入 DSL、校验并看图、实时查看节点状态、查看和下载输出、回看运行记录 |
| **DAG 接口** | `/api/dag/*`：目录、校验、画图、运行、实时推送、规划、运行记录、输出下载、保存输入 |
| **数据源节点** | sql（数仓）、api（白名单内的接口）、file（允许目录内的 CSV/JSON/JSONL/Parquet） |
| **内置算子** | `filter_sort`、`groupby_agg`、`missing_values`、`summary_stats`；算子可以登记扩展 |
| **任务规划** | 从问题推断数据源、识别分析步骤（≤5 个）、生成可被引擎校验的 DSL |
| **洞察总结** | 结论 + 证据 + 置信度，只根据运行结果生成，不虚构数字 |
| **NetOps 验证数据** | `device_kpi` 8,640 行、`alarm_events` 62 行 |
| **DSH 插件** | Host bundle，5 个 tool：catalog / plan / plan_run / run / run_status |
| Agent Loop | Plan → Act（skill）→ Observe（artifact）→ Reflect（结论） |
| Skill/Subagent 注册 | Python 装饰器注册表 + Agent 注册表，可插拔扩展 |
| 让大模型推理 | 规划、pipeline 编排与洞察综合可调用模型；不可用时自动回退本地规则 |

## 3. 界面

| 深色工作台 + 多 Agent 团队 | 深度洞察实时流 |
|---|---|
| ![欢迎页](docs/screenshots/welcome.png) | ![实时洞察](docs/screenshots/live-insight.png) |

| 报告卡与页面预览 | PPT 原生渲染 |
|---|---|
| ![报告卡](docs/screenshots/report-card.png) | ![PPT 摘要页](docs/screenshots/slide-summary.png) |

![异常检测与动态阈值](docs/screenshots/anomaly-chart.png)

| Pipeline 任务流（插件 DAG） | 逐节点执行与指标 |
|---|---|
| ![任务流](docs/screenshots/pipeline-plan.png) | ![执行结果](docs/screenshots/pipeline-run.png) |

![写出结果查看](docs/screenshots/pipeline-sinks.png)

## 4. 架构

```text
Browser (vanilla JS + SVG charts)
   │  POST /api/chat  (NDJSON stream)
   ▼
ThreadingHTTPServer
   │  session / plan / agent_start / step_start / artifact / agent_summary / done
   ▼
Orchestrator ──────────────── 依赖编排：Query → Insight → Report
   │
   ├── AgentLoop (plan → invoke skill → observe → synthesize)
   │      ├── QueryAgent     6 skills
   │      ├── InsightAgent  11 skills
   │      └── ReportAgent    4 skills
   │
   ├── Skill Registry ── 共享知识检索 / 表列检索 / 只读 SQL
   ├── Warehouse Gateway ─ SQLite read-only + row guard
   └── PPT engine ──────── ppt-master 设计系统 + python-pptx
```

### 4.1 为什么是 DSH Agent SDK 形态

本项目以 DeepSeek Harness 公开的 Agent SDK 设计为基线（`@deepseek-ai/dsh-agent-loop`、`dsh-skill`、`dsh-subagent`、`dsh-sdk-protocol`）：

- **Agent Loop**：每个 Agent 都是 plan → tool/skill → observation → reflection，事件逐条流式输出。
- **Skill**：一个 skill 有 name / description / handler，按需注册，多个 Agent 复用同一注册表。
- **Subagent**：三个子 Agent 是独立 worker，有自己的 system prompt、技能集合与产物边界；Orchestrator 负责依赖和上下文传递。
- **共享基础服务**：知识检索、表列检索、查询网关不绑定某个 Agent，类似 DSH 的 host service。
- **事件词汇**：`plan`、`agent_start`、`step_start`、`artifact`、`agent_summary`、`done`，对应 SDK 的 session event / status 语义。
- **模型边缘可插拔**：默认不回模型也可完整演示；配置 DeepSeek 后只在“反思/建议”阶段调用模型，数字仍由确定性算子计算，避免幻觉污染结论。

> 说明：这是 SDK 设计基线的独立 Python 参考实现，不把 DSH 进程硬编码进 Web 层。这样可以离线演示、单文件启动，并且保留未来封装为 DSH preset / plugin 的接口边界。

### 4.2 共享公共能力

以下能力注册在 `skills/`，任何 Agent 都可以在 plan 中引用：

| Skill | 作用 | 关键实现 |
|---|---|---|
| `knowledge_search` | 指标口径、数据字典、业务规则、playbook | BM25 + 中文 bigram，8 篇知识 |
| `schema_search` | 表、列、同义词、join 路径召回 | 语义 schema catalog |
| `sql_generate` | 按意图生成聚合 SQL | 模板 + 白名单 + 方言 |
| `sql_execute` | 只读执行、总量、上一周期 | SQLite `query_only` + 双重 SQL guard |

### 4.3 Insight Agent 的长工作流

```text
意图拆解 → 知识检索 → 规模探测 → 多粒度加载 → 质量检查
        → Pipeline 设计 → Pipeline 校验 → Pipeline 执行 → 写出查看
        → 异常检测 → 趋势分析 → 动态阈值 → 贡献度 → 预测 → 洞察综合
```

Pipeline 任务流把同一套分析能力变成可组合、可回放的插件 DAG：

```text
warehouse_sql(monthly) ─┬─ rolling_stats ─┐
                        ├─ zscore_anomaly ─┼─ python_transform ─ chart_sink
                        ├─ trend_fit ──────┤                   └─ table_sink
                        └─ forecast_linear ┘                   └─ json_sink
```

- **读取插件**：数仓 SQL、CSV、内联、远程 API、上下文复用。
- **算子插件**：过滤、聚合、滚动、异常、趋势、阈值、贡献、预测、透视等 20 个。
- **Python 插件**：执行生成代码，输出代码卡与指标；AST 白名单 + 受限内置 + 超时。
- **自定义插件**：名称 + 参数 + 代码，注册后即可被任务流引用。
- **写出插件**：表格、图表、JSON/CSV 文件、报告数据源，均可在对话内查看。

详细说明见 [docs/PIPELINE.md](docs/PIPELINE.md)。

逻辑 DAG 引擎的接入方式见 [docs/DAG_ENGINE.md](docs/DAG_ENGINE.md)，DSH 集成见 [docs/DSH_INTEGRATION.md](docs/DSH_INTEGRATION.md)，需求分析见 [docs/INSIGHT_REQUIREMENTS.md](docs/INSIGHT_REQUIREMENTS.md)，后续任务清单见 [docs/PRODUCT_BACKLOG_20261118.md](docs/PRODUCT_BACKLOG_20261118.md)，结果集复用见 [docs/RESULT_INSIGHT.md](docs/RESULT_INSIGHT.md)，指标关系与根因见 [docs/METRIC_RELATIONS.md](docs/METRIC_RELATIONS.md)，元数据本体见 [docs/METADATA_ONTOLOGY.md](docs/METADATA_ONTOLOGY.md)，任务拆分见 [docs/TASK_PLANNING.md](docs/TASK_PLANNING.md)，网络运维场景见 [docs/NETOPS_SCENARIOS.md](docs/NETOPS_SCENARIOS.md)，任务板见 [docs/spike_board.csv](docs/spike_board.csv)。早期的分层实现文档保留在 [docs/archive/](docs/archive/)。

- **异常检测**：同星期基线残差 + MAD 稳健 Z-score + IQR 交叉验证；另做连续 3 天、低于 28 天中位数 32% 的水平偏移检测。
- **趋势分析**：最小二乘、同比、年化趋势、动量、季节指数。
- **动态阈值**：前 28 天滚动均值 ± 2.2σ（滞后基线），避免持续下跌被自身窗口吸收。
- **贡献度**：分析窗口前后半段品类增量拆解。
- **预测**：线性趋势 × 月度季节因子，输出未来 3 个月与 ±1.5σ 区间。
- **Spark Mock**：扫描行数 ≥ 120,000 时展示 8 个分区、Executor、Shuffle 阶段；计算仍在本机完成，但路由决策与阶段是真实的。

### 4.4 Report Agent 与 ppt-master

`skills/ppt_master_engine.py` 复用 [ppt-master](https://github.com/hugohe3/ppt-master) 的核心原则：

- 叙事先行，一页一个结论；
- 统一的 Ink & Jade 设计系统（深墨绿 / 琥珀 / 珊瑚）；
- 16:9、原生可编辑形状与原生图表；
- 每个数字可追溯到 SQL / 分析产物；
- 7 页结构：封面、执行摘要、趋势、结构、异常、行动、附录。

生成过程：

```text
汇总上下文 → 设计 7 页叙事 → python-pptx 渲染 → 页数/文件/口径校验 → 下载 URL
```

## 5. 数据与示例

演示数仓是确定性生成的零售增长数据（`scripts/seed_data.py`）：

- 2024-11-01 至 2026-10-31，171,026 行订单商品行
- 8 个品类、7 大区、5 渠道、24,000 客户
- 已埋入双 11/618/超品日峰值、2026-03 华东供应链缺口、2026-05 退款波峰
- 5 张表：`fact_orders`、`dim_customer`、`dim_product`、`dim_region`、`marketing_spend`

示例问题：

```text
查询 2026 年各品类销售额，按 GMV 排序并给出集中度判断。
分析近 24 个月 GMV 的异常、趋势与动态阈值，找出增长拐点并预测未来 3 个月。
华东大区 3 月 GMV 为什么下滑？
2026 年各渠道退款率对比，并解释异常。
基于 2026 年经营数据生成一份经营复盘 PPT。
```

## 6. 配置

| 环境变量 | 默认 | 说明 |
|---|---|---|
| `DATAINSIGHT_PORT` | `8765` | HTTP 端口 |
| `DATAINSIGHT_DEMO_DELAY_MS` | `110` | 步骤动效间隔；设为 0 关闭 |
| `DATAINSIGHT_SPARK_THRESHOLD` | `120000` | 本地/Spark 路由阈值 |
| `DATAINSIGHT_LLM` | `auto` | `0`/`off` 禁用模型边缘 |
| `DATAINSIGHT_PIPELINE_LLM` | `1` | `0` 关闭 Pipeline 的模型分支选择 |
| `DEEPSEEK_API_KEY` | — | 可选：显式 API Key（优先于 Harness 账号） |
| `DEEPSEEK_MODEL` | `deepseek-chat` | 显式 API Key 模式下的模型 |
| `DEEPSEEK_BASE_URL` | `https://api.deepseek.com/chat/completions` | OpenAI 兼容端点 |
| `DSH_HOME` | `~/.dsh` | Harness 配置目录 |
| `DSH_PROFILE` | `desktop` | Harness profile 名称 |
| `DSH_LLM_BASE_URL` | `https://api.deepseek.com/anthropic` | Harness 账号的 Messages 端点 |
| `DATAINSIGHT_LOG_DIR` | `./logs` | 日志目录 |
| `DATAINSIGHT_LOG_MAX_BYTES` | `5242880` | 单个日志文件大小 |
| `DATAINSIGHT_LOG_BACKUPS` | `5` | 日志滚动份数 |

### 6.1 直接复用 Harness 配置（推荐）

应用启动时会自动按优先级解析模型路由：

1. `DEEPSEEK_API_KEY` 环境变量（OpenAI 兼容）。
2. Harness profile 中配置的 `llm-pi-ai` provider（如 volcengine），且其 `apiKeyEnv` 在环境中存在。
3. Harness 登录账号 token（`$DSH_HOME/.credentials.yaml`）+ 账号可用模型。
4. 本地确定性推理。

也就是说，**只要你在 DeepSeek Harness 中登录并配置了默认模型，本工程无需任何额外设置即可使用同一个模型**：

```powershell
.\run.ps1
```

界面左下角显示 `LLM`，右侧「数据资产 → 模型路由」会显示来源（如 `dsh:account`）与模型名。

### 6.2 显式 API Key

```powershell
$env:DEEPSEEK_API_KEY="sk-..."
.\run.ps1
```

### 6.3 运行时角色

配置模型后，模型参与：

- **意图复核**：规则解析后由模型确认 query_type（聚合/明细）、实体、指标与维度；
- **NL2SQL**：基于表列、指标口径与时间窗口推理 SQL（v1.3）；校验失败回退模板；
- **分析计划**：选择算子、确认时间窗口、解释推理依据；
- **Pipeline 编排**：模型选择任务流分支（月度/日粒度/品类/贡献/预测），确定性构建器生成可执行 DAG；`DATAINSIGHT_PIPELINE_LLM=0` 可关闭；
- **洞察综合**：生成 headline 与建议（数字仍来自本地统计）；
- **报告叙事**：生成 7 页结论式标题，数字与图表仍由本地计算。

所有统计量、SQL 与图表仍由确定性代码产出；模型不可用时自动回退，不影响结果。

### 6.4 运行日志

日志写入 `logs/datainsight.log`（滚动），同时输出到控制台，并保留最近 800 条在内存环形缓冲。

```powershell
# 查看最近日志
Invoke-RestMethod "http://127.0.0.1:8765/api/logs?limit=50" | ConvertTo-Json -Depth 5

# 按级别/关键字过滤
Invoke-RestMethod "http://127.0.0.1:8765/api/logs?level=WARNING&q=pipeline"

# 下载日志文件
Invoke-WebRequest "http://127.0.0.1:8765/api/logs/download" -OutFile datainsight.log
```

UI：侧栏「运行日志」→ 实时列表、级别过滤、搜索、下载。

## 7. API

| Method | Path | 说明 |
|---|---|---|
| `GET` | `/api/bootstrap` | Agent 目录、数据资产、知识库、运行时、插件统计 |
| `GET` | `/api/conversations` | 历史列表 |
| `POST` | `/api/conversations` | 新建会话 |
| `GET` | `/api/conversations/{id}` | 完整消息与 artifacts |
| `PATCH` | `/api/conversations/{id}` | 重命名 / 置顶 / 更新 agents |
| `DELETE` | `/api/conversations/{id}` | 删除 |
| `POST` | `/api/chat` | NDJSON 流式运行 |
| `GET` | `/api/reports/{file}` | 下载 PPTX |
| `GET` | `/api/logs` | 最近日志（`limit` / `level` / `q`） |
| `GET` | `/api/logs/download` | 下载日志文件 |
| `GET` | `/api/pipeline/plugins` | 插件目录（含标准参数） |
| `GET` | `/api/pipeline/plugins/{name}` | 单个插件定义 |
| `GET` | `/api/pipeline/custom` | 自定义插件列表 |
| `POST` | `/api/pipeline/custom` | 注册/更新自定义插件 |
| `DELETE` | `/api/pipeline/custom/{name}` | 删除自定义插件 |
| `POST` | `/api/pipeline/validate` | 校验 `{question}` 或 `{pipeline}` |
| `POST` | `/api/pipeline/run` | 校验并执行任务流 |
| `GET` | `/api/pipeline/outputs/{file}` | 下载写出文件 |

Pipeline 示例：

```powershell
curl.exe -s -X POST http://127.0.0.1:8765/api/pipeline/run `
  -H "Content-Type: application/json" `
  -d '{"question":"分析近 24 个月 GMV 的异常与趋势","llm":false}'
```

`POST /api/chat` 请求：

```json
{
  "message": "分析近 24 个月 GMV 的异常与趋势",
  "agents": ["query", "insight"],
  "conversation_id": "conv_xxx",
  "animate": true
}
```

事件示例：

```ndjson
{"type":"plan","tasks":[{"agent":"query","role":"primary"}]}
{"type":"step_start","agent":"insight","step_id":"anomaly","title":"检测异常事件"}
{"type":"artifact","artifact":{"kind":"anomaly","data":{"anomalies":[]}}}
{"type":"message","content":"## 结论…"}
{"type":"done","conversation_id":"conv_xxx","title":"…"}
```

## 8. 扩展

新增一个 skill：

```python
from agent.registry import SkillResult, skill

@skill("my_operator", "我的算子", "做什么，什么时候用", ("insight",))
def my_operator(ctx, args):
    ctx.set("my_result", ...)
    artifact = {"kind": "insight", "title": "...", "data": {...}}
    ctx.artifact(artifact, ctx.current_agent)
    return SkillResult(summary="完成", artifacts=[artifact])
```

然后在任意 Agent 的 `plan()` 中加入这个 skill 步骤，注册表会自动发现。新增 Agent 只需实现 `AgentSpec` / `plan()` / `synthesize()` 并注册到 `agents/__init__.py`。

## 9. 目录

```text
app.py                  HTTP / NDJSON / routes
dag_engine/             逻辑 DAG 引擎（DSL、校验、字符图、路由、执行器、算子、示例）
dsh-plugin/             DSH Host bundle（catalog / plan / plan_run / run / run_status tools）
agent/                  loop, context, orchestrator, NLU, 自适应计划, 规划器, 总结, DSH 配置, LLM edge
agents/                 Query / Insight / Report subagents
pipeline/               插件模型、注册表、引擎、设计器、读取/算子/Python/写出
skills/                 registry + shared + analytics + planning + pipeline + report + ppt engine
server/                 warehouse, SQLite store, BM25 knowledge, schema catalog, logging, dag_api / dag_service
knowledge/              9 篇指标/字典/规则/playbook/pipeline
web/                    vanilla JS SPA, SVG charts, markdown renderer, DAG 工作台（dag.html）
scripts/                seed warehouse, seed demo history, smoke tests
scripts/dev/            CDP / DOM / 几何验证工具
docs/                   architecture, pipeline, screenshots；archive/ 是早期的分层实现文档
data/                   warehouse.db, app.db, reports/, pipeline_outputs/, dag_outputs/, dag_inputs/
logs/                   datainsight.log（滚动日志）
```

## 10. 验证

```powershell
# 生成数仓
python scripts/seed_data.py

# 生成三条真实历史（会清空 app.db 会话）
python scripts/seed_demo.py

# 意图窗口 + 自适应计划 + 3/24 个月隔离验证
python scripts/smoke_intent.py

# LLM NL2SQL（含非法 SQL 回退）验证
python scripts/smoke_nl2sql.py

# 全链路 LLM 验证（意图 → 计划 → NL2SQL → 逻辑 DAG → 报告）
python scripts/smoke_llm_chain.py

# 逻辑 DAG 引擎和应用层的单元测试、接口测试（引擎 + 应用）
python -m pytest -q

# DAG 工作台的浏览器测试（需要 Playwright；模块位置通过 PLAYWRIGHT_MODULE 指定）
node tests/e2e/dag_page.mjs

# 聊天界面里智能见解的浏览器测试：DAG 卡片实时显示节点状态
node tests/e2e/chat_insight.mjs

# DSH 插件工具（Node 24）
node scripts/dev/test_dsh_plugin.mjs

# 端到端 Agent 冒烟
python scripts/smoke_agent.py "查询 2026 年各品类销售额" query

# Pipeline 单元级冒烟（设计 / 校验 / 执行 / 安全 / 环路 / 自定义插件）
python scripts/smoke_pipeline.py

# Pipeline HTTP 冒烟（目录 / 校验 / 运行 / 下载 / 自定义插件 / CSV 往返）
python scripts/smoke_test_pipeline.py

# 全链路 HTTP 冒烟（含日志断言）
python scripts/smoke_test.py

# 浏览器 DOM / 几何审计（可选，需 Chrome 远程调试，见 scripts/dev/README.md）
python scripts/dev/dom_audit.py "http://127.0.0.1:8765/#c=conv_xxx"
python scripts/dev/ui_audit.py "http://127.0.0.1:8765/#c=conv_xxx"

# 服务健康
curl http://127.0.0.1:8765/api/health
```

## 11. 安全与边界

- 数仓连接只读（SQLite `mode=ro` + `query_only=ON`）。
- SQL 双层守卫：只允许单条 `SELECT/WITH`，拒绝注释、写操作、SQLite 元数据；自动追加 `LIMIT`。
- Python 插件多层防护：AST 白名单、受限内置函数、执行超时、输出行数上限；不构成强沙箱，多租户需子进程/容器隔离。
- 报告、Pipeline 输出文件名白名单与路径穿越防护。
- 日志不记录 token、API Key；仅记录模型名、耗时与错误摘要。
- 演示数据为合成数据，不包含真实客户信息。
- 模型边缘失败时自动回退到本地确定性推理，不阻塞分析。

## 12. Credits

- Agent SDK 设计基线：[DeepSeek Harness](https://github.com/deepseek-ai/deepseek-harness)
- PPT 叙事与设计规范：[ppt-master](https://github.com/hugohe3/ppt-master)
- 图表、报告、Web 界面均为本项目原创实现。
