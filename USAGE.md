# DataInsight 使用与配置说明

本文是面向使用者和平台管理员的配置手册，重点说明：

1. 如何运行与检查当前环境。
2. 如何对接远程大模型 API（DeepSeek / OpenAI-compatible / Ollama / vLLM）。
3. 如何向 Knowledge Base 注入业务知识。
4. 如何注入表、列、同义词等 Schema 信息。
5. 如何扩展 Skill、Agent、数据源、报告模板和远程 Catalog。
6. 常见故障排查与生产化注意事项。

> 当前版本是**单机 Demo**：知识、Schema 与运行时配置均采用“文件 + 重启”方式生效，未内置热加载和管理 API。文中标注“生产设计/建议”的接口，是扩展方向，不是当前已上线的端点；完整设计见 [DESIGN.md](DESIGN.md)。

---

## 1. 运行与快速检查

### 1.1 Windows 启动

```powershell
cd DataInsight
.\run.ps1
```

默认地址：

```text
http://127.0.0.1:8765
```

指定端口：

```powershell
.\run.ps1 -Port 8766
```

指定 Python：

```powershell
.\run.ps1 -Python "C:\Python312\python.exe"
```

### 1.2 通用启动

```bash
python -m pip install -r requirements.txt
python app.py --port 8765
```

要求 Python 3.11+，核心依赖为 `pandas`、`numpy`、`python-pptx`。

### 1.3 检查服务与运行时

```powershell
# 健康检查
Invoke-RestMethod http://127.0.0.1:8765/api/health

# 运行时、Agent、数据资产、知识库
Invoke-RestMethod http://127.0.0.1:8765/api/bootstrap
```

重点看：

| 字段 | 含义 |
|---|---|
| `runtime.mode` | `local` 或 `llm` |
| `runtime.provider` | `本地确定性推理器` 或 `DeepSeek` |
| `knowledge.documents` | 知识文档数量 |
| `dataset.tables` | 已注册的表与行数 |
| `agents[]` | 当前可用的子 Agent |

如果 UI 左下角显示 `LOCAL`，说明当前没有启用远程模型；显示 `LLM` 表示 Key 已被进程读取。

---

## 2. 配置总览

所有配置通过环境变量注入，应用启动时读取。

| 变量 | 默认值 | 作用 |
|---|---|---|
| `DATAINSIGHT_HOST` | `127.0.0.1` | HTTP 监听地址 |
| `DATAINSIGHT_PORT` | `8765` | HTTP 端口 |
| `DATAINSIGHT_DATA_DIR` | `./data` | 数据目录 |
| `DATAINSIGHT_DEMO_DELAY_MS` | `110` | 步骤动效间隔，0 可关闭 |
| `DATAINSIGHT_SPARK_THRESHOLD` | `120000` | 本地/Spark 路由阈值 |
| `DATAINSIGHT_MAX_SQL_ROWS` | `5000` | SQL 返回行数上限 |
| `DATAINSIGHT_LLM` | `auto` | `0`/`false`/`off` 禁用模型 |
| `DEEPSEEK_API_KEY` | 空 | 远程模型 Key |
| `DEEPSEEK_BASE_URL` | `https://api.deepseek.com/chat/completions` | Chat Completions 完整 URL |
| `DEEPSEEK_MODEL` | `deepseek-chat` | 模型名 |
| `DATAINSIGHT_LLM_TIMEOUT` | `35` | 模型请求超时（秒） |

### 2.1 当前 Shell 生效

PowerShell：

```powershell
$env:DEEPSEEK_API_KEY = "sk-..."
$env:DEEPSEEK_MODEL = "deepseek-chat"
.\run.ps1
```

Linux/macOS：

```bash
export DEEPSEEK_API_KEY="sk-..."
export DEEPSEEK_MODEL="deepseek-chat"
python app.py
```

### 2.2 Windows 持久化（当前用户）

```powershell
[Environment]::SetEnvironmentVariable("DEEPSEEK_API_KEY", "sk-...", "User")
[Environment]::SetEnvironmentVariable("DEEPSEEK_MODEL", "deepseek-chat", "User")
```

然后重新打开终端。

> 应用不会自动读取 `.env` 文件。若使用 `.env`，需要先手动导出到当前进程，或自行在 `config.py` 前增加 `dotenv` 加载。

### 2.3 配置生效规则

- 环境变量在 **进程启动时** 读取。
- 修改环境变量后必须重启 `app.py`。
- 所有配置都有默认值，缺少某个变量不会导致启动失败。
- 生产环境不要把 Key 写进代码、README、配置文件或前端。

---

## 3. 对接远程大模型 API

### 3.0 直接复用 Harness 配置（推荐）

只要本机 DeepSeek Harness 已登录并配置了默认模型，本工程**不需要再设置 API Key**：

```powershell
.\run.ps1
```

应用启动时按以下优先级解析模型路由：

| 优先级 | 来源 | 说明 |
|---|---|---|
| 1 | `DEEPSEEK_API_KEY` | OpenAI 兼容端点，显式覆盖 |
| 2 | Harness `llm-pi-ai` provider | 读取 profile 中的 provider 配置与 `apiKeyEnv`，环境变量存在时使用 |
| 3 | Harness 登录账号 token | `$DSH_HOME/.credentials.yaml` 中的 `deepseek-account-platform/default`，走 Anthropic Messages |
| 4 | 本地规则 | 无可用模型时自动回退 |

实现位置：`agent/dsh_config.py` 负责读取 `$DSH_HOME`、`profiles/<profile>/cordis.patch.yml` 与凭据；`agent/llm.py` 负责两种传输（OpenAI Chat Completions / DeepSeek Anthropic Messages）。

验证：

```powershell
(Invoke-RestMethod http://127.0.0.1:8765/api/bootstrap).runtime
(Invoke-RestMethod http://127.0.0.1:8765/api/bootstrap).dsh
```

期望看到：

```json
{
  "mode": "llm",
  "provider": "deepseek-account",
  "model": "deepseek-flash",
  "source": "dsh:account",
  "detail": "复用 Harness 登录账号；映射 deepseek-v4.1-flash → deepseek-flash"
}
```

说明：

- 如果 Harness 的默认模型是其他厂商（如 `volcengine`），应用会优先使用该 provider 的 `apiKeyEnv`；环境变量不存在时，回退到账号可用模型（`deepseek-flash` / `deepseek-v4-pro`）。
- 账号模型会按 Harness 配置做映射，例如 `deepseek-v4.1-flash → deepseek-flash`。
- 不要在前端或日志中暴露 token；本工程只在服务端读取并用于出站请求。
- 如需临时关闭模型：`$env:DATAINSIGHT_LLM="off"`。

### 3.1 当前支持范围

当前实现是 **OpenAI-compatible Chat Completions**：

```text
POST {DEEPSEEK_BASE_URL}
Authorization: Bearer {DEEPSEEK_API_KEY}
Content-Type: application/json
```

请求体由 [agent/llm.py](agent/llm.py) 构造，包含：

```json
{
  "model": "deepseek-chat",
  "messages": [
    {"role": "system", "content": "只输出 JSON..."},
    {"role": "user", "content": "..."}
  ],
  "temperature": 0.1,
  "max_tokens": 1200,
  "response_format": {"type": "json_object"}
}
```

### 3.2 接入 DeepSeek

```powershell
$env:DEEPSEEK_API_KEY = "sk-..."
$env:DEEPSEEK_BASE_URL = "https://api.deepseek.com/chat/completions"
$env:DEEPSEEK_MODEL = "deepseek-chat"
$env:DATAINSIGHT_LLM = "auto"
.\run.ps1
```

验证：

```powershell
(Invoke-RestMethod http://127.0.0.1:8765/api/bootstrap).runtime
```

期望看到：

```json
{
  "available": true,
  "provider": "DeepSeek",
  "model": "deepseek-chat",
  "mode": "llm"
}
```

### 3.3 接入 OpenAI-compatible 服务

```powershell
$env:DEEPSEEK_API_KEY = "your-key"
$env:DEEPSEEK_BASE_URL = "https://api.openai.com/v1/chat/completions"
$env:DEEPSEEK_MODEL = "gpt-4o-mini"
.\run.ps1
```

变量名虽然叫 `DEEPSEEK_*`，但适配器只要求 OpenAI-compatible 协议，可指向任意兼容网关。

### 3.4 接入本地 Ollama / vLLM

Ollama：

```powershell
$env:DEEPSEEK_API_KEY = "ollama"
$env:DEEPSEEK_BASE_URL = "http://127.0.0.1:11434/v1/chat/completions"
$env:DEEPSEEK_MODEL = "qwen2.5:14b"
.\run.ps1
```

vLLM：

```powershell
$env:DEEPSEEK_API_KEY = "local"
$env:DEEPSEEK_BASE_URL = "http://127.0.0.1:8000/v1/chat/completions"
$env:DEEPSEEK_MODEL = "Qwen2.5-14B-Instruct"
.\run.ps1
```

注意：

- 当前代码会发送 `response_format={"type":"json_object"}`。如果目标服务不支持该字段，需要修改 [agent/llm.py](agent/llm.py)，删除该字段，并在 system prompt 中加强 JSON 约束。
- 部分本地服务不支持 `Authorization`，但仍可传任意非空 Key。
- 部分网关返回的 JSON 被包在 Markdown code fence 中，当前 `json_chat()` 会尝试用正则提取第一个 `{...}`；如果格式更复杂，需要自定义解析。

### 3.5 当前模型实际参与哪些阶段

这是最容易误解的地方：

| 阶段 | 是否调用远程模型 | 说明 |
|---|---|---|
| 意图识别 | 默认否 | 规则解析，保证可审计 |
| SQL 生成 | **是（v1.3）** | LLM 基于表列、口径与窗口推理 NL2SQL；校验失败回退模板 |
| 数据查询 | 否 | 只读 SQLite |
| 异常/趋势/阈值/预测 | 否 | numpy/pandas 确定性计算 |
| Pipeline 编排 | **是（可选）** | 生成任务流 JSON，随后全量校验，失败回退模板 |
| 洞察综合 | **是（可选）** | headline + recommendations |
| PPT 渲染 | 否 | ppt-master 模板 + 统计数据 |

配置 Key 后，不会把 SQL 生成交给模型，因此不会出现“模型编造表名/指标”的风险；模型只在统计结果之后做语言层面的反思与建议。Pipeline 编排同样受控：模型只输出插件名与参数，运行前必须通过注册表、参数、DAG 三重校验。

如果希望模型参与意图解析或 SQL 生成，需要扩展 [agent/llm.py](agent/llm.py) 与对应 Skill，参见 [DESIGN.md](DESIGN.md) 第 8.1.3 节。

### 3.6 Azure OpenAI / 特殊鉴权

当前适配器只支持：

```http
Authorization: Bearer <key>
```

Azure OpenAI 通常需要：

```http
api-key: <key>
```

并且 URL 形如：

```text
https://<resource>.openai.azure.com/openai/deployments/<deployment>/chat/completions?api-version=...
```

如需接入 Azure，修改 [agent/llm.py](agent/llm.py) 的 `chat()`：

```python
headers = {
    "Content-Type": "application/json",
    "api-key": DEEPSEEK_API_KEY,
}
```

其他需要签名、OAuth、mTLS 的网关，建议在模型前增加一个内部 LLM Gateway，由网关做鉴权和协议转换，DataInsight 只对接统一的 OpenAI-compatible 入口。

### 3.7 超时、重试与降级

- 当前：单次请求，超时由 `DATAINSIGHT_LLM_TIMEOUT` 控制。
- 任何异常都会回退到本地确定性结果。
- 远程模型不可用不影响 Query/Insight/Report 主流程。
- 生产建议：在 [agent/llm.py](agent/llm.py) 增加：
  - 指数退避重试（仅幂等请求）；
  - 熔断；
  - 调用耗时/token 日志；
  - 多模型路由与降级。

### 3.8 Key 安全

- 只放服务端环境变量或 Secret Manager。
- 不要写进前端、截图、日志、Git。
- 生产环境限制出站域名，防 SSRF。
- 不要把数据库密码、内部密钥拼进 Prompt。
- 知识/查询结果视为不可信输入，防止 Prompt Injection。

### 3.9 自适应分析计划与时间窗口

洞察 Agent 不再执行固定流程。每次运行前会生成一份**分析计划**：

```text
真实意图 + 时间范围 + 数据资产
  → 选择算子（anomaly/trend/threshold/contribution/forecast/quality）
  → 决定是否生成 Pipeline
  → 决定分析窗口
  → 按计划生成步骤列表
```

规则：

1. **用户显式时间范围永远优先**：模型不能把「近 3 个月」扩成「近 24 个月」。
2. **短窗口自动回看基线**：窗口 < 90 天时额外向前取 56 天用于滚动基线，但图表与结论只展示用户窗口。
3. **取数类问题不强行分析**：如「华东 3 月 GMV 是多少」只保留意图 → 计划 → 回答。
4. **模型不可用时**使用意图驱动的启发式规则，行为一致。

你在对话里会看到一张「分析计划」卡：窗口、算子、目标与推理依据；历史会话也会回放。

验证：

```powershell
python scripts/smoke_intent.py
```

覆盖：3 个月窗口、14 天窗口、24 个月窗口、自适应算子选择、取数问题短路、图表范围与结论窗口一致。

### 3.10 LLM 推理 NL2SQL

v1.3 起，SQL 生成由模型推理完成，不再是“意图结构体 → 模板”：

```text
用户问题 + 解析意图 + 表列 + 指标口径 + 时间窗口 + 真实枚举值
  → 模型输出 {sql, metric, dimension, chart, explanation, confidence, rationale}
  → SQL Guard（单条只读 + LIMIT）
  → 表白名单校验
  → 窗口合规校验（SQL 必须包含用户窗口字面量）
  → 别名/维度校验（dim 别名、无维度不 GROUP BY）
  → 执行；失败自动回退模板并重试
```

对话中 SQL 卡会显示来源：

- `LLM · deepseek-flash · 置信度 86%`：模型生成；
- `模板回退`：模型不可用或校验失败，卡片下方给出原因。

明细查询：

- “查询 10 个客户”“列出前 5 个商品”“查询最近 10 个订单”会被识别为 `query_type=rows`；
- 返回明细表 + 行数 KPI，不做聚合、同比或图表；
- 意图卡会显示 `list / 明细 / customer`，不会再默认成 GMV。

### 3.11 全链路 LLM 推理

配置模型后，链路中的“判断”环节默认交给模型，数字计算仍保持确定性：

| 环节 | 模型职责 | 回退 |
|---|---|---|
| 意图 | 复核 query_type、实体、指标、维度、时间 | 规则解析 |
| NL2SQL | 结合表列/口径/窗口生成 SQL | 模板 SQL |
| 分析计划 | 选择算子、窗口、是否生成任务流 | 启发式计划 |
| Pipeline | 选择分支（月度/日粒度/品类/贡献/预测） | 模板任务流 |
| 洞察综合 | headline 与建议 | 本地规则结论 |
| 报告叙事 | 7 页结论式标题 | 模板标题 |
| 统计/图表/PPT | 不交给模型，保证可复现 | — |

关闭 Pipeline 的模型编排：

```powershell
$env:DATAINSIGHT_PIPELINE_LLM="0"
```

全链路验证：

```powershell
python scripts/smoke_llm_chain.py
```

输出会逐项检查 `intent.source=llm`、`sql.source=llm`、`analysis_plan.source=llm`、`pipeline_plan.strategy=llm`、`pipeline_run.ok`、`insight_board.model_reflection`、`deck_outline.source=llm`。没有可用模型时脚本打印 `SKIP`。

你可以这样验证：

```powershell
python scripts/smoke_nl2sql.py
```

覆盖：

- 品类、渠道、趋势、KPI 四类问题；
- 明细模式：“查询 10 个客户 / 列出前 5 个商品 / 查询最近 10 个订单”返回原始行，不出 GMV 聚合；
- 只读、排除取消订单、窗口字面量、已知表；
- 维度与问题一致（含“华东大区 GMV 趋势”的过滤 + 时间维度）；
- 注入未知表 SQL 时回退模板且仍能执行；
- `DATAINSIGHT_LLM=off` 时纯模板路径。

---

## 4. 注入知识

### 4.1 当前机制

知识库位于：

```text
knowledge/*.md
```

[server/knowledge.py](server/knowledge.py) 在进程启动时读取全部 Markdown，构建 BM25 索引。

当前行为：

- 中文按字符 bigram 切分；
- 英文/数字按长度 ≥ 2 的 token 切分；
- `title` 权重 ×3，`tags` 权重 ×2；
- 每个问题返回 top-3；
- 知识检索由 Query/Insight Agent 共享。

> 当前**没有**热加载。新增或修改 `.md` 后必须重启应用。

### 4.2 注入步骤

1. 在 `knowledge/` 下新建文件，例如 `knowledge/membership.md`。
2. 写入 frontmatter 和正文：

```markdown
---
title: 会员复购率口径
category: metric
tags: [复购率, 会员, 90天, 留存]
owner: growth-analytics
effective_from: 2026-11-01
---
# 会员复购率口径

## 定义
统计周期内产生第二笔及以上订单的会员数 / 期初会员数。

## 公式
`COUNT(DISTINCT 复购会员) / COUNT(DISTINCT 期初会员)`

## 口径
- 统计窗口：90 天。
- 取消订单不计入复购。
- 退款订单仍计复购，但需单独披露退款率。
- 新客首单不计入复购分子。

## 使用建议
分析复购率时同时看新客占比与品类结构。

## 常见误用
不要用订单行数代替会员数；不要用全量历史用户作分母。
```

3. 重启：

```powershell
.\run.ps1
```

4. 验证：

```powershell
(Invoke-RestMethod http://127.0.0.1:8765/api/bootstrap).knowledge
```

`documents` 应增加。

5. 在聊天中问：

```text
会员复购率的口径是什么？
```

Query Agent 的 `knowledge_search` 卡片应命中新文档。

### 4.3 Frontmatter 规则

当前解析器非常轻量，只支持：

```yaml
---
title: 文本
category: metric
tags: [标签1, 标签2]
owner: text
effective_from: 2026-11-01
---
```

限制：

- 必须以 `---` 开头，且 frontmatter 结束后有 `---`。
- 只支持 `key: value` 的平面结构。
- `tags` 使用 `[a, b, c]` 的行内数组。
- 不支持嵌套 YAML、对象、多行数组。
- 重复 `title` 不会自动去重，建议人工保证唯一。
- 文件名建议 ASCII + 短横线，如 `inventory-turnover.md`；标题用中文。

### 4.4 文档编写规范

一份好的知识文档应包含：

1. **定义**：这个指标/规则是什么。
2. **公式**：可直接翻译成 SQL。
3. **范围**：时间窗口、状态过滤、币种、单位。
4. **排除项**：哪些订单/客户不算。
5. **示例**：一个正例、一个反例。
6. **负责人**：`owner`。
7. **生效时间**：口径变更时写 `effective_from`。
8. **常见误用**：防止模型/分析师误用。

建议按主题拆分，不要把所有内容塞进一个超长文件：

```text
knowledge/
  metrics.md              # 核心指标
  tables.md               # 表说明（与 Schema 互补）
  business-rules.md       # 状态/退款/取消
  analysis-playbook.md    # 分析方法
  anomaly-thresholds.md   # 阈值与事件日历
  report-playbook.md      # 报告规范
  region-channel.md       # 业务手册
  membership.md           # 新增主题
```

### 4.5 知识 vs Schema 的边界

| 内容 | 放哪里 | 示例 |
|---|---|---|
| 指标公式、业务规则、分析方法 | `knowledge/` | “退款率分母排除取消订单” |
| 表名、字段名、类型、同义词 | `server/schema.py` 的 `TABLE_META` | `revenue` 的类型是 `REAL` |
| 字段中文名 | 优先 Schema Catalog | `revenue` → “折后收入” |
| 表粒度、行数估计 | Schema Catalog | `fact_orders` → order item |
| 事件日历、playbook | `knowledge/` | 双 11、供应链中断 |

避免把同一字段的中文名同时写在两处且不一致；如果冲突，以 Schema Catalog 为准。

### 4.6 生产级知识注入（尚未内置）

当前没有管理 API。生产建议增加：

```http
POST /api/admin/knowledge
X-Admin-Token: <token>
Content-Type: application/json

{
  "id": "metric-membership",
  "title": "会员复购率口径",
  "category": "metric",
  "tags": ["复购率", "会员", "90天"],
  "content": "# 会员复购率口径\n..."
}
```

后端应：

1. 校验字段；
2. 以原子写方式生成 `knowledge/<slug>.md`；
3. 调用 `KB.reload()` 重建 BM25；
4. 记录审计日志；
5. 返回新的文档数。

远程知识 API 的同步契约、ETag、last-known-good、embedding 混合检索，见 [DESIGN.md](DESIGN.md) 第 9.5–9.6 节。

---

## 5. 注入表列信息

### 5.1 当前机制

表列语义层位于 [server/schema.py](server/schema.py) 的 `TABLE_META`。

每张表包含：

```python
"fact_orders": {
    "label": "订单事实表",
    "description": "订单商品行粒度，覆盖下单、收入、成本、利润、退款与渠道。",
    "grain": "order item",
    "row_estimate": 171026,
    "synonyms": ["订单", "销售", "营收", "GMV", "交易", "退款", "利润"],
    "columns": {
        "revenue": ("折后收入", ["GMV", "销售额", "营收", "收入"], "REAL"),
        "status": ("订单状态", ["状态", "取消", "完成"], "TEXT"),
        "is_refund": ("退款标记", ["退款", "退货"], "INTEGER"),
    },
}
```

列 tuple 的顺序固定：

```text
(中文名, 同义词列表, 数据类型)
```

`columns` 只用于检索与展示；实际 SQL 是否可执行取决于物理表是否存在。

### 5.2 注入一个新字段

1. 在物理表中增加字段：

```sql
ALTER TABLE fact_orders ADD COLUMN channel_group TEXT;
```

2. 在 `TABLE_META["fact_orders"]["columns"]` 增加：

```python
"channel_group": ("渠道分组", ["渠道大类", "线上", "线下"], "TEXT"),
```

3. 更新 `knowledge/` 中对应口径（如果有）。
4. 重启。
5. 验证：

```python
from server.schema import search_schema
print(search_schema("线上渠道销售额"))
```

应命中 `channel_group`。

### 5.3 注入一张新表

以库存表 `fact_inventory` 为例。

#### 第一步：创建物理表

```sql
CREATE TABLE fact_inventory (
  snapshot_date TEXT NOT NULL,
  product_id TEXT NOT NULL,
  warehouse TEXT NOT NULL,
  stock_qty INTEGER NOT NULL,
  safety_stock INTEGER NOT NULL,
  stock_status TEXT NOT NULL
);
CREATE INDEX idx_inventory_date ON fact_inventory(snapshot_date);
CREATE INDEX idx_inventory_product ON fact_inventory(product_id);
```

如果希望 Demo 重建时自动包含该表，应同时修改 [scripts/seed_data.py](scripts/seed_data.py)，在 `build()` 的 DDL 中增加表，并插入示例数据。然后：

```powershell
python scripts/seed_data.py --force
```

> `--force` 会重新生成 `data/warehouse.db`，原有数仓数据会丢失；不会删除会话 `app.db`。请先备份。

#### 第二步：注册表与列

```python
"fact_inventory": {
    "label": "库存快照事实表",
    "description": "每日 SKU × 仓库库存快照，支持缺货与周转分析。",
    "grain": "day × sku × warehouse",
    "row_estimate": 820000,
    "synonyms": ["库存", "缺货", "周转", "安全库存"],
    "columns": {
        "snapshot_date": ("快照日期", ["日期", "天"], "TEXT"),
        "product_id": ("商品 ID", ["商品", "SKU"], "TEXT"),
        "warehouse": ("仓库", ["仓", "仓配"], "TEXT"),
        "stock_qty": ("可售库存", ["库存量", "可售"], "INTEGER"),
        "safety_stock": ("安全库存", ["安全线"], "INTEGER"),
        "stock_status": ("库存状态", ["缺货", "低库存"], "TEXT"),
    },
},
```

#### 第三步：补知识

新增 `knowledge/inventory.md`：

```markdown
---
title: 库存与缺货口径
category: metric
tags: [库存, 缺货, 周转, 安全库存]
---
# 库存与缺货口径

- 可售库存：`stock_qty`。
- 缺货：`stock_status = 'OUT_OF_STOCK'`。
- 低库存：`0 < stock_qty < safety_stock`。
- 库存周转天数 = 平均库存 / 日均销量。
- 取消订单不影响库存快照。
```

#### 第四步：重启并验证

```powershell
.\run.ps1
```

```powershell
(Invoke-RestMethod http://127.0.0.1:8765/api/bootstrap).dataset.tables
```

应包含 `fact_inventory`。

聊天中提问：

```text
2026 年哪些商品缺货最严重？
```

Query Agent 应召回 `fact_inventory` 并生成库存查询。

### 5.4 字段设计建议

| 字段 | 建议 |
|---|---|
| `label` | 业务中文名，必填 |
| `description` | 一句话说明口径与用途 |
| `grain` | 明确粒度，如 order item / day × sku |
| `row_estimate` | 近似行数，用于规模展示，不要求精确 |
| `synonyms` | 把业务别名、英文名、缩写都放进去 |
| 列类型 | 与物理表一致；当前只用于展示/检索 |

同义词是 Schema 召回效果的关键：

```python
"revenue": ("折后收入", ["GMV", "销售额", "营收", "收入", "流水"], "REAL")
```

但不要把所有词都塞进一个字段；同义词应尽量互斥、可区分。

### 5.5 常见错误

| 错误 | 现象 | 修复 |
|---|---|---|
| 只加 `TABLE_META`，没建物理表 | 检索命中，查询报 `no such table` | 建表或移除注册 |
| 只建表，没加 `TABLE_META` | 检索不命中 | 注册 schema |
| 字段名拼错 | 召回正常，SQL 报列不存在 | 对齐物理字段 |
| 类型不一致 | 展示/排序异常 | 同步类型 |
| 未重启 | 新表/新列不可见 | 重启应用 |
| 同义词缺失 | 业务问法召回不到 | 补 synonyms/tags |
| 与 knowledge 口径冲突 | 模型解释不一致 | 统一权威来源 |

### 5.6 生产级 Schema 注入（尚未内置）

当前没有 `schema_catalog.json` 加载器，也没有远程 Catalog API。生产建议：

1. 将 Schema 外置为 `config/schema_catalog.json`；
2. 启动时 merge 到 `TABLE_META`；
3. 增加 `POST /api/admin/reload`；
4. 接远程 `/v1/catalog/tables`；
5. 做 schema drift 校验（远端有、物理库无 → 告警/阻断）；
6. 为 PII 字段增加 `sensitivity`，SQL 生成时默认不选。

完整契约、JSON 示例、合并优先级、自动内省（`PRAGMA table_info` / `information_schema`）见 [DESIGN.md](DESIGN.md) 第 10.5–10.8 节。

---

## 6. 扩展能力配置

### 6.1 新增一个 Skill

在 `skills/` 下新建模块，例如 `skills/inventory.py`：

```python
from agent.registry import SkillResult, skill
from server import warehouse

@skill(
    "inventory_turnover",
    "库存周转分析",
    "计算 SKU 库存周转天数与缺货风险",
    ("insight",),
)
def inventory_turnover(ctx, args):
    rows = warehouse.query(
        "SELECT product_id, AVG(stock_qty) AS avg_stock "
        "FROM fact_inventory GROUP BY product_id LIMIT 100"
    )["rows"]
    artifact = {
        "kind": "table",
        "title": "库存周转",
        "data": {
            "columns": [{"key": "product_id", "label": "商品"}, {"key": "avg_stock", "label": "平均库存", "type": "number"}],
            "rows": rows,
            "row_count": len(rows),
            "format": "number",
        },
    }
    ctx.artifact(artifact, ctx.current_agent)
    return SkillResult(summary=f"完成 {len(rows)} 个 SKU 的库存分析", artifacts=[artifact])
```

然后在 Agent 的 `plan()` 中加一步：

```python
{
    "id": "inventory",
    "title": "分析库存周转",
    "skill": "inventory_turnover",
    "detail": "读取库存快照并计算周转",
    "icon": "layers",
},
```

重启后，该 Skill 会被 `agent.registry.load_all()` 自动发现（需要确保模块在 `load_all` 的 import 列表中；当前 `load_all()` 显式导入 `skills.analytics` 等模块，若是新文件，建议加入 `skills/__init__.py` 或 `load_all`）。

### 6.2 新增一个 Agent

1. 新建 `agents/inventory_agent.py`：

```python
from agents.base import AgentSpec, BaseAgent

class InventoryAgent(BaseAgent):
    spec = AgentSpec(
        id="inventory",
        name="Inventory",
        title="库存分析",
        description="分析缺货、周转与安全库存。",
        color="#7A6FB5",
        icon="layers",
        skills=("schema_search", "inventory_turnover"),
        system_prompt="你是库存分析师，关注缺货、周转和安全库存。",
    )

    def plan(self, ctx):
        return [
            {"id": "schema", "title": "召回库存表列", "skill": "schema_search",
             "args": {"query": "库存 缺货 周转", "limit": 3}},
            {"id": "turnover", "title": "计算库存周转", "skill": "inventory_turnover"},
        ]

    def synthesize(self, ctx, results):
        return "库存分析已完成。"
```

2. 注册：

```python
from agents.inventory_agent import InventoryAgent
AGENTS["inventory"] = InventoryAgent()
```

3. 在 `agent/orchestrator.py` 的 `DEFAULT_ORDER` 中加入 `"inventory"`。
4. 在 `web/js/app.js` 的 `AGENT_ICON` 和 Agent 排序数组中补充 `inventory`。
5. 重启。

当前 UI 的 Agent 卡片来自 `/api/bootstrap`，新增 Agent 会自动显示；但图标、默认顺序需要前端补充。

### 6.3 接入新的数据源

当前 `server/warehouse.py` 只支持 SQLite。生产接入建议实现统一接口：

```python
class QueryGateway:
    def query(self, sql: str, params: tuple = (), max_rows: int = 5000) -> dict: ...
    def scalar(self, sql: str, params: tuple = ()): ...
    def estimate_scan(self, start: str, end: str) -> dict: ...
    def introspect(self) -> dict: ...
```

替换顺序：

1. 新增 `server/warehouse_trino.py` 或 `warehouse_http.py`。
2. 实现同样的返回结构（`columns/rows/row_count/truncated/elapsed_ms/sql`）。
3. 在 `server/warehouse.py` 中做 adapter 选择，例如：

```python
if os.environ.get("DATAINSIGHT_QUERY_BACKEND") == "http":
    from server.warehouse_http import ...
```

4. 保证远端执行也经过 SQL Guard。
5. 大查询要设置超时、最大扫描量与错误脱敏。

### 6.4 接入远程知识 / Schema Catalog

当前是文件注入。生产接入步骤：

1. 新增 `server/knowledge_sync.py` 或 `server/catalog_sync.py`。
2. 启动时/定时拉取远程 API。
3. 校验、diff、原子写。
4. 重建 `KB` / 合并 `TABLE_META`。
5. 失败保留 last-known-good。

这属于扩展开发，不是当前配置项。接口契约见 [DESIGN.md](DESIGN.md) 第 8.3、8.4、9.6、10.5–10.8 节。

### 6.5 新增报告模板

报告模板由 [skills/ppt_master_engine.py](skills/ppt_master_engine.py) 与 [skills/report.py](skills/report.py) 共同决定。

- 新增页：在 `build_deck()` 中增加 slide。
- 新增 preview 类型：在 `deck_design()` 的 `preview` 列表增加。
- 前端缩略图：在 `web/js/app.js::miniSlide()` 和 `modalSlide()` 增加类型。
- 保持“标题即结论、一页一个观点、原生可编辑”。

### 6.6 新增模型 Provider

如果目标 API 不是 OpenAI-compatible：

1. 新建 `agent/llm_provider_x.py`。
2. 实现 `chat(system, user) -> str` 与 `status()`。
3. 在 `agent/llm.py` 中根据环境变量路由。
4. 保留 `json_chat()` 的 JSON 解析与 fallback。
5. 不要把 Provider 鉴权逻辑放进前端。

### 6.7 Pipeline 插件扩展

智能见解 Agent 的分析由逻辑 DAG 引擎执行，新增分析方法的做法是登记一个算子（见 `docs/DAG_ENGINE.md` 的 4.1 节）。`pipeline/` 目录里的插件任务流是旧实现，见解 Agent 已不再使用，`/api/pipeline/*` 仍然可用，是否下线待定。

#### 6.7.1 查看现有插件

```powershell
# 全部插件（含标准参数）
Invoke-RestMethod http://127.0.0.1:8765/api/pipeline/plugins | ConvertTo-Json -Depth 6

# 自定义插件文件
Invoke-RestMethod http://127.0.0.1:8765/api/pipeline/custom
```

UI 侧在右侧面板的“数据资产”里可以看到插件统计；对话中的任务流卡片会展示每个节点及其参数。

#### 6.7.2 新增标准算子插件

在 `pipeline/operators.py` 中追加：

```python
from pipeline.model import ParamSpec
from pipeline.registry import PluginOutput, plugin

@plugin(
    "inventory_turnover",
    "库存周转",
    "operator",
    "按 SKU 计算库存周转天数",
    params=[
        ParamSpec("stock", "库存字段", "column", default="stock_qty"),
        ParamSpec("sales", "销量字段", "column", default="units"),
        ParamSpec("days", "统计天数", "integer", default=30, min=1, max=365),
    ],
    tags=["inventory", "operator"],
    category="inventory",
)
def inventory_turnover(node, inputs, ctx):
    frame = inputs[0].frame.copy()
    stock = frame[node.params["stock"]]
    sales = frame[node.params["sales"]]
    frame["turnover_days"] = (stock / sales.replace(0, pd.NA) * int(node.params["days"])).round(1)
    return PluginOutput(
        frame=frame,
        metrics={"avg_turnover": float(frame["turnover_days"].mean())},
        note="库存周转天数已生成",
    )
```

重启后自动出现在 `/api/pipeline/plugins`，设计器可按需引用。

#### 6.7.3 新增读取插件

```python
@plugin("parquet_source", "Parquet 读取", "source", "读取 data/ 下 parquet",
        params=[ParamSpec("path", "路径", "string", required=True)],
        tags=["read", "parquet"], category="source")
def parquet_source(node, inputs, ctx):
    import pandas as pd
    from config import DATA_DIR
    path = (DATA_DIR / node.params["path"]).resolve()
    frame = pd.read_parquet(path)
    return PluginOutput(frame=frame, metrics={"rows": len(frame), "source": "parquet"})
```

#### 6.7.4 注册自定义 Python 插件

无需改代码，通过 API 注册，立即生效：

```powershell
$body = @{
  name = "pct_change_demo"
  title = "环比变化"
  description = "计算数值字段的环比百分比"
  params = @(@{ name = "column"; label = "字段"; type = "column"; default = "revenue" })
  code = @"
col = params.get('column') or 'revenue'
df = df.copy()
values = pd.to_numeric(df[col], errors='coerce')
df['pct_change'] = (values.pct_change() * 100).round(2)
result = df[['pct_change']].fillna(0)
metrics = {'max_abs_pct': float(result['pct_change'].abs().max())}
"@
  tags = @("custom", "change")
} | ConvertTo-Json -Depth 5

Invoke-RestMethod http://127.0.0.1:8765/api/pipeline/custom -Method Post `
  -ContentType 'application/json' -Body $body
```

注册后：

- `GET /api/pipeline/plugins` 中出现 `pct_change_demo`，`kind=custom`，参数为 `column`；
- 可在 `POST /api/pipeline/run` 的节点里直接引用；
- 持久化在 `data/custom_plugins.json`，重启后仍存在；
- `DELETE /api/pipeline/custom/pct_change_demo` 可删除。

安全限制：禁止 `import os/sys/subprocess`、`__dunder__`、`eval/exec/open`，执行超时默认 8 秒。

#### 6.7.5 编写一个任务流

```json
{
  "pipeline": {
    "name": "region_rollup",
    "nodes": [
      {"id": "src", "plugin": "warehouse_sql", "params": {"preset": "region"}, "inputs": []},
      {"id": "rank", "plugin": "rank_values", "params": {"by": "revenue"}, "inputs": ["src"]},
      {"id": "sink", "plugin": "csv_sink", "params": {"name": "region_rank"}, "inputs": ["rank"]}
    ]
  }
}
```

```powershell
Invoke-RestMethod http://127.0.0.1:8765/api/pipeline/run -Method Post `
  -ContentType 'application/json' -Body (Get-Content .\pipeline.json -Raw)
```

响应包含逐节点状态、耗时、行数、指标与文件下载 URL。

#### 6.7.6 配置项

| 变量 | 默认 | 说明 |
|---|---|---|
| `DATAINSIGHT_PIPELINE_SAMPLE` | `12` | sink 预览行数 |
| `DATAINSIGHT_PIPELINE_MAX_NODES` | `40` | 单条任务流节点上限 |
| `DATAINSIGHT_PIPELINE_PY_TIMEOUT` | `8000` | Python 插件超时（毫秒） |

输出目录：`data/pipeline_outputs/`；输入目录：`data/pipeline_inputs/`。

详细插件清单与契约见 [docs/PIPELINE.md](docs/PIPELINE.md)。

### 6.8 扩展配置检查清单

- [ ] 新 Skill 已在 `load_all()` 或 Agent plan 中引用。
- [ ] 新 Agent 已注册到 `AGENTS` 和 `DEFAULT_ORDER`。
- [ ] 前端图标/顺序已补。
- [ ] 新 artifact `kind` 有对应 renderer。
- [ ] 新数据源返回结构与 `warehouse.query()` 一致。
- [ ] 新表已建物理表、索引、注册 Schema、补知识。
- [ ] 重启后 `/api/bootstrap` 能看到新 Agent/表/知识。
- [ ] 测试了异常、空数据、权限不足、超时。

### 6.9 运行日志

日志位置：`logs/datainsight.log`（滚动，默认 5 MB × 5 份）。同时输出到控制台，并保留最近 800 条在内存环形缓冲。

配置：

| 变量 | 默认 | 说明 |
|---|---|---|
| `DATAINSIGHT_LOG_DIR` | `./logs` | 日志目录 |
| `DATAINSIGHT_LOG_MAX_BYTES` | `5242880` | 单文件大小 |
| `DATAINSIGHT_LOG_BACKUPS` | `5` | 滚动份数 |
| `DATAINSIGHT_LOG_RING` | `800` | 内存缓冲条数 |

会记录：

- 启动参数与模型路由（provider/model/source，不含 token）；
- 每次 chat：会话、Agent、字符数、耗时、artifact 数；
- Agent 与每一步 skill：状态、耗时、摘要；
- Pipeline 每节点：id、插件、状态、行数、耗时、错误；
- 模型调用：provider/model/耗时/字符数（不记录 prompt 正文）；
- 慢查询（> 800ms）；
- 所有异常堆栈。

查看方式：

```powershell
# API
Invoke-RestMethod "http://127.0.0.1:8765/api/logs?limit=50" | ConvertTo-Json -Depth 5
Invoke-RestMethod "http://127.0.0.1:8765/api/logs?level=WARNING&q=pipeline"

# 下载
Invoke-WebRequest "http://127.0.0.1:8765/api/logs/download" -OutFile datainsight.log

# UI：侧栏「运行日志」
```

日志中的时间戳为本地时间，级别包含 DEBUG/INFO/WARNING/ERROR。UI 每 3 秒自动刷新，可按级别和关键字过滤。

---

## 7. 配置验证清单

### 7.1 远程模型

```powershell
$b = Invoke-RestMethod http://127.0.0.1:8765/api/bootstrap
$b.runtime
```

- `mode=llm`；
- `available=true`；
- 问一个分析问题，确认洞察 headline 有变化（可选）。

### 7.2 知识

```powershell
(Invoke-RestMethod http://127.0.0.1:8765/api/bootstrap).knowledge.documents
```

应增加。

聊天输入“XX 口径是什么”，展开 `知识检索` artifact，确认命中新文档。

### 7.3 Schema

```powershell
(Invoke-RestMethod http://127.0.0.1:8765/api/bootstrap).dataset.tables
```

应包含新表与正确行数。

```python
from server.schema import search_schema
search_schema("库存 缺货")
```

应命中新表/列。

### 7.4 报告

```powershell
Get-ChildItem data\reports
```

最新 PPTX 存在；聊天中点击“下载 PPTX”能打开。

### 7.5 历史

```powershell
(Invoke-RestMethod http://127.0.0.1:8765/api/conversations).conversations
```

历史会话的 payload 应包含 `runs`、`artifacts`。

### 7.6 Pipeline

```powershell
# 插件目录
(Invoke-RestMethod http://127.0.0.1:8765/api/pipeline/plugins).summary

# 校验
$body = '{"question":"分析近 12 个月 GMV 的异常与趋势","llm":false}'
Invoke-RestMethod http://127.0.0.1:8765/api/pipeline/validate -Method Post `
  -ContentType 'application/json' -Body $body

# 执行
$run = Invoke-RestMethod http://127.0.0.1:8765/api/pipeline/run -Method Post `
  -ContentType 'application/json' -Body $body
$run.ok
$run.run.counts
$run.run.files
```

期望：

- `summary.plugin_count` ≥ 33；
- `validate.ok = true`，节点数 ≥ 10；
- `run.ok = true`，`counts.error = 0`；
- `run.files` 至少一个，`url` 可直接下载；
- 对话中出现任务流卡、校验卡、执行时间线、Python 代码卡与写出结果。

```powershell
# 一键回归
python scripts/smoke_pipeline.py
python scripts/smoke_test_pipeline.py
```

---

## 8. 故障排查

| 现象 | 可能原因 | 处理 |
|---|---|---|
| UI 显示 `LOCAL` | Key 未传给进程 / `DATAINSIGHT_LLM=0` / 未重启 | 在同一 Shell 设置变量并重启 |
| 模型 401 | Key 错误或过期 | 更新 Key |
| 模型 404 | `DEEPSEEK_BASE_URL` 少了 `/chat/completions` 或网关路径不对 | 使用完整 URL |
| 模型超时 | 网络/模型慢 | 增大 `DATAINSIGHT_LLM_TIMEOUT`，或检查出站代理 |
| 模型返回非 JSON | 模型不支持 JSON mode | 删除 `response_format` 或换模型 |
| 知识不命中 | 文件不在 `knowledge/`、frontmatter 格式错、未重启 | 检查 frontmatter 与重启 |
| 知识命中错误文档 | 同义词不足/文档重复 | 补 tags、拆分文档、删重复 |
| 新表查不到 | 未注册 `TABLE_META` 或未重启 | 注册并重启 |
| 表注册了但查询报 no such table | 物理表不存在 | 建表，或从 schema 移除 |
| 字段类型不匹配 | schema 类型与物理表不一致 | 对齐类型 |
| 报告 404 | `app.db` 里的 URL 对应文件被删 | 重新生成报告 |
| Pipeline 校验失败 | 插件名错、参数缺失、环路、缺 sink | 看 `pipeline_validation` 卡的 issues |
| Python 节点报错 | 代码语法、字段不存在、超时 | 看 `pipeline_run` 中该节点的 error |
| 自定义插件不可用 | 文件损坏、代码含禁用语法 | 检查 `data/custom_plugins.json` 与 400 响应 |
| 写出文件 404 | `data/pipeline_outputs/` 被清理 | 重新运行任务流 |
| 任务流节点过多 | 问题包含多个主题 | 收窄问题，或设置 `DATAINSIGHT_PIPELINE_MAX_NODES` |
| 端口占用 | 已有进程 | `.\run.ps1 -Port 8766` |
| 页面无历史 | `app.db` 被清空 | 重新运行 seed 或正常使用 |
| SQL 被拒绝 | 包含注释/写操作/多语句 | 只使用单条 SELECT |

日志：

```powershell
# 前台运行可直接看输出
.\run.ps1

# 若使用后台进程，查看对应 job/终端输出
```

---

## 9. 生产化注意事项

当前 Demo 不包含生产级鉴权与多租户。上线前至少补齐：

1. **HTTPS** 与反向代理；`/api/chat` 关闭缓冲。
2. **SSO/OIDC** 与角色权限；管理 API 单独鉴权。
3. **Secret Manager** 保存模型 Key 和数据库凭据。
4. **查询网关**：服务端二次 SQL Guard、只读账号、超时、最大扫描量。
5. **多租户**：tenant/ACL、知识过滤、Schema 过滤、行级权限。
6. **审计**：谁在何时改了知识/Schema、导出了什么报告。
7. **限流**：按用户/租户限制 QPS、并发、报告生成。
8. **可观测性**：turn_id、Agent 耗时、失败率、模型 token/成本。
9. **备份**：`app.db`、`warehouse.db`、`data/reports`。
10. **数据分类**：PII 字段标记与脱敏，禁止把敏感行级数据发给外部模型。

---

## 10. 附录：常用命令与文件

### 10.1 命令

```powershell
# 启动
.\run.ps1

# 健康检查
Invoke-RestMethod http://127.0.0.1:8765/api/health

# 运行时
(Invoke-RestMethod http://127.0.0.1:8765/api/bootstrap).runtime

# 知识数量
(Invoke-RestMethod http://127.0.0.1:8765/api/bootstrap).knowledge

# 表资产
(Invoke-RestMethod http://127.0.0.1:8765/api/bootstrap).dataset.tables

# Pipeline 插件统计
(Invoke-RestMethod http://127.0.0.1:8765/api/bootstrap).pipeline

# 重建 Demo 数仓（会丢原数仓）
python scripts/seed_data.py --force

# 重新生成三条演示历史（会清空 app.db 会话）
python scripts/seed_demo.py

# HTTP 冒烟
python scripts/smoke_test.py

# Pipeline 冒烟
python scripts/smoke_pipeline.py
python scripts/smoke_test_pipeline.py
```

### 10.2 关键文件

| 文件 | 用途 |
|---|---|
| `config.py` | 环境变量与路径 |
| `agent/llm.py` | 远程模型适配 |
| `knowledge/*.md` | 知识文档 |
| `server/knowledge.py` | BM25 知识检索 |
| `server/schema.py` | 表列语义元数据 |
| `server/warehouse.py` | 只读查询网关 |
| `agents/*.py` | 子 Agent |
| `pipeline/` | 插件模型、注册表、引擎、设计器、读取/算子/Python/写出 |
| `skills/*.py` | 24 个 Skill |
| `skills/ppt_master_engine.py` | PPT 渲染 |
| `web/js/app.js` | 前端渲染与交互 |
| `data/app.db` | 会话/消息/artifact |
| `data/warehouse.db` | 数仓 |
| `data/custom_plugins.json` | 自定义 Python 插件 |
| `data/pipeline_outputs/` | 任务流写出文件 |

### 10.3 相关文档

- [README.md](README.md)：项目概览与快速启动。
- [DESIGN.md](DESIGN.md)：完整设计，含远程 API、知识/Schema 注入、管理 API、安全与部署。
- [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)：架构补充与事件序列。
- [docs/PIPELINE.md](docs/PIPELINE.md)：Pipeline 插件运行时、插件清单、API 与安全模型。
- [docs/SKILLS.md](docs/SKILLS.md)：Skill 目录与扩展方式。

---

## 11. 一句话总结

- **远程 API**：设置 `DEEPSEEK_API_KEY`、`DEEPSEEK_BASE_URL`、`DEEPSEEK_MODEL`，重启；参与洞察综合与 pipeline 编排，失败自动回退。
- **知识注入**：在 `knowledge/` 新增带 frontmatter 的 `.md`，重启；BM25 自动索引。
- **表列注入**：在 `server/schema.py` 的 `TABLE_META` 注册表/列/同义词，同时建物理表，重启。
- **Pipeline 扩展**：在 `pipeline/` 增加插件，或在 `data/custom_plugins.json` / `POST /api/pipeline/custom` 注册自定义插件，无需改主流程。
- **扩展**：新增 Skill/Agent/数据源/报告模板/Provider；生产再接入远程 Knowledge/Catalog/Query Gateway 与管理 API。
