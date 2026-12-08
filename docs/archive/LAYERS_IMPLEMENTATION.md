# 分层架构 Demo 实现说明（v3.0）

> **2026-12-08 起本文已被取代。** 这里描述的实现（`layered/`、`onequery/`、`compute_engine/` 及相关接口和脚本）已从工程中移除，由逻辑 DAG 引擎 `dag_engine/` 接替，当前的说法见 [../DAG_ENGINE.md](../DAG_ENGINE.md)。本文保留作为设计过程的记录，其中的运行方式、接口地址和目录不再有效。

| 项目 | 内容 |
|---|---|
| 文档版本 | v1.0 |
| 日期 | 2026-11-13 |
| 对应架构 | [DESIGN.md v3.0](../DESIGN.md) |
| 实现范围 | OneQuery 本地查询、Compute Engine Spark/本地、ChatBI 三路径调度 |
| 状态 | 可运行 Demo（简化实现） |

---

## 1. 实现概览

```text
ChatBI (app.py)
  ├─ /api/layers/health        查看 OneQuery/Engine 状态
  ├─ /api/layers/execute       提交逻辑 DAG，按 P1/P2/P3 路由
  └─ /api/layers/jobs/{id}     长任务状态
        │
        ├─ P1 → OneQuery :8771  /v1/execute（SQL + AI 算子，本地 SQLite）
        ├─ P2 → OneQuery 改写 → Engine :8772 /v1/pipeline/execute
        └─ P3 → ChatBI Local Skill（结果集，内存 pandas）
```

代码位置：

| 层 | 目录/文件 |
|---|---|
| 共享算子/管道 | `layered/` |
| OneQuery | `onequery/service.py` |
| Compute Engine | `compute_engine/service.py`、`compute_engine/runner.py` |
| ChatBI 路由 | `layered/router.py`、`app.py` 的 `/api/layers/*` |
| 启动脚本 | `scripts/start_layers.py` |
| 冒烟测试 | `scripts/smoke_layers.py` |

---

## 2. 启动

```powershell
# 方式一：一键启动 OneQuery + Engine + ChatBI
python scripts/start_layers.py --with-app
# 或
.\run.ps1 -Layers

# 方式二：分别启动
python -m onequery.service --port 8771
python -m compute_engine.service --port 8772
python app.py --port 8765
```

默认地址：

- OneQuery：`http://127.0.0.1:8771`
- Compute Engine：`http://127.0.0.1:8772`
- ChatBI：`http://127.0.0.1:8765`

可用环境变量覆盖：

| 变量 | 默认 | 说明 |
|---|---|---|
| `ONEQUERY_URL` | `http://127.0.0.1:8771` | OneQuery 地址 |
| `ENGINE_URL` | `http://127.0.0.1:8772` | Engine 地址 |
| `LAYERED_SMALL_ROWS` | `20000` | P1 行数阈值 |
| `LAYERED_RESULT_ROWS` | `5000` | P3 结果集上限 |
| `LAYERED_TIMEOUT` | `60` | 层间调用超时 |
| `SPARK_MASTER` | `local[*]` | Spark master；集群填 `spark://host:7077` 或 `yarn` |
| `SPARK_APP_NAME` | `DataInsight` | Spark 应用名 |
| `SPARK_SHUFFLE_PARTITIONS` | `8` | shuffle 分区 |
| `SPARK_BACKEND` | 自动 | `spark`（PySpark） / `submit`（spark-submit） |
| `SPARK_SUBMIT` | 自动发现 | spark-submit 路径 |
| `SPARK_PY_FILES` | 空 | `--py-files` 依赖包 |

---

## 3. OneQuery（本地实现）

### 3.1 能力

- 逻辑 DAG（source/transform/analysis/sink）→ 本地 SQL/算子执行；
- 标准 source：`logical_source`（逻辑表 + SQL）；
- 标准算子：filter/project/aggregate/window/sort/limit/union/join；
- AI 算子：anomaly_detect、trend_analyze、threshold_detect、contribution_split、forecast、quality_check、period_compare、correlation、record_extremes、proactive_scan、drilldown、factor_attribution；
- 数据量预估；
- source SQL 物理表映射 + 简单行过滤/域过滤；
- P1 job 状态。

### 3.2 接口

| 方法 | 路径 | 说明 |
|---|---|---|
| GET | `/health` | 健康与算子目录 |
| GET | `/v1/operators` | SQL/AI 算子范围 |
| POST | `/v1/estimate` | `{logical_dag}` → rows/bytes |
| POST | `/v1/execute` | `{logical_dag, security_context}` → 结果 |
| POST | `/v1/query` | `{sql}` → 本地 SQL 查询 |
| POST | `/v1/pipeline/rewrite` | `{pipeline, security_context}` → 改写的 Pipeline |
| GET | `/v1/jobs/{id}` | P1 任务状态 |

示例：

```powershell
curl.exe -s -X POST http://127.0.0.1:8771/v1/query `
  -H "Content-Type: application/json" `
  -d "{\"sql\":\"SELECT COUNT(*) AS n FROM fact_orders\"}"
```

### 3.3 物理映射

`layered/compile.py` 的 `LOGICAL_TABLE_MAP`：

| 逻辑表 | 物理表 |
|---|---|
| `retail_sales` | `fact_orders` |
| `retail_monthly` | `fact_orders` |
| `customers` | `dim_customer` |
| `products` | `dim_product` |

`security_context` 支持：

```json
{
  "row_filter": "region != '不存在'",
  "tenant_filter": "tenant_id = 't1'",
  "domain_column": "region",
  "domains": ["华东"]
}
```

> 这是演示级改写：生产需接入策略中心 + AST 改写 + Engine 二次校验。

---

## 4. Compute Engine（Spark / 本地）

### 4.1 执行方式

| 后端 | 条件 | 说明 |
|---|---|---|
| `spark` | 安装 `pyspark` | `SparkSession.builder.master(SPARK_MASTER)`；默认 `local[*]`，可连集群 |
| `local-fallback` | 未安装 `pyspark` | 同一 Pipeline 用 pandas 执行，保证 Demo 可跑 |

启动时 `/health` 会返回 `backend` 与 `spark_master`。

### 4.2 接口

| 方法 | 路径 | 说明 |
|---|---|---|
| GET | `/health` | 后端/Spark master |
| POST | `/v1/pipeline/execute` | 异步提交 Pipeline，返回 job_id |
| POST | `/v1/pipeline/execute-sync` | 同步执行（调试） |
| GET | `/v1/jobs/{id}` | 状态/结果 |
| POST | `/v1/jobs/{id}/cancel` | 取消 |

Pipeline 示例：

```json
{
  "pipeline_version": "1.0",
  "nodes": [
    {"id": "s1", "kind": "source", "type": "sql",
     "sql": "SELECT region, revenue FROM fact_orders WHERE status != 'cancelled'"},
    {"id": "op", "kind": "operator", "operator": "aggregate", "inputs": ["s1"],
     "params": {"group_by": ["region"], "metrics": [{"metric": "gmv", "as": "gmv"}]}},
    {"id": "out", "kind": "sink", "sink": {"type": "table", "mode": "preview"}, "inputs": ["op"]}
  ]
}
```

Spark 集群：

```powershell
$env:SPARK_MASTER="spark://192.168.1.10:7077"
python -m compute_engine.service --port 8772
```

无 PySpark、但已安装 Spark 客户端时，可用 `spark-submit`：

```powershell
$env:SPARK_SUBMIT="C:\spark\bin\spark-submit.cmd"
$env:SPARK_MASTER="spark://192.168.1.10:7077"
python -m compute_engine.service --port 8772
```

`spark-submit` 会运行 `compute_engine/spark_job.py`，需要时用 `SPARK_PY_FILES` 分发项目依赖。

> 当前 Spark 路径使用驱动端 SQLite 读取 → `createDataFrame`；生产应改为 Spark 原生 JDBC/Parquet/StarRocks Connector。

---

## 5. ChatBI 三路径调度

### 5.1 API

```http
POST /api/layers/execute
{
  "logical_dag": { "...": "..." },
  "security_context": {"row_filter": "region != '不存在'"},
  "result_rows": {"rs_demo": [{"region": "华东", "revenue": 100}]}
}
```

返回：

```json
{
  "job_id": "p1_xxx",
  "path": "P1",
  "status": "SUCCEEDED",
  "mode": "onequery-local",
  "row_count": 7,
  "columns": ["region", "gmv"],
  "rows": []
}
```

P2 返回 `remote_job_id`，通过 `GET /api/layers/jobs/{job_id}` 轮询；P3 直接返回本地结果。

### 5.2 路由规则（实现）

```text
1) 全部 source 为 result_source 或传入 result_rows → P3
2) OneQuery /v1/estimate：
   - rows > 0 且 < 20000 且算子 ∈ AI 范围 → P1
   - 否则 → P2
3) P2：OneQuery /v1/pipeline/rewrite → Engine /v1/pipeline/execute
```

注意：当前 `operators_in_onequery_scope` 只判断算子名称；未实现完整算子语义校验。

### 5.3 现有 ChatBI UI

现有对话/查询/洞察功能不受影响；分层 API 是新增能力。后续可将 Query Agent 的 `sql_execute` 接到 `/api/layers/execute`，实现真实业务链路切换。

---

## 6. 验证

```powershell
python scripts/smoke_layers.py
python scripts/smoke_spark_submit.py
python scripts/smoke_insight_sources.py
python scripts/smoke_logical_yaml.py
```

覆盖：

- OneQuery health/estimate/execute/raw SQL；
- Pipeline 物理表映射 + 行过滤；
- Engine 异步执行/状态；
- ChatBI P1/P2/P3 路由；
- Engine 后端（Spark 或 local-fallback）；
- `spark-submit` 命令构造、JSON 交接与结果解析（fake submit）。

当前环境结果：

```text
engine backend: local-fallback (pyspark 未安装)
P1 path / P2 path / P3 path: PASSED
spark-submit contract: PASSED（fake submit）
```

安装 PySpark 后自动切换：

```powershell
pip install pyspark==3.5.3
$env:SPARK_MASTER="local[*]"   # 或 spark://host:7077
python -m compute_engine.service --port 8772
```

---

## 7. 已知限制

1. OneQuery 仅本地 SQLite，不支持 HDFS/StarRocks/跨库；
2. 物理映射与安全改写是演示级，未接策略中心/AST；
3. P3 结果集为请求内联 `result_rows`，未接 Result Catalog 持久化；
4. P1/P2 混合结果集 + 数仓 join 未实现；
5. Engine Spark 路径驱动端用 SQLite 读取，非分布式源；生产需 Connector；
6. 任务状态在内存，进程重启丢失；
7. 无鉴权/租户隔离/审计落地；
8. `python_plugin` 仅在 Engine（P2）执行；P1 本地不执行 Python（避免超出安全边界）。
9. API/file source 为本地 Demo：API 无鉴权重试，file 路径限制在 `data/` 与临时目录。
10. `factor_attribution` 是维度贡献分解，不是因果推断；`metric_tree` 为别名。
11. 主动扫描为算子 + 脚本/Webhook，未接统一调度中心。

---

## 8. 下一步

| 优先级 | 事项 |
|---|---|
| P0 | 结果集 Result Catalog 持久化（替换内联 rows） |
| P0 | Engine Spark 原生 source（Parquet/JDBC/StarRocks） |
| P0 | 策略中心 + AST 改写 |
| P1 | ChatBI Query/Insight 接入三层路由 |
| P1 | 长任务持久化与断线恢复 |
| P2 | 算子范围语义校验、成本模型 |

---

## 9. 标准 source / analysis / sink 扩展（v1.1）

### 9.1 标准 source 插件

| 插件 | 关键参数 | 行为 |
|---|---|---|
| `sql_source` | `sql`、`table`、`datasource` | 数据库 SQL 读取；本地 Demo 走 SQLite，生产接 DTE |
| `api_source` | `url`、`method`、`headers`、`query/body`、`data_path`、`columns` | REST 读取，JSON 拍平为二维表；支持 `data/items/records/rows` 自动识别 |
| `file_source` | `path`、`format`、`data_path`、`limit` | 读取 CSV/JSON/JSONL/Parquet；用于问数/Skill 结果二次分析 |
| `result_source` | `result_id`、`version`、`selection` | 已有结果集（P3 Local Skill） |

路径安全：file source 只允许 `data/` 与系统临时目录；file sink 只写 `data/insight_results/`。

### 9.2 标准 analysis 插件

| 类别 | 算子 |
|---|---|
| 标准 SQL/transform | `filter`、`project`、`join`、`aggregate`、`window`、`union`、`sort`、`limit` |
| 标准分析 | `anomaly_detect`、`trend_analyze`、`threshold_detect`、`contribution_split`、`forecast`、`quality_check` |
| 洞察检测 | `period_compare`、`correlation`、`record_extremes`、`proactive_scan`、`drilldown` |
| 归因 | `factor_attribution`、`metric_tree`（别名） |
| Python | `python_plugin`（内联 code，经现有 `pipeline.python_plugin` 校验/超时） |

> `code_ref` 制品库尚未接入本地 Demo；当前使用内联 `code`，由 `validate_code` + 超时保护。

### 9.3 标准 file sink

```json
{
  "id": "out",
  "kind": "sink",
  "plugin": "file",
  "inputs": ["op"],
  "params": {"task_id": "ins_001", "format": "csv", "name": "insight_result"}
}
```

输出：

```json
{
  "filename": "insight_result.csv",
  "path": "data/insight_results/ins_001/insight_result.csv",
  "rows": 6,
  "schema": [{"name": "device_id", "dtype": "object"}]
}
```

同时写 `<name>.schema.json`；结果文件默认被 `.gitignore` 忽略。

### 9.4 任务规划与标准 DAG

新增 `agent/insight_planner.py`：

- 自动推断 source（result / API / file / SQL）：`layered/sources.detect_source`；
- 复杂度评分 L0–L4；
- 按原子性、单一粒度、显式依赖、覆盖性、≤5 子任务拆分；
- 生成标准逻辑 DAG：`source → analysis* → file sink`；
- 校验：子任务上限、ID 唯一、依赖存在、无环、source 必填；
- 输出 `execution_path`（P1/P2/P3）。

接口：

```text
POST /api/insight/plan    规划，不执行
POST /api/insight/run     规划 + 路由执行 + 总结
POST /api/insight/dag/validate 校验逻辑 DAG YAML v2
POST /api/insight/dag/compile  校验并编译为标准 Pipeline
POST /api/insight/results 将问数/Skill 结果保存为文件，供 file_source 二次分析
POST /api/insight/scan    主动扫描 + 可选 Webhook 推送
GET  /api/insight/catalog 数据表/算子/source 目录
GET  /api/insight/jobs/{id}
```

逻辑 DAG YAML v2：`layered/yaml_dag.py` 校验 `apiVersion/kind/spec/stages/connections/outputs`，转换为 canonical JSON 后进入现有编译链；`/api/layers/execute` 支持 `dag_yaml`。v1 JSON 继续兼容。

### 9.5 新增验证数据

`server/netops_seed.py` 首次运行自动创建：

| 表 | 行数 | 用途 |
|---|---|---|
| `device_kpi` | 8,640 | 6 设备 × 5 KPI × 24h/5min，含 SW-01 10:00–10:30 异常 |
| `alarm_events` | 62 | 告警级别/类型/状态，含 SW-01 关键告警 |

测试：

```powershell
python scripts/smoke_insight_sources.py
```

覆盖 file/API/SQL source、file sink、proactive/period/factor 算子、python_plugin、规划器拆分。

周期扫描 + 推送：

```powershell
python scripts/proactive_scan.py --once --question "巡检扫描流量异常" --sql "SELECT ..."
python scripts/proactive_scan.py --interval 300 --webhook http://127.0.0.1:9000/hook --question "..."
```

---

## 10. DSH 集成

工程根目录新增 `dsh-plugin/`（Host bundle）：

```text
dsh-plugin/
  package.json
  cordis.patch.yml
  index.js
  locale/{zh,en}.json
  icon.svg
```

安装：

```powershell
# 在 DSH 中通过 Plugin Manager 选择本地 bundle，或使用 plugin_manager install_bundle
# target: <repo>/dsh-plugin
```

已安装后的工具：

| Tool | 说明 |
|---|---|
| `datainsight_layers_health` | 检查 ChatBI/OneQuery/Engine |
| `datainsight_insight_plan` | 规划并返回 ≤5 子任务 + DAG |
| `datainsight_insight_run` | 规划 + 执行 + 总结/证据/文件 |
| `datainsight_insight_status` | 查询任务状态 |

配置：`baseUrl` 默认 `http://127.0.0.1:8765`，可用 `DATAINSIGHT_BASE_URL` 覆盖。
插件只调用 HTTP API，保留 `python app.py` 原有运行方式。

DSH 工具调用示例：

```text
使用 datainsight_insight_run 分析：
question = "巡检扫描 SW-01 的流量异常、极值和同环比变化，定位根因"
context = {sql, value_column: "value", time_column: "ts", dimension: "device_id"}
```

说明：插件工具走 ChatBI HTTP，不直接访问 SQLite；OneQuery/Engine 需先启动。
