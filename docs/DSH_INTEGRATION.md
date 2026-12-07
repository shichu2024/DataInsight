# DataInsight × DSH 集成

| 项目 | 内容 |
|---|---|
| 文档版本 | v1.0 |
| 日期 | 2026-11-18 |
| 对应架构 | [DESIGN.md v3.2](../DESIGN.md) |
| 插件包 | `dsh-plugin/` |
| 状态 | 已安装到当前 DSH profile（`@local/datainsight-chatbi@1.0.0`） |

---

## 1. 目标

把 DataInsight 作为 DSH 的 Host 插件接入，让 Harness Agent 可以直接：

1. 检查 ChatBI / OneQuery / Compute Engine 状态；
2. 规划智能见解任务（source 推断、≤5 子任务、标准 DAG）；
3. 执行并返回结果、证据、总结与文件；
4. 查询长任务状态。

原有运行方式保持不变：

```powershell
python app.py --port 8765
python -m onequery.service --port 8771
python -m compute_engine.service --port 8772
```

插件只调用 ChatBI HTTP API，不直接访问 SQLite。

---

## 2. 插件结构

```text
dsh-plugin/
  package.json          # @local/datainsight-chatbi，dsh.bundle.patch
  cordis.patch.yml      # insert datainsight-chatbi
  index.js              # apply(ctx, config) + tools
  locale/en.json        # meta.title / meta.description
  locale/zh.json
  icon.svg
```

`package.json` 关键字段：

```json
{
  "name": "@local/datainsight-chatbi",
  "type": "module",
  "dsh": { "bundle": { "patch": "./cordis.patch.yml" } }
}
```

`cordis.patch.yml`：

```yaml
- insert:
    - id: datainsight-chatbi
      name: '@local/datainsight-chatbi'
      config:
        baseUrl: 'http://127.0.0.1:8765'
```

---

## 3. 安装

在 DSH 中通过 Plugin Manager 安装本地 bundle，或调用：

```text
plugin_manager install_bundle
target: DataInsight\dsh-plugin
```

安装结果：

```text
@local/datainsight-chatbi@1.0.0
application: applied
warnings: []
```

安装后可看到 4 个工具：

| Tool | 作用 |
|---|---|
| `datainsight_layers_health` | ChatBI/OneQuery/Engine 健康 |
| `datainsight_insight_plan` | 规划，不执行 |
| `datainsight_insight_run` | 规划 + 执行 + 总结 |
| `datainsight_insight_status` | 任务状态 |

---

## 4. 配置

| 配置 | 默认 | 说明 |
|---|---|---|
| `baseUrl` | `http://127.0.0.1:8765` | ChatBI 地址 |
| `DATAINSIGHT_BASE_URL` | 同上 | 环境变量覆盖 |

插件只依赖 Node 内置 `fetch`，不引入运行时依赖。

---

## 5. 调用示例

### 5.1 规划

```text
datainsight_insight_plan(
  question="巡检扫描 SW-01 的流量异常、极值和同环比变化，定位根因",
  context={
    "sql": "SELECT ts, device_id, site, region, metric, value FROM device_kpi WHERE metric='in_bps'",
    "value_column": "value",
    "time_column": "ts",
    "dimension": "device_id"
  }
)
```

返回：

- `source.type = sql`
- `level = L3`
- `subtasks = [proactive_scan, anomaly_detect, trend_analyze, period_compare, record_extremes]`
- `dag`：source → analysis* → file sink
- `execution_path = P1`

### 5.2 执行

```text
datainsight_insight_run(
  question="分析 SW-01 今天上午流量异常的原因和影响",
  context={...}
)
```

返回：

```json
{
  "path": "P1",
  "status": "SUCCEEDED",
  "rows": [],
  "stages": {},
  "files": [{"filename": "insight_result.csv", "path": "..."}],
  "summary": {
    "headline": "L3 分析完成...",
    "findings": [],
    "evidence": [],
    "confidence": 0.85
  }
}
```

### 5.3 状态

```text
datainsight_insight_status(job_id="p2_xxx")
```

P2 异步任务提交时返回 `status=QUEUED/RUNNING` 与占位 summary；进入终态后，status 工具会返回基于真实结果生成的 summary。

---

## 6. 认证与安全

- 当前 ChatBI 无鉴权，插件按本机回环地址调用；生产需在 `baseUrl` 前接入网关/Token。
- 插件不读取本地数据库、不执行本地代码；所有执行在 ChatBI/OneQuery/Engine。
- SQL/file 路径权限由 ChatBI/OneQuery 校验；file source 限制在 `data/`。
- 工具输出包含任务结果，DSH 会话日志可能记录；敏感数据场景需配置脱敏。

---

## 7. 验证

```powershell
# 1. 服务
Invoke-RestMethod http://127.0.0.1:8765/api/layers/health

# 2. 插件工具
node scripts/dev/test_dsh_plugin.mjs

# 3. DSH 工具列表
# cordis_inspect_query -> host / Tool / listTools
```

已通过：

- 4 个工具注册；
- health/plan/run 实调用；
- run 返回 `P1 SUCCEEDED`、summary、file。

---

## 8. 已知限制

1. 插件未提供专用 UI 面板，使用 DSH 通用 tool card；
2. 无流式进度；长任务通过 job_id 轮询；
3. ChatBI 无鉴权，仅适合本机 Demo；
4. 插件调用依赖 ChatBI/OneQuery/Engine 已启动；
5. 结果文件在 `data/insight_results/`，未接对象存储。
