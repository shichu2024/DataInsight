# DataInsight × DSH 集成

| 项目 | 内容 |
|---|---|
| 文档版本 | v1.1 |
| 日期 | 2026-12-08 |
| 对应架构 | [DESIGN.md](../DESIGN.md)、[DAG_ENGINE.md](DAG_ENGINE.md) |
| 插件包 | `dsh-plugin/` |
| 状态 | 已安装到当前 DSH profile（`@local/datainsight-chatbi@1.0.0`） |

---

## 1. 目标

把 DataInsight 作为 DSH 的 Host 插件接入，让 Harness Agent 可以直接：

1. 读取逻辑 DAG 引擎的目录（算子、逻辑表、执行器、校验规则、示例）；
2. 把一句话的问题规划成逻辑 DAG，只规划不执行；
3. 规划并执行，返回结果、总结（结论、证据、置信度）和字符 DAG 图；
4. 直接执行一份写好的 DSL；
5. 查询一次运行的结果。

只需要启动应用：

```powershell
python app.py --port 8765
```

插件只调用应用的 `/api/dag/*` 接口，不直接访问 SQLite。接口说明见 [DAG_ENGINE.md](DAG_ENGINE.md)。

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

安装后可看到 5 个工具：

| Tool | 作用 |
|---|---|
| `datainsight_dag_catalog` | 引擎目录：算子、逻辑表、执行器、校验规则、示例 |
| `datainsight_dag_plan` | 规划，不执行；返回规划、违规项和选中的执行器 |
| `datainsight_dag_plan_run` | 规划 + 执行 + 总结 |
| `datainsight_dag_run` | 执行一份 DSL（JSON 对象），可带名称 |
| `datainsight_dag_run_status` | 一次运行的结果 |

---

## 4. 配置

| 配置 | 默认 | 说明 |
|---|---|---|
| `baseUrl` | `http://127.0.0.1:8765` | 应用地址 |
| `DATAINSIGHT_BASE_URL` | 同上 | 环境变量覆盖 |

插件只依赖 Node 内置 `fetch`，不引入运行时依赖。

---

## 5. 调用示例

### 5.1 规划

```text
datainsight_dag_plan(
  question="巡检设备指标的异常和趋势，找出最高的",
  context={
    "table": "device_kpi",
    "value_column": "value",
    "time_column": "ts",
    "dimension": "device_id",
    "filters": [{"name": "metric", "operator": "eq", "values": ["in_bps"]}]
  }
)
```

返回 `plan`（`source`、`level`、`steps`、`dsl`、`validation`）和引擎的 `check`（`ok`、`violations`、`graph`、`route`）。

### 5.2 规划并执行

```text
datainsight_dag_plan_run(
  question="按地区统计销售额并找出最高的地区",
  webhook="http://127.0.0.1:9000/hook"
)
```

返回：

```text
plan      规划结果
check     引擎的校验和路由结论
result    运行结果：run_id、status、route（engine）、outputs、error
summary   headline、findings、evidence、recommendations、confidence、execution
pushed    推送结果；没有给 webhook 时为空
```

### 5.3 执行一份 DSL

```text
datainsight_dag_run(
  name="按渠道汇总",
  dsl={
    "取数": [{"id": "sales", "type": "sql", "params": {"table": "retail_sales", "columns": ["channel", "revenue"]}}],
    "分析": [{"id": "by_channel", "type": "python", "operator": "groupby_agg", "inputs": [{"ref": "${sales}"}],
              "params": {"group_by": ["channel"], "aggs": {"revenue": "sum"}}},
             {"id": "out", "type": "sink", "outputs": ["data"], "inputs": [{"ref": "${by_channel}"}]}]
  }
)
```

### 5.4 查询运行结果

```text
datainsight_dag_run_status(run_id="run_20261208_194242_18724_2")
```

## 6. 认证与安全

- 当前 ChatBI 无鉴权，插件按本机回环地址调用；生产需在 `baseUrl` 前接入网关/Token。
- 插件不读取本地数据库、不执行本地代码；所有执行在应用和逻辑 DAG 引擎。
- file 节点只能读取应用数据目录下 `dag_inputs/`、`pipeline_inputs/`、`demo/` 中的文件，api 节点只能访问 `/api/demo/` 开头的接口，由引擎校验。
- 工具输出包含任务结果，DSH 会话日志可能记录；敏感数据场景需配置脱敏。

---

## 7. 验证

```powershell
# 1. 服务
Invoke-RestMethod http://127.0.0.1:8765/api/health
Invoke-RestMethod http://127.0.0.1:8765/api/dag/catalog

# 2. 插件工具
node scripts/dev/test_dsh_plugin.mjs

# 3. DSH 工具列表
# cordis_inspect_query -> host / Tool / listTools
```

已通过：

- 5 个工具注册；
- catalog / plan / plan_run / run / run_status 实调用；
- plan_run 返回 `succeeded`、summary、字符 DAG 图。

---

## 8. 已知限制

1. 插件未提供专用 UI 面板，使用 DSH 通用 tool card；
2. 插件工具没有流式进度；界面上的 DAG 工作台可以实时看到节点状态；
3. ChatBI 无鉴权，仅适合本机 Demo；
4. 插件调用依赖应用已启动；
5. 运行记录保存在应用的内存中（最近 50 次），输出文件在 `data/dag_outputs/`，未接对象存储。
