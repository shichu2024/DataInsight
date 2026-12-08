# Skill Catalog

All skills are registered with the `@skill` decorator in `agent/registry.py` and discovered by `agent.registry.load_all()`.

| Skill | Agent | Shared | Description |
|---|---|---|---|
| `knowledge_search` | Query / Insight | ✅ | BM25 retrieval over metric definitions, schema docs, rules and playbooks |
| `schema_search` | Query | ✅ | Semantic table/column retrieval with synonyms and join hints |
| `intent_parse` | Query / Insight | — | NL → metric, dimension, time range, filters, task type; rule + optional model review; aggregate/rows |
| `sql_generate` | Query | ✅ | LLM reasoning NL2SQL (schema + metrics + window), validated with template fallback |
| `sql_execute` | Query | ✅ | Execute with total and previous-period comparison |
| `present_result` | Query | — | KPI, chart, table narrative artifacts |
| `dag_design` | Insight | — | Plan → logical DAG (orders, daily/monthly summary, analysis operators, sink) |
| `dag_validate` | Insight | — | Engine validation and executor routing; stops the turn on violations |
| `dag_execute` | Insight | — | Engine run; pushes the DAG card with live node status and the routing card |
| `quality_check` | Insight | — | Reads the engine's `quality` conclusion: date continuity, nulls, duplicates, negative revenue |
| `anomaly_detect` | Insight | — | Reads the engine's `anomaly` conclusion: same-weekday baseline + MAD Z + IQR + level shift |
| `trend_analyze` | Insight | — | Reads the engine's `trend` conclusion: least squares, YoY, annualized trend, momentum, seasonality |
| `threshold_detect` | Insight | — | Reads the engine's `threshold` conclusion: prior 28-day rolling mean ± 2.2σ |
| `contribution_analyze` | Insight | — | Reads the engine's `contribution` conclusion: category delta between the two halves of the window |
| `forecast_analyze` | Insight | — | Reads the engine's `forecast` conclusion: trend × seasonal factor, 3-month forecast with band |
| `insight_synthesize` | Insight | — | Evidence-backed findings + recommendations (optional LLM reflection) |
| `analysis_plan` | Insight | — | Shows the adaptive plan: window, goals, operators, whether a DAG is needed |
| `report_collect` | Report | — | Collect context, KPI for requested period, structure, anomalies |
| `deck_design` | Report | — | 7-slide narrative and web preview; model-generated conclusion titles with template fallback |
| `render_pptx` | Report | — | Native editable PPTX via python-pptx |
| `deck_verify` | Report | — | Slide count, file integrity, source traceability |

## Insight analysis operators

The insight agent does not load data or compute statistics itself. `dag_design` turns the plan into a logical DAG, the `dag_engine` runs it (SQL node → daily/monthly summary → analysis operators → sink), and the operator skills only read `ctx.get("dag_outputs")` and render artifacts. The operators live in `agent/insight_operators.py` and are registered into the engine with `insight_operators.register(builtin_registry())` (`server/dag_service.py`). A new analysis therefore needs an operator registered there plus a mapping in `agent/insight_dag.py`; see [DAG_ENGINE.md](DAG_ENGINE.md).

## Pipeline plugins (legacy)

The plugin task flow below is no longer used by the insight agent; `/api/pipeline/*` still serves it. Whether to retire it is an open question.

Pipeline plugins are registered with `@plugin` in `pipeline/registry.py`, not `@skill`.
They are the executable units of the insight task flow:

| Kind | Count | Location |
|---|---|---|
| `source` | 5 | `pipeline/sources.py` |
| `operator` | 20 | `pipeline/operators.py` |
| `python` | 1 | `pipeline/python_plugin.py` |
| `custom` | 2 built-in | `pipeline/custom.py` + `data/custom_plugins.json` |
| `sink` | 5 | `pipeline/sinks.py` |

See [PIPELINE.md](PIPELINE.md) for the full catalog, parameter schemas, API and security model.

## Adding a skill

```python
from agent.registry import SkillResult, skill

@skill("cohort_analyze", "同期群分析", "按注册月份分析复购与 LTV", ("insight",))
def cohort_analyze(ctx, args):
    # use ctx.memory / ctx.get / shared warehouse
    result = {...}
    ctx.set("cohort", result)
    artifact = {"kind": "cohort", "title": "同期群分析", "data": result}
    ctx.artifact(artifact, ctx.current_agent)
    return SkillResult(summary="完成同期群分析", artifacts=[artifact])
```

Add a step to the relevant agent's `plan()`:

```python
{"id": "cohort", "title": "分析客户同期群", "skill": "cohort_analyze", "detail": "..."}
```

The frontend is spec-driven; add a renderer in `web/js/app.js::renderArtifact` for a custom `kind`.
