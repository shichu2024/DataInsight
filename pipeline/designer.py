"""Pipeline designer: natural language -> executable DAG.

Two strategies:

1. Deterministic templates derived from the parsed intent.  They always produce
   a runnable, validated pipeline and are the fallback when no model is set.
2. Model-assisted design.  When a DeepSeek key is configured the model receives
   the plugin catalog and the user intent, and returns a pipeline JSON that is
   validated before use.  Any invalid output falls back to the template.

Both strategies emit the same structure, so the executor and UI are identical.
"""
from __future__ import annotations

import json
import re
from pathlib import Path

from agent import llm
from pipeline import registry
from pipeline.engine import PipelineExecutor
from pipeline.model import Node, Pipeline
from server.logging_setup import get_logger

log = get_logger("pipeline.designer")

TEMPLATE_MONTHLY = "monthly_core"


def _python_metrics_code(value_column: str = "revenue", time_column: str = "month") -> str:
    return (
        "df = df.copy()\n"
        f"time_col = '{time_column}' if '{time_column}' in df.columns else df.columns[0]\n"
        f"value_col = '{value_column}' if '{value_column}' in df.columns else None\n"
        "if value_col is None:\n"
        "    numeric = [c for c in df.columns if str(df[c].dtype).startswith(('int', 'float'))]\n"
        "    value_col = numeric[0] if numeric else df.columns[0]\n"
        "df[value_col] = pd.to_numeric(df[value_col], errors='coerce').fillna(0)\n"
        "mean_value = float(df[value_col].mean()) or 1.0\n"
        "std_value = float(df[value_col].std() or 0.0)\n"
        "peak_idx = df[value_col].idxmax()\n"
        "trough_idx = df[value_col].idxmin()\n"
        "total = float(df[value_col].sum()) or 1.0\n"
        "top3_share = float(df[value_col].nlargest(3).sum()) / total * 100\n"
        "cv = std_value / mean_value * 100\n"
        "growth = (float(df[value_col].iloc[-1]) / float(df[value_col].iloc[0]) - 1) * 100 if float(df[value_col].iloc[0]) else 0.0\n"
        "result = pd.DataFrame([\n"
        "    {'metric': '峰值期', 'value': str(df.loc[peak_idx, time_col]), 'detail': round(float(df.loc[peak_idx, value_col]), 2)},\n"
        "    {'metric': '谷值期', 'value': str(df.loc[trough_idx, time_col]), 'detail': round(float(df.loc[trough_idx, value_col]), 2)},\n"
        "    {'metric': '首尾变化', 'value': round(growth, 1), 'detail': '百分比'},\n"
        "    {'metric': '波动系数 CV', 'value': round(cv, 1), 'detail': '标准差/均值 %'},\n"
        "    {'metric': 'Top3 集中度', 'value': round(top3_share, 1), 'detail': '百分比'},\n"
        "])\n"
        "metrics = {\n"
        "    'peak_period': str(df.loc[peak_idx, time_col]),\n"
        "    'peak_value': round(float(df.loc[peak_idx, value_col]), 2),\n"
        "    'trough_period': str(df.loc[trough_idx, time_col]),\n"
        "    'trough_value': round(float(df.loc[trough_idx, value_col]), 2),\n"
        "    'growth_pct': round(growth, 1),\n"
        "    'cv_pct': round(cv, 1),\n"
        "    'top3_share': round(top3_share, 1),\n"
        "}\n"
    )


def _daily_python_code(value_column: str = "revenue") -> str:
    return (
        "df = df.copy()\n"
        "value_col = 'revenue' if 'revenue' in df.columns else None\n"
        "if value_col is None:\n"
        "    numeric = [c for c in df.columns if str(df[c].dtype).startswith(('int', 'float'))]\n"
        "    value_col = numeric[0] if numeric else df.columns[-1]\n"
        "df[value_col] = pd.to_numeric(df[value_col], errors='coerce').fillna(0)\n"
        "time_col = 'day' if 'day' in df.columns else ('order_date' if 'order_date' in df.columns else df.columns[0])\n"
        "dt = pd.to_datetime(df[time_col].astype(str), errors='coerce')\n"
        "df['_month'] = dt.dt.strftime('%Y-%m')\n"
        "monthly = df.groupby('_month')[value_col].sum()\n"
        "peak_month = str(monthly.idxmax())\n"
        "low_month = str(monthly.idxmin())\n"
        "result = pd.DataFrame([\n"
        "    {'metric': '天数', 'value': int(len(df)), 'detail': '有效日数'},\n"
        "    {'metric': '日均 GMV', 'value': round(float(df[value_col].mean()), 2), 'detail': ''},\n"
        "    {'metric': '最高单日', 'value': round(float(df[value_col].max()), 2), 'detail': str(df.loc[df[value_col].idxmax(), time_col])},\n"
        "    {'metric': '最低单日', 'value': round(float(df[value_col].min()), 2), 'detail': str(df.loc[df[value_col].idxmin(), time_col])},\n"
        "    {'metric': '峰值月份', 'value': peak_month, 'detail': round(float(monthly.max()), 2)},\n"
        "    {'metric': '谷值月份', 'value': low_month, 'detail': round(float(monthly.min()), 2)},\n"
        "])\n"
        "metrics = {'days': int(len(df)), 'daily_avg': round(float(df[value_col].mean()), 2), 'peak_month': peak_month, 'low_month': low_month}\n"
    )


def _base_nodes(intent, operators: set[str] | None = None) -> list[Node]:
    value_column = "revenue"
    time_column = "month"
    ops = operators if operators is not None else {"anomaly", "trend"}
    nodes: list[Node] = [
        Node("src_monthly", "warehouse_sql", "读取月度经营数据", {"preset": "monthly"}),
        Node(
            "baseline",
            "rolling_stats",
            "计算滞后基线",
            {"column": value_column, "window": 6, "agg": "median", "shift": 1, "name": f"{value_column}_baseline"},
            ["src_monthly"],
        ),
        Node(
            "ma3",
            "rolling_stats",
            "平滑移动平均",
            {"column": value_column, "window": 3, "agg": "mean", "name": f"{value_column}_ma3"},
            ["src_monthly"],
        ),
        Node(
            "py_metrics",
            "python_transform",
            "生成指标摘要代码",
            {
                "code": _python_metrics_code(value_column, time_column),
                "description": "计算峰值、谷值、CV、集中度",
            },
            ["src_monthly"],
        ),
        Node(
            "sink_table",
            "table_sink",
            "指标摘要写出",
            {"title": "流水线指标摘要", "note": "由 Python 插件计算"},
            ["py_metrics"],
        ),
    ]
    if "anomaly" in ops:
        nodes.append(
            Node(
                "anomaly",
                "zscore_anomaly",
                "月度异常点检测",
                {"column": value_column, "window": 6, "threshold": 3.0, "method": "robust"},
                ["src_monthly"],
            )
        )
        nodes.append(Node("sink_anomaly", "json_sink", "异常明细导出", {"name": "monthly_anomaly", "limit": 500}, ["anomaly"]))
    if "trend" in ops:
        nodes.append(Node("trend", "trend_fit", "趋势拟合", {"column": value_column, "name": f"{value_column}_trend"}, ["src_monthly"]))
        nodes.append(
            Node(
                "sink_chart",
                "chart_sink",
                "趋势图写出",
                {"chart": "line", "x": "month", "y": f"{value_column},{value_column}_trend", "title": "月度 GMV 与趋势线"},
                ["trend"],
            )
        )
    else:
        nodes.append(
            Node(
                "sink_chart",
                "chart_sink",
                "走势图写出",
                {"chart": "line", "x": "month", "y": value_column, "title": "月度 GMV"},
                ["src_monthly"],
            )
        )
    return nodes


def _daily_nodes(value_column: str = "revenue") -> list[Node]:
    return [
        Node("src_daily", "warehouse_sql", "读取日粒度数据", {"preset": "daily"}),
        Node(
            "band",
            "threshold_band",
            "动态阈值带",
            {"column": value_column, "window": 28, "k": 2.2, "min_periods": 7},
            ["src_daily"],
        ),
        Node(
            "weekday",
            "weekday_profile",
            "自定义插件 · 星期分布",
            {"time_column": "day", "value_column": value_column},
            ["src_daily"],
        ),
        Node(
            "py_daily",
            "python_transform",
            "日粒度统计代码",
            {"code": _daily_python_code(value_column), "description": "最高/最低单日与峰值月份"},
            ["src_daily"],
        ),
        Node(
            "sink_daily",
            "chart_sink",
            "日 GMV 与阈值",
            {"chart": "line", "x": "day", "y": f"{value_column}", "title": "日 GMV（含动态阈值）"},
            ["band"],
        ),
        Node(
            "sink_weekday",
            "chart_sink",
            "星期分布图",
            {"chart": "bar", "x": "weekday_name", "y": "avg", "title": "星期分布指数"},
            ["weekday"],
        ),
        Node(
            "sink_daily_table",
            "table_sink",
            "日粒度摘要",
            {"title": "日粒度摘要"},
            ["py_daily"],
        ),
    ]


def _category_nodes() -> list[Node]:
    return [
        Node("src_category", "warehouse_sql", "读取品类结构", {"preset": "category"}),
        Node("rank", "rank_values", "品类排名与占比", {"by": "revenue"}, ["src_category"]),
        Node(
            "hhi",
            "concentration_hhi",
            "自定义插件 · 集中度",
            {"dimension": "category", "value_column": "revenue"},
            ["src_category"],
        ),
        Node(
            "sink_category",
            "chart_sink",
            "品类 GMV 排行",
            {"chart": "bar", "x": "category", "y": "revenue", "title": "品类 GMV 排行"},
            ["rank"],
        ),
        Node(
            "sink_hhi",
            "table_sink",
            "集中度结果",
            {"title": "集中度 HHI / CR3"},
            ["hhi"],
        ),
    ]


def _forecast_nodes() -> list[Node]:
    return [
        Node(
            "forecast",
            "forecast_linear",
            "未来 3 期预测",
            {"column": "revenue", "horizon": 3, "seasonal": True, "x": "month"},
            ["src_monthly"],
        ),
        Node(
            "sink_forecast",
            "chart_sink",
            "预测图写出",
            {"chart": "bar", "x": "period", "y": "forecast", "title": "未来 3 期预测"},
            ["forecast"],
        ),
    ]


def _contribution_nodes() -> list[Node]:
    return [
        Node(
            "contribution",
            "contribution_split",
            "贡献度拆解",
            {"dim": "category", "value": "revenue", "split": 0.5},
            ["src_category"],
        ),
        Node(
            "sink_contribution",
            "chart_sink",
            "贡献度图",
            {"chart": "bar", "x": "category", "y": "delta", "title": "品类增量贡献"},
            ["contribution"],
        ),
    ]


def _wants(question: str, pattern: str) -> bool:
    return bool(re.search(pattern, question, re.I))


def design_with_template(intent, question: str, plan: dict | None = None) -> tuple[Pipeline, dict]:
    text = question or ""
    dimension = getattr(intent, "dimension", None)
    intent_type = getattr(intent, "intent_type", "trend")
    operators = set((plan or {}).get("operators") or []) if plan else None
    nodes = _base_nodes(intent, operators)
    notes = ["月度基线"]

    wants_category = (
        "contribution" in operators
        if operators is not None
        else dimension in {"category", "region", "channel", "segment", "product_name"}
        or intent_type in {"breakdown", "ranking", "comparison"}
        or _wants(text, r"品类|结构|贡献|集中|排名|占比")
    )
    wants_daily = (
        "threshold" in operators if operators is not None
        else _wants(text, r"异常|阈值|波动|日|每日|daily|检测")
    )
    wants_forecast = (
        "forecast" in operators if operators is not None
        else _wants(text, r"预测|未来|forecast|走势") or intent_type == "diagnosis"
    )
    wants_contribution = (
        "contribution" in operators if operators is not None
        else _wants(text, r"贡献|归因|结构变化|拆解")
    )

    if wants_category:
        nodes.extend(_category_nodes())
        notes.append("品类结构")
    if wants_daily:
        nodes.extend(_daily_nodes())
        notes.append("日粒度阈值")
    if wants_contribution and wants_category:
        nodes.extend(_contribution_nodes())
        notes.append("贡献度")
    if wants_forecast:
        nodes.extend(_forecast_nodes())
        notes.append("预测")

    if _wants(text, r"python|代码|脚本|自定义|插件"):
        nodes.append(
            Node(
                "py_custom",
                "python_transform",
                "自定义 Python 分析",
                {
                    "code": (
                        "df = df.copy()\n"
                        "value_col = 'revenue' if 'revenue' in df.columns else df.columns[-1]\n"
                        "df[value_col] = pd.to_numeric(df[value_col], errors='coerce').fillna(0)\n"
                        "df['above_mean'] = df[value_col] > df[value_col].mean()\n"
                        "df['cum_share'] = (df[value_col].cumsum() / (float(df[value_col].sum()) or 1) * 100).round(1)\n"
                        "result = df.tail(6)\n"
                        "metrics = {'rows': int(len(df)), 'above_mean': int(df['above_mean'].sum())}\n"
                    ),
                    "description": "累计占比与均值对比",
                },
                ["src_monthly"],
            )
        )
        notes.append("自定义代码")
        nodes.append(Node("sink_py_custom", "table_sink", "代码结果", {"title": "Python 自定义分析"}, ["py_custom"]))

    pipeline = Pipeline(
        name="insight_pipeline",
        description="洞察任务流：" + " + ".join(notes),
        nodes=nodes,
        meta={"strategy": "template", "notes": notes},
    )
    return pipeline, {"strategy": "template", "notes": notes, "reason": "按意图与关键词组合标准模板"}


DESIGN_SYSTEM = """You design a data analysis pipeline as JSON. Output ONLY JSON, no markdown.

Schema:
{
  "name": "short_snake_case",
  "description": "中文一句话",
  "nodes": [
    {"id": "snake_case_unique", "plugin": "<plugin name>", "title": "中文标题",
     "params": {...}, "inputs": ["upstream_node_id", ...]}
  ]
}

Rules:
- Every node.plugin MUST be one of the catalog names.
- Every param MUST exist in that plugin's param list; use the declared types.
- Source nodes have inputs: [].
- Every non-source node must list its upstream node ids in inputs.
- Include at least one sink node (kind sink).
- 6 to 12 nodes. Prefer a source -> operator -> python -> sink flow.
- Do not invent columns; sources produce exactly:
  * warehouse_sql preset=monthly -> month, revenue, orders, profit, refund_rate
  * warehouse_sql preset=daily -> day, revenue, orders
  * warehouse_sql preset=category -> category, revenue, profit, orders
  * warehouse_sql preset=region -> region, revenue, orders
  * warehouse_sql preset=channel -> channel, revenue, refund_rate, orders
  * warehouse_sql preset=segment -> segment, revenue, orders
  * warehouse_sql preset=product -> product_name, category, revenue, units
- groupby_agg.by MUST be a column that the upstream node outputs; rolling_stats.column MUST exist upstream.
- Attach rolling_stats / zscore_anomaly / trend_fit / threshold_band / weekday_profile directly to a warehouse_sql source
  (or to another feature node), never after python_transform or groupby_agg.
- Minimal valid example:
  {"name":"gmv_trend","description":"月度 GMV 趋势",
   "nodes":[
     {"id":"src","plugin":"warehouse_sql","title":"读取月度","params":{"preset":"monthly"},"inputs":[]},
     {"id":"trend","plugin":"trend_fit","title":"趋势拟合","params":{"column":"revenue","name":"revenue_trend"},"inputs":["src"]},
     {"id":"chart","plugin":"chart_sink","title":"趋势图","params":{"chart":"line","x":"month","y":"revenue,revenue_trend","title":"月度 GMV 趋势"},"inputs":["trend"]},
     {"id":"table","plugin":"table_sink","title":"明细","params":{"title":"月度趋势"},"inputs":["trend"]}
   ]}
"""


class _PreflightContext:
    """Read-only view of the agent context used for pipeline preflight."""

    def __init__(self, base):
        self.base = base
        self.memory: dict = {}

    def get(self, key, default=None):
        return self.base.get(key, default)

    def set(self, key, value):
        return None

    def pause(self, *args, **kwargs):
        return None

    def event(self, *args, **kwargs):
        return None

    def artifact(self, *args, **kwargs):
        return None


def _preflight(pipeline: Pipeline, ctx) -> bool:
    """Execute the generated pipeline once and reject it if any node fails.

    Sink files created during the preflight are removed so the real run owns
    the final artifacts.
    """
    if ctx is None:
        return True
    try:
        result = PipelineExecutor(pipeline, _PreflightContext(ctx), animate=False).run()
    except Exception as exc:  # noqa: BLE001 - fall back to the template
        log.warning("pipeline preflight failed: %s", str(exc)[:200])
        return False
    for item in result.get("files") or []:
        path = item.get("path")
        if path:
            try:
                Path(path).unlink(missing_ok=True)
            except OSError:
                pass
    counts = result.get("counts") or {}
    ok = bool(result.get("ok")) and counts.get("sink", 0) > 0 and counts.get("error", 0) == 0
    if not ok:
        errors = [f"{n['id']}: {n.get('error')}" for n in result.get("nodes") or [] if n.get("error")]
        log.warning("pipeline preflight rejected: %s", "; ".join(errors)[:300])
    return ok


BLUEPRINT_SYSTEM = """你是数据流水线编排器。根据用户问题、意图与分析计划，选择本次任务流需要启用的分支。
只输出 JSON：
{
  "name": "snake_case",
  "description": "中文一句话",
  "branches": ["monthly", "daily", "category", "contribution", "forecast"],
  "rationale": "中文说明为什么启用这些分支"
}

规则：
1. branches 只能从输入 allowed_branches 中选择；monthly 必须包含。
2. 只选择与问题相关的分支；计划已选算子之外的分支不要添加。
3. 不确定时少选，不要为了“完整”而堆分支。
4. 只返回 JSON，不要 Markdown。"""


def _slug(value: str, fallback: str = "insight_pipeline") -> str:
    text = re.sub(r"[^a-z0-9_]+", "_", (value or "").lower()).strip("_")
    return text[:40] or fallback


def design_with_llm(
    intent, question: str, plan: dict | None = None, ctx=None
) -> tuple[Pipeline, dict] | None:
    """LLM chooses pipeline branches; deterministic builders emit the DAG.

    Full-JSON generation is intentionally not the default: free-form graphs are
    easy to make structurally valid but semantically wrong (missing columns,
    operators after reshaping). The model still drives the composition, while
    the node builders keep the graph executable.
    """
    status = llm.status()
    if not status.get("available"):
        return None
    operators = set((plan or {}).get("operators") or [])
    allowed = {
        "monthly": True,
        "daily": "threshold" in operators,
        "category": "contribution" in operators,
        "contribution": "contribution" in operators,
        "forecast": "forecast" in operators,
    }
    user = json.dumps(
        {
            "question": question,
            "intent": intent.to_dict() if hasattr(intent, "to_dict") else dict(intent or {}),
            "plan": plan or {},
            "allowed_branches": [name for name, ok in allowed.items() if ok],
        },
        ensure_ascii=False,
        default=str,
    )[:6000]
    payload = llm.json_chat(BLUEPRINT_SYSTEM, user, fallback={}, max_tokens=2400)
    if not payload or not isinstance(payload.get("branches"), list):
        log.warning("llm pipeline blueprint rejected: %s", str(payload)[:200])
        return None
    branches = []
    for branch in payload.get("branches") or []:
        name = str(branch).strip().lower()
        if name in allowed and allowed[name] and name not in branches:
            branches.append(name)
    if "monthly" not in branches:
        branches.insert(0, "monthly")
    if "contribution" in branches and "category" not in branches:
        # contribution splits the category frame.
        branches.append("category")

    nodes = _base_nodes(intent, operators)
    notes = ["月度基线"]
    if "daily" in branches:
        nodes += _daily_nodes()
        notes.append("日粒度阈值")
    if "category" in branches:
        nodes += _category_nodes()
        notes.append("品类结构")
    if "contribution" in branches:
        nodes += _contribution_nodes()
        notes.append("贡献度")
    if "forecast" in branches:
        nodes += _forecast_nodes()
        notes.append("预测")

    pipeline = Pipeline(
        name=_slug(str(payload.get("name") or ""), "insight_pipeline"),
        description=str(payload.get("description") or "模型编排的洞察任务流"),
        nodes=nodes,
    )
    validation = pipeline.validate(registry.specs())
    if not validation["ok"]:
        log.warning("llm pipeline blueprint invalid: %s", "; ".join(str(x) for x in (validation.get("issues") or []))[:300])
        return None
    pipeline.meta["strategy"] = "llm"
    pipeline.meta["llm_model"] = status.get("model")
    pipeline.meta["branches"] = branches
    return pipeline, {
        "strategy": "llm",
        "notes": notes,
        "reason": str(payload.get("rationale") or "模型选择任务流分支")[:300],
    }


def design(
    intent,
    question: str,
    prefer_llm: bool = True,
    plan: dict | None = None,
    ctx=None,
) -> tuple[Pipeline, dict]:
    rejected = False
    if prefer_llm:
        try:
            generated = design_with_llm(intent, question, plan, ctx)
            if generated is not None:
                return generated
            rejected = True
        except Exception as exc:  # noqa: BLE001 - fall back to the template
            log.warning("pipeline llm design failed: %s", str(exc)[:200])
            rejected = True
    pipeline, meta = design_with_template(intent, question, plan)
    if rejected:
        meta = {**meta, "reason": "模型任务流未通过校验或试运行，已回退模板"}
    return pipeline, meta


def summarize(pipeline: Pipeline) -> dict:
    validation = pipeline.validate(registry.specs())
    return {
        "name": pipeline.name,
        "description": pipeline.description,
        "node_count": validation["node_count"],
        "strategy": pipeline.meta.get("strategy", "template"),
        "valid": validation["ok"],
        "issues": validation["issues"],
        "warnings": validation["warnings"],
        "kinds": _kind_counts(pipeline),
    }


def _kind_counts(pipeline: Pipeline) -> dict:
    specs = registry.specs()
    counts: dict[str, int] = {}
    for node in pipeline.normalized().enabled_nodes():
        item = specs.get(node.plugin)
        kind = item.kind if item else "unknown"
        counts[kind] = counts.get(kind, 0) + 1
    return counts
