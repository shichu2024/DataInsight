"""Adaptive analysis planning.

The insight agent no longer runs a fixed list of steps.  It first plans:

* which operators are actually needed for this question,
* which time window to analyse (the user's window always wins),
* whether a plugin pipeline should be generated.

Planning prefers the model when a route is available (``llm.plan_analysis``) and
falls back to a deterministic, intent-driven heuristic.  The resulting plan is
shown to the user as an ``analysis_plan`` artifact and drives the step list.
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import date

from agent import llm
from agent.intent_resolver import resolve_intent
from agent.nlu import Intent, has_explicit_time, latest_bounds
from server import warehouse
from server.logging_setup import get_logger
from server.schema import TABLE_META

log = get_logger("planning")

ALLOWED_OPERATORS = ["quality", "anomaly", "trend", "threshold", "contribution", "forecast"]

OPERATOR_STEP = {
    "quality": {"id": "quality", "title": "执行数据质量检查", "skill": "quality_check",
                "detail": "缺失、重复、负值与空结果", "icon": "shield"},
    "anomaly": {"id": "anomaly", "title": "检测异常事件", "skill": "anomaly_detect",
                "detail": "同星期基线 + 稳健 Z + 水平偏移", "icon": "alert"},
    "trend": {"id": "trend", "title": "分析增长趋势", "skill": "trend_analyze",
              "detail": "线性拟合、同比、年化与动量", "icon": "trend"},
    "threshold": {"id": "threshold", "title": "运行动态阈值检测", "skill": "threshold_detect",
                  "detail": "前 28 天滚动均值 ± 2.2σ", "icon": "activity"},
    "contribution": {"id": "contribution", "title": "定位结构贡献", "skill": "contribution_analyze",
                     "detail": "窗口前后半段增量拆解", "icon": "split"},
    "forecast": {"id": "forecast", "title": "预测未来走势", "skill": "forecast_analyze",
                 "detail": "趋势 × 季节因子，输出区间", "icon": "forward"},
}

@dataclass
class AnalysisPlan:
    start: str
    end: str
    label: str
    goals: list[str] = field(default_factory=list)
    operators: list[str] = field(default_factory=list)
    pipeline: bool = True
    dimensions: list[str] = field(default_factory=list)
    rationale: str = ""
    source: str = "heuristic"
    explicit_time: bool = False
    model_note: str = ""

    def to_dict(self) -> dict:
        return {
            "start": self.start,
            "end": self.end,
            "label": self.label,
            "goals": self.goals,
            "operators": self.operators,
            "pipeline": self.pipeline,
            "dimensions": self.dimensions,
            "rationale": self.rationale,
            "source": self.source,
            "explicit_time": self.explicit_time,
            "model_note": self.model_note,
        }


def data_profile() -> dict:
    try:
        date_min, date_max = warehouse.order_date_range()
    except Exception:  # noqa: BLE001
        date_min, date_max = "", ""
    tables = []
    for name, meta in TABLE_META.items():
        tables.append(
            {
                "name": name,
                "label": meta["label"],
                "rows": meta["row_estimate"],
                "columns": list(meta["columns"].keys())[:18],
            }
        )
    _, latest_day = latest_bounds()
    return {
        "date_min": date_min,
        "date_max": date_max or latest_day,
        "tables": tables,
        "metrics": ["GMV", "订单量", "客单价", "退款率", "利润率", "利润", "客户数", "销量"],
        "dimensions": ["月份", "品类", "大区", "渠道", "商品", "新老客", "客户分层"],
        "notes": "负收入不存在；取消订单已排除；退款订单计入 GMV 但单独统计退款率。",
    }


def _apply_scope(intent: Intent, start: str, end: str, label: str = "") -> Intent:
    try:
        start_date = date.fromisoformat(start)
        end_date = date.fromisoformat(end)
    except ValueError:
        return intent
    if start_date > end_date:
        start, end = end, start
        start_date, end_date = date.fromisoformat(start), date.fromisoformat(end)
    intent.date_start = start
    intent.date_end = end
    if label:
        intent.date_label = label
    else:
        months = (end_date.year - start_date.year) * 12 + end_date.month - start_date.month + 1
        intent.date_label = f"{start} → {end}" if months > 12 else f"近 {months} 个月"
    return intent


def _heuristic(intent: Intent, question: str) -> AnalysisPlan:
    text = question or ""
    ops: list[str] = []
    if intent.query_type == "rows":
        return AnalysisPlan(
            start=intent.date_start,
            end=intent.date_end,
            label=intent.date_label,
            goals=[f"返回 {intent.top_n} 条{intent.entity or '订单'}明细"],
            operators=[],
            pipeline=False,
            dimensions=[],
            rationale="明细/列表问题，直接查询原始记录，不做聚合分析。",
            source="heuristic",
            explicit_time=has_explicit_time(text),
        )

    wants_anomaly = intent.intent_type == "diagnosis" or bool(
        re.search(r"异常|波动|下滑|下降|为什么|原因|掉|崩|缺口", text)
    )
    wants_trend = intent.intent_type in {"trend", "comparison", "diagnosis"} or bool(
        re.search(r"趋势|走势|增长|同比|环比|变化", text)
    )
    wants_contribution = bool(
        re.search(r"贡献|结构|拆解|归因|谁在|哪些品类|品类结构|区域结构", text)
    ) or (intent.dimension in {"category", "region", "channel", "product_name", "segment"} and intent.intent_type != "kpi")
    wants_forecast = bool(re.search(r"预测|未来|接下来|下个?月|forecast", text))
    simple_lookup = intent.intent_type in {"kpi"} and not re.search(r"分析|异常|趋势|贡献|预测", text)

    if simple_lookup:
        ops = []
    else:
        if wants_anomaly:
            ops.extend(["anomaly", "threshold"])
        if wants_trend:
            ops.append("trend")
        if wants_contribution:
            ops.append("contribution")
        if wants_forecast:
            ops.append("forecast")
        if not ops:
            ops = ["trend"] if intent.dimension == "order_month" else ["contribution"]
        ops = ["quality"] + [op for op in ops if op in ALLOWED_OPERATORS and op != "quality"]

    goals = []
    window_text = intent.date_label or f"{intent.date_start} → {intent.date_end}"
    if "anomaly" in ops:
        goals.append(f"判断 {window_text} 是否存在异常波动及其业务原因")
    if "trend" in ops:
        goals.append(f"量化 {window_text} 的增长趋势与增速变化")
    if "contribution" in ops:
        goals.append("拆解结构变化，找出主要增长来源与拖累项")
    if "forecast" in ops:
        goals.append("给出未来 3 个月的走势区间")
    if not goals:
        goals.append(f"回答 {window_text} 的经营表现")

    dimensions = [intent.dimension] if intent.dimension else []
    pipeline = bool(ops) and not re.search(r"只看数|仅查询|不用分析|只要数据", text)
    return AnalysisPlan(
        start=intent.date_start,
        end=intent.date_end,
        label=intent.date_label,
        goals=goals[:4],
        operators=ops,
        pipeline=pipeline,
        dimensions=dimensions,
        rationale="按问题中的时间、维度与意图关键词选择算子；取数类问题不强行分析。",
        source="heuristic",
        explicit_time=has_explicit_time(text),
    )


def _from_model(intent: Intent, question: str, payload: dict) -> AnalysisPlan | None:
    if not payload or not isinstance(payload, dict):
        return None
    scope = payload.get("scope") or {}
    start = str(scope.get("start") or "").strip()
    end = str(scope.get("end") or "").strip()
    try:
        date.fromisoformat(start)
        date.fromisoformat(end)
    except ValueError:
        start, end = intent.date_start, intent.date_end
    operators = [str(op) for op in (payload.get("operators") or []) if str(op) in ALLOWED_OPERATORS]
    # de-duplicate, keep order
    operators = list(dict.fromkeys(operators))
    if "quality" not in operators:
        operators = ["quality"] + operators
    goals = [str(g)[:200] for g in (payload.get("goals") or []) if str(g).strip()][:4]
    dimensions = [str(d) for d in (payload.get("dimensions") or []) if str(d).strip()][:4]
    pipeline = bool(payload.get("pipeline", True))
    label = str(scope.get("label") or "").strip()
    return AnalysisPlan(
        start=start,
        end=end,
        label=label,
        goals=goals or [f"回答：{question[:60]}"],
        operators=operators,
        pipeline=pipeline,
        dimensions=dimensions,
        rationale=str(payload.get("rationale") or "")[:400],
        source="llm",
        explicit_time=has_explicit_time(question),
        model_note=f"{llm.status().get('provider', '')}/{llm.status().get('model', '')}",
    )


def build_plan(ctx) -> tuple[AnalysisPlan, Intent]:
    question = ctx.analysis_query or ctx.query
    intent: Intent = ctx.get("intent") or resolve_intent(question)
    explicit = has_explicit_time(question or "")
    profile = data_profile()

    plan: AnalysisPlan | None = None
    if llm.available():
        try:
            payload = llm.plan_analysis(intent, question, profile)
            plan = _from_model(intent, question, payload)
        except Exception as exc:  # noqa: BLE001 - fall back to heuristics
            log.warning("plan model failed: %s", str(exc)[:200])
            plan = None

    if plan is None:
        plan = _heuristic(intent, question)

    # Detail/list questions never run aggregate operators or pipelines.
    if intent.query_type == "rows":
        plan.operators = []
        plan.pipeline = False
        plan.goals = [f"返回 {intent.top_n} 条{intent.entity or '订单'}明细"]

    # A bare quality check is not an analysis; for pure lookups keep the flow
    # short (intent → knowledge → plan → answer).
    if plan.operators == ["quality"] and not re.search(r"质量|缺失|重复|空值|校验", question):
        plan.operators = []
    if not plan.operators:
        plan.pipeline = False

    # User's explicit window always wins over model scope.
    if explicit:
        plan.start, plan.end, plan.label = intent.date_start, intent.date_end, intent.date_label

    # Clamp to the real data range.
    _, latest_day = latest_bounds()
    min_day = profile.get("date_min") or "2024-11-01"
    max_day = profile.get("date_max") or latest_day
    if plan.start < min_day:
        plan.start = min_day
    if plan.end > max_day:
        plan.end = max_day

    intent = _apply_scope(intent, plan.start, plan.end, plan.label)
    plan.start, plan.end, plan.label = intent.date_start, intent.date_end, intent.date_label
    ctx.set("intent", intent)
    log.info(
        "plan source=%s window=%s..%s operators=%s pipeline=%s explicit=%s",
        plan.source,
        plan.start,
        plan.end,
        ",".join(plan.operators) or "-",
        plan.pipeline,
        explicit,
    )
    return plan, intent


def steps_for(plan: AnalysisPlan) -> list[dict]:
    """Build the insight step list from the plan (no fixed flow)."""
    steps: list[dict] = [
        {
            "id": "intent",
            "title": "识别真实意图与时间窗口",
            "skill": "intent_parse",
            "detail": "指标、维度、时间范围与过滤条件",
            "icon": "target",
        },
        {
            "id": "knowledge",
            "title": "检索分析方法论",
            "skill": "knowledge_search",
            "detail": "阈值、事件日历与分析 playbook",
            "icon": "book",
        },
        {
            "id": "plan",
            "title": "制定分析计划",
            "skill": "analysis_plan",
            "detail": "根据意图与真实数据决定算子、窗口与任务流",
            "icon": "brain",
        },
    ]
    if plan.operators:
        steps.extend(
            [
                {
                    "id": "scale",
                    "title": "探测数据规模并路由",
                    "skill": "scale_probe",
                    "detail": "按真实扫描量选择本地引擎或 Mock Spark",
                    "icon": "routes",
                },
                {
                    "id": "load",
                    "title": "读取真实数据",
                    "skill": "load_analysis_data",
                    "detail": "只读取用户窗口，短窗口自动回看基线",
                    "icon": "download",
                },
            ]
        )
    for operator in plan.operators:
        if operator in OPERATOR_STEP:
            steps.append(dict(OPERATOR_STEP[operator]))
    if plan.pipeline:
        steps.extend(
            [
                {
                    "id": "pipeline_design",
                    "title": "生成 Pipeline 任务流",
                    "skill": "pipeline_design",
                    "detail": "按计划编排读取、算子、Python 与写出插件",
                    "icon": "split",
                },
                {
                    "id": "pipeline_validate",
                    "title": "校验任务流",
                    "skill": "pipeline_validate",
                    "detail": "插件、参数、DAG 与写出节点",
                    "icon": "check",
                },
                {
                    "id": "pipeline_execute",
                    "title": "执行 Pipeline",
                    "skill": "pipeline_execute",
                    "detail": "拓扑执行并记录逐节点指标",
                    "icon": "play",
                },
                {
                    "id": "pipeline_sink",
                    "title": "查看写出结果",
                    "skill": "pipeline_sink_view",
                    "detail": "表格、图表、文件与报告数据源",
                    "icon": "archive",
                },
            ]
        )
    steps.append(
        {
            "id": "synthesize",
            "title": "综合经营洞察",
            "skill": "insight_synthesize",
            "detail": "基于本次计划与真实结果生成结论",
            "icon": "sparkles",
        }
    )
    return steps
