"""洞察任务的规划：把一句话的问题变成一份逻辑 DAG 的 DSL。

规划是确定性的，不做推理：
1. 判断数据从哪里来：数仓、接口、文件，还是已有的查询结果。
2. 从问题里找出要做哪些分析，每个分析对应 DSL 中的一个算子节点。
3. 生成 DSL。DSL 由 DAG 引擎校验和路由，规划本身不判断由谁执行。
"""
from __future__ import annotations

import datetime
import re
import time
import uuid
from dataclasses import dataclass, field
from typing import Any

MAX_STEPS = 5


@dataclass
class Step:
    """DSL 中的一个算子节点。"""
    id: str
    goal: str
    operator: str
    params: dict = field(default_factory=dict)

    def to_dict(self) -> dict:
        return {"id": self.id, "goal": self.goal, "operator": self.operator, "params": self.params}


@dataclass
class InsightTaskPlan:
    task_id: str
    question: str
    source: dict
    complexity: int
    level: str
    steps: list[Step]
    dsl: dict
    rationale: str
    validation: list[str] = field(default_factory=list)

    def to_dict(self) -> dict:
        return {
            "task_id": self.task_id,
            "question": self.question,
            "source": self.source,
            "complexity": self.complexity,
            "level": self.level,
            "steps": [step.to_dict() for step in self.steps],
            "dsl": self.dsl,
            "rationale": self.rationale,
            "validation": self.validation,
        }


# 问题中的关键词 → 分析步骤：算子、目标、复杂度
ANALYSES = (
    ("proactive_scan", r"巡检|主动|扫描|全量|全局|监控"),
    ("anomaly_detect", r"异常|波动|突增|突降|告警|抖动|偏离"),
    ("trend_analyze", r"趋势|走势|增长|下降|变化|拐点"),
    ("period_compare", r"同比|环比|时段|对比|上周|上月|昨天"),
    ("record_extremes", r"最大|最小|极值|top|前\s*\d+|最高|最低"),
    ("drilldown", r"下钻|哪个|哪些|每个|贡献|统计|汇总|分布|占比"),
    ("correlation", r"关联|相关|因子|跨源|信号"),
    ("forecast", r"预测|未来|接下来"),
)
GOALS = {
    "proactive_scan": "对指标的取值做统计，给出均值和离散程度",
    "anomaly_detect": "用均值和标准差描述指标的正常范围",
    "trend_analyze": "按时间汇总指标，观察它的变化",
    "period_compare": "按时间汇总指标，供前后两个周期对比",
    "record_extremes": "取出指标取值最高和最低的对象",
    "drilldown": "按维度汇总指标，找出占比最大的对象",
    "correlation": "对各数值列做统计，供进一步判断它们的关系",
    "forecast": "按时间汇总指标，作为外推未来走势的依据",
}


def _has(question: str, pattern: str) -> bool:
    return bool(re.search(pattern, question, re.I))


DIMENSIONS = (("region", r"地区|区域|大区"), ("channel", r"渠道"), ("category", r"品类|类别|产品类"), ("manager", r"负责人|经理"),
              ("customer_type", r"客户类型|客户群"), ("status", r"订单状态"))


def _detect_dimension(question: str, context: dict) -> str:
    """问题里点名的分组维度；没有点名时用 context.dimension，再没有就用 region。"""
    return next((column for column, pattern in DIMENSIONS if _has(question, pattern)), None) or str(context.get("dimension") or "region")


def _default_value_column(metric: str | None) -> str:
    """问数中的指标名 → 订单表中的列。"""
    return {"gmv": "revenue", "orders": "revenue", "aov": "revenue", "margin": "profit", "refund_rate": "is_refund"}.get(
        metric or "", "revenue")


def detect_source(question: str, context: dict | None = None) -> dict:
    """判断数据从哪里来，并给出数据源节点的参数。context 中的说明优先于问题中的线索。"""
    context = context or {}
    if context.get("url"):
        return {"type": "api", "params": {"url": str(context["url"]), "method": str(context.get("method") or "GET").upper()}}
    if context.get("file_path"):
        return {"type": "file", "params": {"path": str(context["file_path"])}}
    if context.get("result_id"):
        return {"type": "result", "params": {"path": str(context.get("file_path") or "dag_inputs/latest_result.json")}}
    url = re.search(r"https?://[^\s，。]+", question)
    if url:
        return {"type": "api", "params": {"url": url.group(0), "method": "GET"}}
    file_match = re.search(r"([\w./\\-]+\.(?:csv|json|jsonl|parquet))", question, re.I)
    if file_match:
        return {"type": "file", "params": {"path": file_match.group(1)}}
    if _has(question, r"刚才|上面|已有结果|这张表|选中的|结果集"):
        return {"type": "result", "params": {"path": "dag_inputs/latest_result.json"}}
    params: dict[str, Any] = {"table": str(context.get("table") or "retail_sales")}
    if context.get("filters"):
        # 引擎要求每个条件有 id，调用方没有给出时按顺序编号。
        conditions = [{**condition, "id": str(condition.get("id") or f"c{index}")} for index, condition in enumerate(context["filters"], 1)]
        params["filter"] = {"conditions": conditions}
    if context.get("time_range"):
        params["timeRange"] = {**context["time_range"], "timestamp": context.get("time_column") or "order_date"}
    elif _has(question, r"最近|近\s*\d+|这一年|今年|上月|上个月|本周|上周"):
        params["timeRange"] = {"timestamp": context.get("time_column") or "order_date", "start": _start_date(question)}
    return {"type": "sql", "params": params}


def _start_date(question: str) -> str:
    """问题里的时间范围 → 起始日期（截止日期不设，取到最新）。"""
    today = datetime.date.today()
    days = 30
    match = re.search(r"近\s*(\d+)\s*(天|日|周|个?月)?", question)
    if match:
        amount = int(match.group(1))
        unit = match.group(2) or "天"
        days = amount * {"周": 7, "月": 30, "个月": 30}.get(unit, 1)
    elif _has(question, r"这一年|今年"):
        days = 365
    elif _has(question, r"上周|本周"):
        days = 7
    return (today - datetime.timedelta(days=days)).isoformat()


def score_complexity(question: str, analyses: list[str], source_type: str) -> tuple[int, str]:
    score = len(analyses)
    if _has(question, r"为什么|根因|归因|原因"):
        score += 3
    if _has(question, r"同比|环比|对比|巡检|全局"):
        score += 2
    if source_type == "api":
        score += 1
    if score <= 2:
        return score, "L0"
    if score <= 4:
        return score, "L1"
    if score <= 7:
        return score, "L2"
    return score, "L3"


def plan_analyses(question: str) -> list[str]:
    """从问题中找出要做哪些分析，按它们在问题中出现的先后排列，最多 MAX_STEPS 个。"""
    found = [(match.start(), name) for name, pattern in ANALYSES if (match := re.search(pattern, question, re.I))]
    return [name for _, name in sorted(found)][:MAX_STEPS]


def _source_node(source: dict) -> dict:
    """数据源节点。已有的查询结果按文件读取，文件由调用方事先保存。"""
    kind = {"sql": "sql", "api": "api", "file": "file", "result": "file"}[source["type"]]
    return {"id": "src", "type": kind, "params": dict(source["params"])}


def _step_node(step_id: str, name: str, question: str, context: dict, source_type: str) -> Step:
    value_column = str(context.get("value_column") or _default_value_column(context.get("metric")))
    time_column = str(context.get("time_column") or "order_date")
    dimension = _detect_dimension(question, context)
    params: dict[str, Any]
    if name in {"trend_analyze", "period_compare", "forecast"}:
        params = {"group_by": [time_column], "aggs": {value_column: ["sum", "mean"]}}
    elif name in {"drilldown"}:
        params = {"group_by": [dimension], "aggs": {value_column: "sum"}}
    elif name == "record_extremes":
        params = {"sort_by": [{"name": value_column, "desc": True}], "limit": int(context.get("top_n") or 10)}
    elif name == "correlation" and context.get("columns"):
        params = {"columns": [str(column) for column in context["columns"]]}
    else:
        params = {"columns": [value_column]}
    operator = "summary_stats" if name in {"proactive_scan", "anomaly_detect", "correlation"} else (
        "filter_sort" if name == "record_extremes" else "groupby_agg")
    return Step(step_id, GOALS[name], operator, params)


def build_dsl(source: dict, steps: list[Step]) -> dict:
    """数据源节点放在第一个子任务里，分析节点放在第二个子任务里，最后是 sink。

    sink 的表输出取最后一个产出表的步骤；有统计步骤时，再把它的图表和结论也作为输出。
    """
    tables = [step for step in steps if step.operator != "summary_stats"]
    summary = next((step for step in steps if step.operator == "summary_stats"), None)
    inputs = [{"ref": f"${{{tables[-1].id}}}"}] if tables else []
    outputs = ["data"] if tables else []
    if summary:
        inputs += [{"ref": f"${{{summary.id}.chart}}"}, {"ref": f"${{{summary.id}.text}}"}]
        outputs += ["chart", "text"]
    if not steps:
        inputs = [{"ref": "${src}"}]
        outputs = ["data"]
    # 每个分析步骤都直接读数据源；只有“取极值”接在它前面最近的产表步骤之后，这样取的是汇总后的最高和最低，而不是明细里的某一行。
    nodes, last_table = [], "src"
    for step in steps:
        upstream = last_table if step.operator == "filter_sort" else "src"
        nodes.append({"id": step.id, "type": "python", "operator": step.operator, "inputs": [{"ref": f"${{{upstream}}}"}],
                      "params": step.params})
        if step.operator != "summary_stats":
            last_table = step.id
    return {"取数": [_source_node(source)], "分析": [*nodes, {"id": "out", "type": "sink", "outputs": outputs, "inputs": inputs}]}


def validate(plan: InsightTaskPlan) -> list[str]:
    issues = []
    if not plan.steps:
        issues.append("没有识别出要做的分析，规划只读取数据源")
    if len(plan.steps) > MAX_STEPS:
        issues.append(f"分析的步骤超过上限 {MAX_STEPS}")
    if plan.source["type"] == "result":
        issues.append("已有的查询结果需要先通过 /api/dag/inputs 保存成文件，并在 context.file_path 中给出文件的路径")
    if plan.source["type"] == "file" and not plan.source["params"].get("path"):
        issues.append("没有给出文件的路径（context.file_path）")
    return issues


def plan_insight(question: str, context: dict | None = None) -> InsightTaskPlan:
    """把问题规划成一份 DSL。DSL 是否能执行由 DAG 引擎校验，结论在 validation 中。"""
    context = context or {}
    source = detect_source(question, context)
    names = plan_analyses(question)
    complexity, level = score_complexity(question, names, source["type"])
    steps = [_step_node(f"s{index}", name, question, context, source["type"]) for index, name in enumerate(names, 1)]
    task_id = "ins_" + time.strftime("%Y%m%d_%H%M%S") + "_" + uuid.uuid4().hex[:4]
    dsl = build_dsl(source, steps)
    rationale = f"数据源={source['type']}；复杂度={complexity}（{level}）；规划了 {len(steps)} 个分析步骤，由 DAG 引擎校验并选择执行器。"
    plan = InsightTaskPlan(task_id, question, source, complexity, level, steps, dsl, rationale)
    plan.validation = validate(plan)
    return plan
