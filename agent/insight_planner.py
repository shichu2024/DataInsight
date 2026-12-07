"""Standard insight task planning and decomposition.

The planner converts a natural-language goal into a bounded, static plan:

* infer the read source (result / API / file / SQL)
* score complexity and split into <= 5 atomic subtasks
* build a standard logical DAG (source -> analysis -> file sink)
* expose execution path and validation

The rules follow docs/TASK_PLANNING.md: atomicity, single grain, explicit
dependencies, coverage, budget and static-only task flow.
"""
from __future__ import annotations

import re
import time
import uuid
from dataclasses import dataclass, field
from typing import Any

from agent.nlu import Intent, parse_intent
from layered.sources import detect_source

MAX_SUBTASKS = 5


@dataclass
class Subtask:
    id: str
    goal: str
    operator: str
    depends_on: list[str] = field(default_factory=list)
    params: dict = field(default_factory=dict)

    def to_dict(self) -> dict:
        return {
            "id": self.id,
            "goal": self.goal,
            "operator": self.operator,
            "depends_on": self.depends_on,
            "params": self.params,
        }


@dataclass
class InsightTaskPlan:
    task_id: str
    question: str
    source: dict
    complexity: int
    level: str
    subtasks: list[Subtask]
    dag: dict
    execution_path: str
    rationale: str
    validation: list[str] = field(default_factory=list)
    model_note: str = ""

    def to_dict(self) -> dict:
        return {
            "task_id": self.task_id,
            "question": self.question,
            "source": self.source,
            "complexity": self.complexity,
            "level": self.level,
            "subtasks": [s.to_dict() for s in self.subtasks],
            "dag": self.dag,
            "execution_path": self.execution_path,
            "rationale": self.rationale,
            "validation": self.validation,
            "model_note": self.model_note,
        }


def _has(question: str, pattern: str) -> bool:
    return bool(re.search(pattern, question, re.I))


def score_complexity(question: str, intent: Intent, source: dict) -> tuple[int, str]:
    score = 0
    operators = _candidate_operators(question, intent)
    score += len(operators)
    if len(intent.filters) >= 2:
        score += 2
    if intent.dimension and intent.dimension not in {"order_month", "year"}:
        score += 2
    if _has(question, r"根因|为什么|归因|原因|定位"):
        score += 4
    if _has(question, r"同比|环比|对比|时段|巡检|全局"):
        score += 2
    if _has(question, r"关联|相关|因子|跨源|指标树"):
        score += 3
    if source["type"] in {"api", "file"}:
        score += 1
    if source["type"] == "result":
        score -= 1
    score = max(0, score)
    if score <= 3:
        return score, "L0"
    if score <= 7:
        return score, "L1"
    if score <= 12:
        return score, "L2"
    if score <= 18:
        return score, "L3"
    return score, "L4"


def _candidate_operators(question: str, intent: Intent) -> list[str]:
    ops: list[str] = []
    if _has(question, r"巡检|主动|扫描|全量|全局|监控"):
        ops.append("proactive_scan")
    if _has(question, r"异常|波动|突增|突降|告警|抖动|偏离"):
        ops.append("anomaly_detect")
    if _has(question, r"趋势|走势|增长|下降|变化|拐点"):
        ops.append("trend_analyze")
    if _has(question, r"同比|环比|时段|对比|上周|上月|昨天"):
        ops.append("period_compare")
    if _has(question, r"为什么|根因|原因|归因|定位|下钻|贡献|哪个设备|哪些设备|哪个品类"):
        ops.extend(["drilldown", "factor_attribution"])
    if _has(question, r"关联|相关|因子|跨源|信号"):
        ops.append("correlation")
    if _has(question, r"最大|最小|极值|top|前\s*\d+|最高|最低"):
        ops.append("record_extremes")
    if _has(question, r"预测|未来|接下来|走势预判"):
        ops.append("forecast")
    # Deduplicate while preserving order.
    return list(dict.fromkeys(ops))


def decompose(question: str, source: dict, intent: Intent, context: dict | None = None) -> list[Subtask]:
    context = context or {}
    operators = _candidate_operators(question, intent)
    if not operators:
        operators = ["trend_analyze"] if source["type"] == "sql" else ["period_compare"]

    # Root-cause tasks need a stable evidence chain.
    if "drilldown" in operators and "anomaly_detect" in operators:
        operators = [op for op in operators if op not in {"drilldown", "factor_attribution"}]
        operators.extend(["drilldown", "factor_attribution"])

    operators = operators[:MAX_SUBTASKS]
    subtasks: list[Subtask] = []
    anomaly_id = None
    for index, operator in enumerate(operators, start=1):
        subtask_id = f"s{index}"
        depends: list[str] = []
        if operator in {"drilldown", "factor_attribution"} and anomaly_id:
            depends = [anomaly_id]
        if operator in {"trend_analyze", "period_compare"} and anomaly_id:
            depends = [anomaly_id]
        goal = {
            "proactive_scan": "主动扫描异常指标与记录级极值",
            "anomaly_detect": "检测异常点/水平偏移并给出偏离程度",
            "trend_analyze": "分析趋势方向、斜率与增速变化",
            "period_compare": "对比当前与上一等长周期，计算变化",
            "drilldown": "按维度/层级下钻定位主要贡献对象",
            "factor_attribution": "拆解维度贡献，形成根因候选",
            "correlation": "计算指标间相关性，识别跨源信号",
            "record_extremes": "提取记录级 top/bottom 极值",
            "forecast": "预测未来走势并给出区间",
        }.get(operator, operator)
        params = _operator_params(operator, intent, source, context)
        subtasks.append(Subtask(subtask_id, goal, operator, depends, params))
        if operator == "anomaly_detect":
            anomaly_id = subtask_id
    return subtasks


def _metric_column(metric: str) -> str:
    return {
        "revenue": "revenue",
        "gmv": "revenue",
        "profit": "profit",
        "quantity": "quantity",
        "refund_rate": "is_refund",
        "orders": "revenue",
        "aov": "revenue",
        "margin": "profit",
    }.get(metric, "value")


def _operator_params(operator: str, intent: Intent, source: dict, context: dict) -> dict:
    if context.get("time_column"):
        time_column = str(context["time_column"])
    elif source["type"] == "sql":
        time_column = "order_date"
    else:
        time_column = "ts"
    if context.get("value_column"):
        value_column = str(context["value_column"])
    elif source["type"] == "sql":
        value_column = _metric_column(intent.metric)
    else:
        value_column = "value"
    dimension = str(context.get("dimension") or intent.dimension or "device_id")
    base = {"time_column": time_column, "value_column": value_column, "dimension": dimension}
    if operator == "anomaly_detect":
        return {**base, "window": int(context.get("window") or 7), "threshold": float(context.get("threshold") or 3.5)}
    if operator == "trend_analyze":
        return base
    if operator == "period_compare":
        return {**base, "period_days": int(context.get("period_days") or 7)}
    if operator == "drilldown":
        return {**base, "top_n": int(context.get("top_n") or 10)}
    if operator == "factor_attribution":
        return base
    if operator == "correlation":
        columns = context.get("columns") or []
        return {"columns": columns} if columns else {}
    if operator == "record_extremes":
        return {**base, "n": int(context.get("top_n") or 10), "mode": str(context.get("mode") or "top")}
    if operator == "proactive_scan":
        return {**base, "window": int(context.get("window") or 7), "threshold": float(context.get("threshold") or 3.0)}
    if operator == "forecast":
        return {**base, "horizon": int(context.get("horizon") or 3)}
    return {}


def build_dag(source: dict, subtasks: list[Subtask], task_id: str) -> dict:
    nodes: list[dict] = []
    source_id = "src"
    nodes.append(
        {
            "id": source_id,
            "kind": "source",
            "plugin": source["plugin"],
            "version": "1.0",
            "params": source["params"],
        }
    )
    for subtask in subtasks:
        nodes.append(
            {
                "id": subtask.id,
                "kind": "analysis",
                "plugin": subtask.operator,
                "version": "1.0",
                "inputs": [source_id] if not subtask.depends_on else list(subtask.depends_on),
                "params": subtask.params,
            }
        )
    nodes.append(
        {
            "id": "out",
            "kind": "sink",
            "plugin": "file",
            "version": "1.0",
            "inputs": [subtasks[-1].id] if subtasks else [source_id],
            "params": {"task_id": task_id, "format": "csv", "name": "insight_result", "source": source["type"]},
        }
    )
    return {
        "dag_version": "1.0",
        "query_id": task_id,
        "model_version": "insight@2026.11",
        "nodes": nodes,
        "outputs": [{"id": "file", "node": "out", "mode": "export"}],
        "security": {"policy_ref": "policy:default"},
    }


def validate(plan: InsightTaskPlan) -> list[str]:
    issues: list[str] = []
    if not plan.subtasks:
        issues.append("没有分析子任务")
    if len(plan.subtasks) > MAX_SUBTASKS:
        issues.append(f"子任务超过上限 {MAX_SUBTASKS}")
    ids = [s.id for s in plan.subtasks]
    if len(ids) != len(set(ids)):
        issues.append("子任务 ID 重复")
    operators = [s.operator for s in plan.subtasks]
    if len(operators) != len(set(operators)):
        issues.append("子任务算子重复（应保持原子/单一职责）")
    for task in plan.subtasks:
        if not task.goal.strip():
            issues.append(f"{task.id} 缺少目标描述")
        for dep in task.depends_on:
            if dep not in ids:
                issues.append(f"{task.id} 依赖不存在: {dep}")
    # Cycle check.
    graph = {s.id: list(s.depends_on) for s in plan.subtasks}
    visiting, visited = set(), set()

    def visit(node: str) -> bool:
        if node in visiting:
            return True
        if node in visited:
            return False
        visiting.add(node)
        for nxt in graph.get(node, []):
            if visit(nxt):
                return True
        visiting.remove(node)
        visited.add(node)
        return False

    if any(visit(node) for node in graph):
        issues.append("子任务依赖存在环")
    if plan.source["type"] == "sql" and not plan.source["params"].get("sql"):
        issues.append("SQL source 尚未绑定 SQL（需 NL2SQL 或调用方传入）")
    if plan.source["type"] == "file" and not plan.source["params"].get("path"):
        issues.append("file source 缺少文件路径")
    return issues


def plan_insight(question: str, intent: Intent | None = None, context: dict | None = None) -> InsightTaskPlan:
    intent = intent or parse_intent(question)
    source = detect_source(question, context)
    complexity, level = score_complexity(question, intent, source)
    subtasks = decompose(question, source, intent, context)
    task_id = "ins_" + time.strftime("%Y%m%d_%H%M%S") + "_" + uuid.uuid4().hex[:4]
    dag = build_dag(source, subtasks, task_id)
    if source["type"] == "result":
        path = "P3"
    elif source["type"] in {"api", "file"}:
        path = "P1"
    elif _has(question, r"大规模|亿级|全量|全周期|500W|500万"):
        path = "P2"
    else:
        path = "P1"
    rationale = (
        f"识别数据源={source['type']}；复杂度={complexity}（{level}）；"
        f"按标准拆分 {len(subtasks)} 个子任务；执行路径={path}。"
    )
    plan = InsightTaskPlan(
        task_id=task_id,
        question=question,
        source=source,
        complexity=complexity,
        level=level,
        subtasks=subtasks,
        dag=dag,
        execution_path=path,
        rationale=rationale,
    )
    plan.validation = validate(plan)
    return plan
