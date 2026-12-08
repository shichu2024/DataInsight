"""Planning skill: expose the adaptive analysis plan to the conversation."""
from __future__ import annotations

from agent.registry import SkillResult, skill
from agent.planning import ALLOWED_OPERATORS

OPERATOR_LABEL = {
    "quality": "数据质量",
    "anomaly": "异常检测",
    "trend": "趋势分析",
    "threshold": "动态阈值",
    "contribution": "贡献度",
    "forecast": "预测",
}


@skill(
    "analysis_plan",
    "分析计划",
    "展示本次分析为什么这样规划：时间窗口、算子、任务流与推理依据。",
    ("insight", "planning"),
)
def analysis_plan(ctx, args: dict) -> SkillResult:
    plan = ctx.get("analysis_plan") or {}
    if not plan:
        return SkillResult(summary="没有可用分析计划", ok=False)
    operators = [op for op in plan.get("operators") or [] if op in ALLOWED_OPERATORS]
    labels = [OPERATOR_LABEL.get(op, op) for op in operators]
    artifact = {
        "kind": "analysis_plan",
        "title": "分析计划",
        "subtitle": f"{plan.get('source')} · {len(operators)} 个算子",
        "data": {
            **plan,
            "operator_labels": labels,
            "pipeline_label": "由 DAG 引擎执行" if plan.get("pipeline") else "不生成 DAG",
        },
    }
    ctx.artifact(artifact, "insight")
    source_text = "模型推理" if plan.get("source") == "llm" else "规则推理"
    return SkillResult(
        summary=f"{source_text}：{plan.get('label')} · {'、'.join(labels) or '仅取数'}",
        artifacts=[artifact],
        detail=plan.get("rationale") or "",
    )
