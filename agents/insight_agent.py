"""Deep insight sub-agent with adaptive, plan-driven analysis.

The step list is not fixed: it is derived from the user's real intent, the
requested time window and the operator plan (LLM when available, deterministic
heuristics otherwise).  This keeps the analysis aligned with the question
instead of always expanding to a fixed 24-month workflow.
"""
from __future__ import annotations

from agents.base import AgentSpec, BaseAgent


class InsightAgent(BaseAgent):
    spec = AgentSpec(
        id="insight",
        name="Insight",
        title="智能数据见解",
        description="先理解真实意图与数据，再决定分析算子、时间窗口与任务流。",
        color="#4E6E9E",
        icon="pulse",
        skills=(
            "intent_parse",
            "knowledge_search",
            "analysis_plan",
            "scale_probe",
            "load_analysis_data",
            "quality_check",
            "sql_generate",
            "sql_execute",
            "present_result",
            "pipeline_design",
            "pipeline_validate",
            "pipeline_execute",
            "pipeline_sink_view",
            "anomaly_detect",
            "trend_analyze",
            "threshold_detect",
            "contribution_analyze",
            "forecast_analyze",
            "insight_synthesize",
        ),
        system_prompt=(
            "你是资深零售数据分析师。先阅读用户的真实问题、时间范围与数据资产，再制定分析计划："
            "只选择与问题相关的算子，严格遵守用户窗口，不把 3 个月的问题扩成 24 个月。"
            "必要时生成 pipeline 任务流并执行，最后基于真实统计结果给出结论与建议；不要编造数字。"
            "遇到“查询/列出 N 个客户、商品、订单”这类明细问题，按明细链路返回原始记录，不要做 GMV 聚合。"
        ),
    )

    def plan(self, ctx):
        from agent.planning import build_plan, steps_for

        plan, intent = build_plan(ctx)
        ctx.set("analysis_plan", plan.to_dict())
        if intent.query_type == "rows":
            # Detail/list questions reuse the LLM NL2SQL + rows presentation
            # instead of running aggregate operators.
            return [
                {
                    "id": "intent",
                    "title": "识别真实意图与时间窗口",
                    "skill": "intent_parse",
                    "detail": "识别为明细查询：实体、数量与过滤条件",
                    "icon": "target",
                },
                {
                    "id": "knowledge",
                    "title": "检索分析方法论",
                    "skill": "knowledge_search",
                    "detail": "检索明细口径与字段说明",
                    "icon": "book",
                },
                {
                    "id": "plan",
                    "title": "制定分析计划",
                    "skill": "analysis_plan",
                    "detail": "确认为明细查询，不做聚合与任务流",
                    "icon": "brain",
                },
                {
                    "id": "sql",
                    "title": "LLM 推理生成明细 SQL",
                    "skill": "sql_generate",
                    "detail": "按实体与数量生成只读明细查询",
                    "icon": "code",
                },
                {
                    "id": "execute",
                    "title": "执行明细查询",
                    "skill": "sql_execute",
                    "detail": "返回原始记录，不做总量与同比",
                    "icon": "play",
                },
                {
                    "id": "present",
                    "title": "呈现明细结果",
                    "skill": "present_result",
                    "detail": "明细表、返回行数与说明",
                    "icon": "table",
                },
            ]
        return steps_for(plan)

    def synthesize(self, ctx, results) -> str:
        narrative = ctx.get("insight_narrative") or {}
        if narrative.get("markdown"):
            return narrative["markdown"]
        detail = ctx.get("query_narrative") or {}
        if detail.get("answer"):
            return detail["answer"]
        return "深度分析已完成。"
