"""Smart data query sub-agent: intent → knowledge → schema → SQL → query → UI."""
from __future__ import annotations

from agents.base import AgentSpec, BaseAgent
from skills.common import fmt_metric


class QueryAgent(BaseAgent):
    spec = AgentSpec(
        id="query",
        name="Query",
        title="智能数据查询",
        description="把自然语言问题翻译为只读 SQL，执行后自动生成 KPI、图表与结论。",
        color="#0E7C66",
        icon="database",
        skills=("intent_parse", "knowledge_search", "schema_search", "sql_generate", "sql_execute", "present_result"),
        system_prompt=(
            "你是零售数仓的 NL2SQL 分析师。先识别指标、维度、时间与过滤条件，"
            "再检索指标口径和表列，然后基于真实表结构和口径用模型推理写出只读 SQL，"
            "执行并用图表表达。必须遵守用户时间窗口；模型不可用或 SQL 校验失败时回退模板。"
            "所有结论必须引用查询结果。"
        ),
    )

    def plan(self, ctx):
        return [
            {
                "id": "intent",
                "title": "识别查询意图",
                "skill": "intent_parse",
                "detail": "解析指标、维度、时间范围与过滤条件",
                "icon": "target",
            },
            {
                "id": "knowledge",
                "title": "检索指标口径",
                "skill": "knowledge_search",
                "args": {"query": (ctx.analysis_query or ctx.query) + " 指标 口径 规则", "limit": 3},
                "detail": "从知识库召回口径与业务约束",
                "icon": "book",
            },
            {
                "id": "schema",
                "title": "召回表与列",
                "skill": "schema_search",
                "args": {"query": ctx.analysis_query or ctx.query, "limit": 3},
                "detail": "语义层选择事实表、字段与 join 路径",
                "icon": "layers",
            },
            {
                "id": "sql",
                "title": "LLM 推理生成 SQL",
                "skill": "sql_generate",
                "detail": "结合表列与指标口径推理 NL2SQL，校验后执行",
                "icon": "code",
            },
            {
                "id": "execute",
                "title": "执行数据查询",
                "skill": "sql_execute",
                "detail": "只读引擎执行，同时计算总量与上一周期",
                "icon": "play",
            },
            {
                "id": "present",
                "title": "组织 UI 呈现",
                "skill": "present_result",
                "detail": "KPI、图表、表格与自然语言结论",
                "icon": "chart",
            },
        ]

    def synthesize(self, ctx, results) -> str:
        narrative = ctx.get("query_narrative") or {}
        answer = narrative.get("answer") or "查询已完成。"
        plan = ctx.get("sql_plan") or {}
        total = ctx.get("query_total") or {}
        if plan.get("mode") == "rows":
            source = "LLM 推理" if plan.get("source") == "llm" else "模板回退"
            answer += (
                f"\n\n> {source}生成明细 SQL，返回 "
                f"{ctx.get('query_result', {}).get('row_count', 0)} 行，"
                f"耗时 {ctx.get('query_result', {}).get('elapsed_ms', 0)} ms。"
            )
        elif total and plan:
            source = "LLM 推理" if plan.get("source") == "llm" else "模板回退"
            answer += (
                f"\n\n> {source}生成 `{plan.get('metric_label', '')}` 查询，"
                f"结果 {ctx.get('query_result', {}).get('row_count', 0)} 行，"
                f"耗时 {ctx.get('query_result', {}).get('elapsed_ms', 0)} ms。"
            )
        return answer
