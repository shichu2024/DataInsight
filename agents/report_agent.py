"""Report sub-agent: turn the conversation's analysis into a native PPTX."""
from __future__ import annotations

from agents.base import AgentSpec, BaseAgent


class ReportAgent(BaseAgent):
    spec = AgentSpec(
        id="report",
        name="Report",
        title="智能报告生成",
        description="复用 ppt-master 叙事与版式规范，把对话中的分析生成原生可编辑 PPT 报告。",
        color="#E0A33A",
        icon="presentation",
        skills=("report_collect", "deck_design", "render_pptx", "deck_verify"),
        system_prompt=(
            "你是经营汇报的设计师。先汇总对话中的查询与洞察，按结论先行的叙事结构设计 7 页演示，"
            "再用 ppt-master 设计系统渲染原生可编辑 PPTX。标题必须表达观点，数字必须可追溯。"
        ),
    )

    def plan(self, ctx):
        return [
            {
                "id": "collect",
                "title": "汇总对话分析上下文",
                "skill": "report_collect",
                "detail": "对齐指标口径、趋势、异常、贡献与建议",
                "icon": "archive",
            },
            {
                "id": "design",
                "title": "设计演示结构",
                "skill": "deck_design",
                "detail": "7 页结论式叙事与 ppt-master 版式系统",
                "icon": "layout",
            },
            {
                "id": "render",
                "title": "渲染原生 PPTX",
                "skill": "render_pptx",
                "detail": "封面、KPI、原生图表、风险与行动建议",
                "icon": "presentation",
            },
            {
                "id": "verify",
                "title": "校验交付物",
                "skill": "deck_verify",
                "detail": "页数、文件完整性与口径来源",
                "icon": "check",
            },
        ]

    def synthesize(self, ctx, results) -> str:
        report = ctx.get("report_file") or {}
        if not report:
            return "报告生成未完成，请检查数据上下文。"
        return (
            f"已生成 **{report.get('slides', 7)} 页**经营分析 PPT，"
            f"文件大小 {report.get('bytes', 0) / 1024:.0f} KB，包含原生可编辑图表。\n\n"
            f"[下载 PPTX 报告]({report.get('url')})"
        )
