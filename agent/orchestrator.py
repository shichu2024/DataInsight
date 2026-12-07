"""Multi-agent orchestration for one conversational turn."""
from __future__ import annotations

import re
import time

from agent.context import AgentContext
from agent.loop import AgentLoop
from agent.nlu import parse_intent
from agent.registry import load_all
from agents import AGENTS, get_agent
from server.logging_setup import get_logger

log = get_logger("orchestrator")

load_all()

DEFAULT_ORDER = ["query", "insight", "report"]


def infer_agents(query: str) -> list[str]:
    text = query.lower()
    if re.search(r"报告|ppt|pptx|幻灯片|deck|汇报", text):
        return ["query", "insight", "report"]
    if re.search(r"pipeline|流水线|任务流|插件|算子|python|脚本", text):
        return ["insight"]
    if re.search(r"异常|趋势|预测|洞察|诊断|为什么|归因|阈值|贡献|下钻|分析", query):
        return ["insight"]
    return ["query"]


def _normalise(selected: list[str]) -> list[str]:
    valid = [a for a in selected if a in AGENTS]
    if not valid:
        return []
    ordered = [a for a in DEFAULT_ORDER if a in valid]
    return ordered


def _plan_tasks(selected: list[str], query: str) -> tuple[list[str], list[dict]]:
    selected = _normalise(selected)
    auto_routed = False
    if not selected:
        selected = _normalise(infer_agents(query))
        auto_routed = True
    if not selected:
        selected = ["query"]

    role_map: dict[str, str] = {agent_id: "primary" for agent_id in selected}
    if "report" in selected:
        # A report consumes both the query result and the insight artifacts.
        for dependency in ("query", "insight"):
            if dependency not in role_map:
                role_map[dependency] = "supporting"
    order = [agent_id for agent_id in DEFAULT_ORDER if agent_id in role_map]
    tasks = []
    for agent_id in order:
        role = role_map[agent_id]
        reason = ""
        if role == "supporting":
            reason = "报告依赖查询与洞察产物，自动补齐"
        elif auto_routed:
            role = "auto"
            reason = "根据问题自动路由"
        else:
            reason = "用户选择"
        tasks.append(
            {
                "agent": agent_id,
                "title": AGENTS[agent_id].spec.title,
                "role": role,
                "reason": reason,
            }
        )
    return order, tasks


def _title_for(query: str, order: list[str], ctx: AgentContext) -> str:
    intent = ctx.get("intent")
    if "report" in order:
        return (ctx.get("report_data") or {}).get("title") or "经营数据洞察报告"
    if intent and "insight" in order:
        return f"{intent.date_label} · {intent.metric_label}深度洞察"
    clean = re.sub(r"\s+", " ", query).strip()
    return clean[:34] + ("…" if len(clean) > 34 else "")


def _followups(order: list[str]) -> list[str]:
    if "report" in order:
        return ["把报告压缩为 5 页", "补充区域维度的拆解", "解释报告中的异常事件"]
    if "insight" in order:
        return ["把洞察生成一份 PPT 报告", "下钻异常发生的品类原因", "预测未来 6 个月"]
    return ["分析结果的异常与趋势", "生成一份经营分析 PPT", "按地区下钻看看"]


def run_turn(
    conversation_id: str,
    query: str,
    selected_agents: list[str],
    history: list[dict],
    emit,
    animate: bool = True,
    delay_ms: int = 110,
) -> None:
    """Run one full turn and emit every lifecycle event through `emit`."""
    # When the current turn is a report request, reuse the previous user topic
    # as the analysis brief so the deck is grounded in the conversation, not in
    # the words "生成报告".
    previous_user = ""
    for message in reversed(history):
        if message.get("role") != "user":
            continue
        candidate = str(message.get("content") or "").strip()
        if candidate and not re.search(r"报告|ppt|幻灯片|汇报|deck", candidate, re.I):
            previous_user = candidate
            break
    report_request = bool(re.search(r"报告|ppt|幻灯片|汇报|deck", query, re.I))
    analysis_query = previous_user if report_request and previous_user else query
    ctx = AgentContext(
        query=query,
        conversation_id=conversation_id,
        selected_agents=selected_agents,
        analysis_query=analysis_query,
        history=history,
        emit=emit,
        animate=animate,
        delay_ms=delay_ms,
    )
    order, tasks = _plan_tasks(selected_agents, query)
    supporting = [t for t in tasks if t["role"] == "supporting"]
    log.info(
        "turn start conversation=%s order=%s supporting=%d query=%s",
        conversation_id,
        ",".join(order),
        len(supporting),
        query[:120],
    )
    ctx.event(
        "plan",
        title="多智能体执行计划",
        reasoning=(
            "识别到报告依赖查询与洞察产物，已自动补齐前置任务。"
            if supporting
            else "按所选 Agent 依赖顺序执行；共享知识检索、表列检索与查询能力。"
        ),
        tasks=tasks,
        order=order,
    )
    started = time.perf_counter()
    outputs: dict[str, str] = {}
    for agent_id in order:
        agent = get_agent(agent_id)
        if not agent:
            continue
        content = AgentLoop().run(agent, ctx)
        outputs[agent_id] = content

    sections = []
    if "query" in outputs and outputs["query"]:
        sections.append(("数据查询", outputs["query"]))
    if "insight" in outputs and outputs["insight"]:
        sections.append(("深度洞察", outputs["insight"]))
    if "report" in outputs and outputs["report"]:
        sections.append(("交付报告", outputs["report"]))
    if len(sections) == 1:
        content = sections[0][1]
    else:
        content = "\n\n".join(f"## {heading}\n\n{body}" for heading, body in sections)
    title = _title_for(query, order, ctx)
    duration_ms = int((time.perf_counter() - started) * 1000)
    log.info(
        "turn end conversation=%s order=%s artifacts=%d duration_ms=%d title=%s",
        conversation_id,
        ",".join(order),
        len(ctx.artifacts),
        duration_ms,
        title[:80],
    )
    ctx.event(
        "final",
        content=content,
        title=title,
        agents=order,
        artifacts=ctx.artifacts,
        duration_ms=duration_ms,
        followups=_followups(order),
        runtime=ctx.get("engine", {}),
    )
