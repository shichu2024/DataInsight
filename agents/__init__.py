"""Sub-agent registry.  Each agent is a first-class worker with its own plan."""
from __future__ import annotations

from agents.insight_agent import InsightAgent
from agents.query_agent import QueryAgent
from agents.report_agent import ReportAgent

AGENTS = {
    "query": QueryAgent(),
    "insight": InsightAgent(),
    "report": ReportAgent(),
}


def get_agent(agent_id: str):
    return AGENTS.get(agent_id)


def agent_catalog() -> list[dict]:
    return [agent.describe() for agent in AGENTS.values()]
