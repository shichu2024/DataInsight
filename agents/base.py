"""Base contract for a data-analysis sub-agent."""
from __future__ import annotations

from dataclasses import dataclass


@dataclass
class AgentSpec:
    id: str
    name: str
    title: str
    description: str
    color: str
    icon: str
    skills: tuple[str, ...]
    system_prompt: str

    def describe(self) -> dict:
        return {
            "id": self.id,
            "name": self.name,
            "title": self.title,
            "description": self.description,
            "color": self.color,
            "icon": self.icon,
            "skills": list(self.skills),
            "system_prompt": self.system_prompt,
        }


class BaseAgent:
    spec: AgentSpec

    def describe(self) -> dict:
        return self.spec.describe()

    def plan(self, ctx) -> list[dict]:
        raise NotImplementedError

    def synthesize(self, ctx, results: list) -> str:
        return "任务已完成。"

    @property
    def id(self) -> str:
        return self.spec.id
