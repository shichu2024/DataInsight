"""Execution context shared by the orchestrator, agents and skills."""
from __future__ import annotations

import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Callable


@dataclass
class AgentContext:
    query: str
    conversation_id: str
    selected_agents: list[str]
    analysis_query: str = ""
    history: list[dict] = field(default_factory=list)
    emit: Callable[[dict], None] = lambda event: None
    animate: bool = True
    delay_ms: int = 110
    current_agent: str = ""

    def __post_init__(self):
        if not self.analysis_query:
            self.analysis_query = self.query

    run_id: str = field(default_factory=lambda: "run_" + uuid.uuid4().hex[:8])
    state: dict[str, Any] = field(default_factory=dict)
    memory: dict[str, Any] = field(default_factory=dict)
    artifacts: list[dict] = field(default_factory=list)
    started_at: float = field(default_factory=time.perf_counter)
    seq: int = 0

    def event(self, event_type: str, **payload) -> None:
        self.seq += 1
        event = {
            "type": event_type,
            "seq": self.seq,
            "ts": datetime.now().astimezone().isoformat(timespec="milliseconds"),
            **payload,
        }
        self.emit(event)

    def artifact(self, artifact: dict, agent: str = "") -> None:
        artifact = {**artifact, "id": artifact.get("id") or "art_" + uuid.uuid4().hex[:8], "agent": agent}
        self.artifacts.append(artifact)
        self.event("artifact", artifact=artifact, agent=agent)

    def pause(self, factor: float = 1.0) -> None:
        if self.animate and self.delay_ms > 0:
            time.sleep(max(0.0, self.delay_ms * factor / 1000.0))

    def get(self, key: str, default=None):
        return self.state.get(key, default)

    def set(self, key: str, value) -> None:
        self.state[key] = value
