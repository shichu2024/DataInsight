"""The agent loop: plan → act (skill) → observe → reflect."""
from __future__ import annotations

import time
import traceback

from agent.registry import SkillResult, invoke
from server.logging_setup import get_logger

log = get_logger("loop")


class AgentLoop:
    """A small, explicit implementation of the DSH agent-loop contract.

    One turn: the agent builds a plan, the loop executes each skill, artifacts
    are streamed as observations, and the agent reflects into a final answer.
    """

    def run(self, agent, ctx) -> str:
        ctx.current_agent = agent.id
        started = time.perf_counter()
        log.info("agent start agent=%s conversation=%s", agent.id, ctx.conversation_id)
        ctx.event(
            "agent_start",
            agent=agent.id,
            name=agent.spec.name,
            title=agent.spec.title,
            description=agent.spec.description,
            color=agent.spec.color,
            icon=agent.spec.icon,
        )
        try:
            steps = agent.plan(ctx)
        except Exception as exc:
            log.exception("agent plan failed agent=%s: %s", agent.id, exc)
            ctx.event("error", agent=agent.id, message=f"计划生成失败: {exc}")
            ctx.event("agent_end", agent=agent.id, status="error", duration_ms=0)
            return ""
        log.info("agent plan agent=%s steps=%d ids=%s", agent.id, len(steps), ",".join(str(s.get("id")) for s in steps))
        ctx.event(
            "agent_plan",
            agent=agent.id,
            steps=[
                {
                    "id": s.get("id", f"step-{i}"),
                    "title": s.get("title"),
                    "detail": s.get("detail", ""),
                    "icon": s.get("icon", "dot"),
                    "status": "pending",
                }
                for i, s in enumerate(steps)
            ],
        )
        results: list[dict] = []
        for index, step in enumerate(steps, start=1):
            step_id = step.get("id") or f"step-{index}"
            ctx.event(
                "step_start",
                agent=agent.id,
                step_id=step_id,
                index=index,
                total=len(steps),
                title=step.get("title"),
                detail=step.get("detail", ""),
                icon=step.get("icon", "dot"),
            )
            ctx.pause()
            t0 = time.perf_counter()
            status = "done"
            summary = ""
            detail = ""
            try:
                result: SkillResult = invoke(step["skill"], ctx, step.get("args") or {})
                summary = result.summary
                detail = result.detail or result.summary
                if not result.ok:
                    status = "warning"
            except Exception as exc:
                status = "error"
                summary = f"{type(exc).__name__}: {exc}"
                detail = "步骤失败，保留已完成的分析上下文"
                log.exception("step failed agent=%s step=%s: %s", agent.id, step_id, exc)
                ctx.event("step_log", agent=agent.id, step_id=step_id, message=traceback.format_exc(limit=3))
            elapsed = int((time.perf_counter() - t0) * 1000)
            log_fn = log.warning if status != "done" else log.info
            log_fn(
                "step %s agent=%s step=%s status=%s ms=%d summary=%s",
                "warn" if status != "done" else "done",
                agent.id,
                step_id,
                status,
                elapsed,
                summary[:160],
            )
            ctx.event(
                "step_end",
                agent=agent.id,
                step_id=step_id,
                status=status,
                summary=summary,
                detail=detail,
                duration_ms=elapsed,
            )
            results.append({"step": step, "summary": summary, "status": status, "duration_ms": elapsed})
            ctx.pause(0.35)
        content = ""
        try:
            content = agent.synthesize(ctx, results)
        except Exception as exc:
            log.exception("agent synthesize failed agent=%s: %s", agent.id, exc)
            ctx.event("error", agent=agent.id, message=f"结论生成失败: {exc}")
            content = "分析已完成，但结论生成失败。"
        ctx.event("agent_summary", agent=agent.id, content=content)
        total_ms = int((time.perf_counter() - started) * 1000)
        log.info("agent end agent=%s status=done steps=%d ms=%d", agent.id, len(steps), total_ms)
        ctx.event(
            "agent_end",
            agent=agent.id,
            status="done",
            duration_ms=total_ms,
            steps=len(steps),
        )
        ctx.memory.setdefault("agent_outputs", {})[agent.id] = content
        return content
