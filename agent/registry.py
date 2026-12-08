"""Skill registry.

Skills are the data agent's equivalent of DSH skills: a name, a human-facing
description and a callable.  Agents compose them into a plan; the loop executes
the plan and streams each observation.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Callable


@dataclass
class SkillResult:
    summary: str
    artifacts: list[dict] | None = None
    state: dict[str, Any] | None = None
    detail: str = ""
    ok: bool = True


@dataclass
class Skill:
    name: str
    title: str
    description: str
    handler: Callable
    tags: tuple[str, ...] = ()


_REGISTRY: dict[str, Skill] = {}


def skill(name: str, title: str, description: str, tags: tuple[str, ...] = ()):
    def decorator(fn: Callable):
        _REGISTRY[name] = Skill(name, title, description, fn, tags)
        return fn

    return decorator


def get_skill(name: str) -> Skill:
    if name not in _REGISTRY:
        raise KeyError(f"unknown skill: {name}")
    return _REGISTRY[name]


def invoke(name: str, ctx, args: dict | None = None) -> SkillResult:
    skill_obj = get_skill(name)
    result = skill_obj.handler(ctx, args or {})
    if result is None:
        return SkillResult(summary="完成")
    return result


def catalog() -> list[dict]:
    return [
        {"name": s.name, "title": s.title, "description": s.description, "tags": list(s.tags)}
        for s in _REGISTRY.values()
    ]


def load_all() -> None:
    """Import skill modules so their decorators run."""
    from skills import (  # noqa: F401
        analytics,
        dag_flow,
        knowledge,
        planning,
        presentation,
        report,
        schema,
        sql,
    )
