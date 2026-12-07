"""Pipeline plugin registry.

A plugin is the unit of pipeline capability:

    source   读取数据      -> returns a DataFrame
    operator 标准算子      -> DataFrame in, DataFrame + metrics out
    python   Python 脚本   -> executes generated or authored code
    custom   自定义插件    -> python plugin registered by name with params
    sink     写出/查看     -> table, chart, file, report feed

Every plugin exposes a stable name plus a typed parameter schema so both the
designer (LLM or deterministic) and the UI can render and validate it.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Callable

import pandas as pd

from pipeline.model import ParamSpec, coerce_value


@dataclass
class PluginOutput:
    frame: pd.DataFrame | None = None
    metrics: dict = field(default_factory=dict)
    artifacts: list[dict] = field(default_factory=list)
    files: list[dict] = field(default_factory=list)
    note: str = ""
    error: str = ""

    @property
    def ok(self) -> bool:
        return not self.error

    @property
    def rows(self) -> int:
        return 0 if self.frame is None else int(len(self.frame))


@dataclass
class PluginSpec:
    name: str
    title: str
    kind: str
    description: str
    params: list[ParamSpec] = field(default_factory=list)
    tags: list[str] = field(default_factory=list)
    output: str = "table"  # table|chart|metrics|file
    category: str = "general"
    origin: str = "builtin"  # builtin|custom

    def to_dict(self) -> dict:
        return {
            "name": self.name,
            "title": self.title,
            "kind": self.kind,
            "description": self.description,
            "params": [p.to_dict() for p in self.params],
            "tags": list(self.tags),
            "output": self.output,
            "category": self.category,
            "origin": self.origin,
        }


@dataclass
class Plugin:
    spec: PluginSpec
    handler: Callable[[Any, list[PluginOutput], Any], PluginOutput]


_REGISTRY: dict[str, Plugin] = {}


def plugin(
    name: str,
    title: str,
    kind: str,
    description: str,
    params: list[ParamSpec] | None = None,
    tags: list[str] | None = None,
    output: str = "table",
    category: str = "general",
    origin: str = "builtin",
):
    """Register a pipeline plugin."""

    def decorator(fn: Callable):
        spec = PluginSpec(
            name=name,
            title=title,
            kind=kind,
            description=description,
            params=params or [],
            tags=tags or [],
            output=output,
            category=category,
            origin=origin,
        )
        _REGISTRY[name] = Plugin(spec=spec, handler=fn)
        return fn

    return decorator


def get(name: str) -> Plugin | None:
    return _REGISTRY.get(name)


def unregister(name: str) -> None:
    _REGISTRY.pop(name, None)


def names_by_origin(origin: str) -> list[str]:
    return [name for name, item in _REGISTRY.items() if item.spec.origin == origin]


def specs() -> dict[str, PluginSpec]:
    return {name: item.spec for name, item in _REGISTRY.items()}


def catalog() -> list[dict]:
    order = {"source": 0, "operator": 1, "python": 2, "custom": 3, "sink": 4}
    items = sorted(_REGISTRY.values(), key=lambda p: (order.get(p.spec.kind, 9), p.spec.name))
    return [item.spec.to_dict() for item in items]


def catalog_by_kind() -> dict[str, list[dict]]:
    grouped: dict[str, list[dict]] = {}
    for spec in catalog():
        grouped.setdefault(spec["kind"], []).append(spec)
    return grouped


def catalog_prompt() -> str:
    """Compact catalog text for LLM pipeline design."""
    lines = []
    for item in catalog():
        params = ", ".join(
            f"{p['name']}:{p['type']}{'*' if p.get('required') else ''}"
            + (f"={p['default']}" if p.get("default") is not None else "")
            for p in item["params"]
        )
        lines.append(f"- {item['name']} [{item['kind']}] {item['title']} :: {item['description']} | params: {params or '无'}")
    return "\n".join(lines)


def coerce_params(node, spec: PluginSpec) -> dict:
    """Return node params coerced and defaulted by the plugin schema."""
    resolved: dict[str, Any] = {}
    for param in spec.params:
        raw = node.params.get(param.name, None)
        resolved[param.name] = coerce_value(param, raw)
    # Keep unknown params so custom plugins can accept extras.
    for key, value in (node.params or {}).items():
        resolved.setdefault(key, value)
    return resolved


def describe_plugins(names: list[str]) -> list[dict]:
    result = []
    for name in names:
        item = get(name)
        if item:
            result.append(item.spec.to_dict())
    return result


def clear() -> None:
    _REGISTRY.clear()
