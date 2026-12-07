"""Pipeline model: nodes, parameters, DAG validation and serialization.

The pipeline is the insight agent's executable task flow.  A pipeline is a DAG
of plugin nodes: sources read data, operators transform it, python nodes run
generated code, sinks persist or present the result.
"""
from __future__ import annotations

import copy
import math
from dataclasses import dataclass, field
from typing import Any

KIND_ORDER = ["source", "operator", "python", "custom", "sink"]
KIND_LABEL = {
    "source": "数据读取",
    "operator": "分析算子",
    "python": "Python 脚本",
    "custom": "自定义插件",
    "sink": "数据写出",
}


def json_safe(value: Any) -> Any:
    """Convert numpy/pandas values into strict JSON values (no NaN/Infinity)."""
    if value is None or isinstance(value, (str, bool, int)):
        return value
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    if isinstance(value, dict):
        return {str(k): json_safe(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [json_safe(v) for v in value]
    try:
        import numpy as np

        if isinstance(value, np.integer):
            return int(value)
        if isinstance(value, np.floating):
            number = float(value)
            return number if math.isfinite(number) else None
        if isinstance(value, np.bool_):
            return bool(value)
        if isinstance(value, np.ndarray):
            return [json_safe(v) for v in value.tolist()]
    except Exception:  # pragma: no cover - numpy always present in practice
        pass
    try:
        import pandas as pd

        if value is pd.NA or value is pd.NaT:
            return None
        if isinstance(value, pd.Timestamp):
            return value.isoformat()
        if pd.isna(value):
            return None
    except (TypeError, ValueError):
        pass
    except Exception:  # pragma: no cover
        pass
    if hasattr(value, "isoformat"):
        try:
            return value.isoformat()
        except (TypeError, ValueError):
            return None
    return str(value)


@dataclass
class ParamSpec:
    name: str
    label: str
    type: str = "string"  # string|number|integer|boolean|enum|json|column|code|columns
    required: bool = False
    default: Any = None
    options: list[str] | None = None
    description: str = ""
    min: float | None = None
    max: float | None = None

    def to_dict(self) -> dict:
        payload = {
            "name": self.name,
            "label": self.label,
            "type": self.type,
            "required": self.required,
            "description": self.description,
        }
        if self.default is not None:
            payload["default"] = self.default
        if self.options:
            payload["options"] = list(self.options)
        if self.min is not None:
            payload["min"] = self.min
        if self.max is not None:
            payload["max"] = self.max
        return payload

    @classmethod
    def from_dict(cls, data: dict) -> "ParamSpec":
        return cls(
            name=str(data.get("name") or ""),
            label=str(data.get("label") or data.get("name") or ""),
            type=str(data.get("type") or "string"),
            required=bool(data.get("required", False)),
            default=data.get("default"),
            options=data.get("options"),
            description=str(data.get("description") or ""),
            min=data.get("min"),
            max=data.get("max"),
        )


def coerce_value(spec: ParamSpec, value: Any) -> Any:
    """Coerce a JSON/UI value to the declared parameter type."""
    if value is None:
        return spec.default
    if spec.type in {"number", "integer"}:
        try:
            number = float(value)
        except (TypeError, ValueError):
            return spec.default
        return int(number) if spec.type == "integer" else number
    if spec.type == "boolean":
        if isinstance(value, bool):
            return value
        return str(value).strip().lower() in {"1", "true", "yes", "on"}
    if spec.type in {"columns", "list"}:
        if isinstance(value, list):
            return [str(v).strip() for v in value if str(v).strip()]
        if isinstance(value, str):
            return [part.strip() for part in value.replace("，", ",").split(",") if part.strip()]
        return spec.default or []
    if spec.type == "json":
        if isinstance(value, (dict, list)):
            return value
        if isinstance(value, str):
            import json

            try:
                return json.loads(value)
            except json.JSONDecodeError:
                return spec.default
        return spec.default
    if spec.type == "enum" and spec.options and value not in spec.options:
        return spec.default if spec.default is not None else value
    return value if isinstance(value, str) else str(value)


@dataclass
class Node:
    id: str
    plugin: str
    title: str = ""
    params: dict = field(default_factory=dict)
    inputs: list[str] = field(default_factory=list)
    disabled: bool = False

    def to_dict(self) -> dict:
        return {
            "id": self.id,
            "plugin": self.plugin,
            "title": self.title,
            "params": dict(self.params),
            "inputs": list(self.inputs),
            "disabled": self.disabled,
        }

    @classmethod
    def from_dict(cls, data: dict) -> "Node":
        return cls(
            id=str(data.get("id") or ""),
            plugin=str(data.get("plugin") or ""),
            title=str(data.get("title") or ""),
            params=dict(data.get("params") or {}),
            inputs=[str(v) for v in (data.get("inputs") or [])],
            disabled=bool(data.get("disabled", False)),
        )


@dataclass
class Pipeline:
    name: str = "analysis_pipeline"
    description: str = ""
    nodes: list[Node] = field(default_factory=list)
    meta: dict = field(default_factory=dict)

    # ---------------------------------------------------------------- helpers
    def enabled_nodes(self) -> list[Node]:
        return [node for node in self.nodes if not node.disabled]

    def node_map(self) -> dict[str, Node]:
        return {node.id: node for node in self.nodes}

    def normalized(self) -> "Pipeline":
        """Return a copy with implicit inputs resolved.

        - source nodes have no inputs
        - a node without explicit inputs consumes the previous enabled node
        - a join node without explicit inputs consumes the previous two nodes
        """
        clone = copy.deepcopy(self)
        enabled = clone.enabled_nodes()
        for index, node in enumerate(enabled):
            if node.inputs:
                continue
            if node.plugin.startswith(("source", "read_")) or node.plugin in _SOURCE_DEFAULT:
                node.inputs = []
                continue
            arity = _INPUT_ARITY.get(node.plugin, 1)
            previous = [n.id for n in enabled[:index]]
            node.inputs = previous[-arity:] if arity else []
        return clone

    def edges(self) -> list[dict]:
        normalized = self.normalized()
        result = []
        for node in normalized.enabled_nodes():
            for source in node.inputs:
                result.append({"from": source, "to": node.id})
        return result

    # ------------------------------------------------------------------ order
    def order(self) -> list[str]:
        """Kahn topological sort; ties keep declaration order."""
        normalized = self.normalized()
        nodes = {n.id: n for n in normalized.enabled_nodes()}
        indegree = {nid: 0 for nid in nodes}
        for node in nodes.values():
            for source in node.inputs:
                if source in nodes:
                    indegree[node.id] += 1
        ready = [n.id for n in normalized.enabled_nodes() if indegree[n.id] == 0]
        ordered: list[str] = []
        while ready:
            current = ready.pop(0)
            ordered.append(current)
            for node in normalized.enabled_nodes():
                if current in node.inputs:
                    indegree[node.id] -= 1
                    if indegree[node.id] == 0:
                        ready.append(node.id)
        return ordered

    # --------------------------------------------------------------- validate
    def validate(self, catalog: dict) -> dict:
        """Static validation. Returns {ok, issues[], warnings[], order[]}."""
        issues: list[dict] = []
        warnings: list[dict] = []
        normalized = self.normalized()
        nodes = normalized.enabled_nodes()

        if not nodes:
            issues.append({"code": "EMPTY", "message": "流水线没有任何可执行节点"})
        if len(nodes) > 40:
            issues.append({"code": "TOO_MANY_NODES", "message": f"节点数 {len(nodes)} 超过上限 40"})

        seen: set[str] = set()
        for node in nodes:
            if not node.id:
                issues.append({"code": "MISSING_ID", "message": "存在缺少 id 的节点"})
                continue
            if node.id in seen:
                issues.append({"code": "DUPLICATE_ID", "message": f"节点 id 重复：{node.id}"})
            seen.add(node.id)
            spec = catalog.get(node.plugin)
            if spec is None:
                issues.append(
                    {"code": "UNKNOWN_PLUGIN", "node": node.id, "message": f"未知插件：{node.plugin}"}
                )
                continue
            for param in spec.params:
                value = node.params.get(param.name, param.default)
                if param.required and (value is None or value == "" or value == []):
                    issues.append(
                        {
                            "code": "MISSING_PARAM",
                            "node": node.id,
                            "message": f"节点 {node.id} 缺少必填参数 {param.name}",
                        }
                    )
                if value is not None and param.type in {"number", "integer"}:
                    try:
                        number = float(value)
                    except (TypeError, ValueError):
                        issues.append(
                            {
                                "code": "BAD_PARAM_TYPE",
                                "node": node.id,
                                "message": f"参数 {param.name} 需要数字",
                            }
                        )
                        continue
                    if param.min is not None and number < param.min:
                        warnings.append(
                            {
                                "code": "PARAM_OUT_OF_RANGE",
                                "node": node.id,
                                "message": f"{param.name}={number} 小于建议下限 {param.min}",
                            }
                        )
                    if param.max is not None and number > param.max:
                        warnings.append(
                            {
                                "code": "PARAM_OUT_OF_RANGE",
                                "node": node.id,
                                "message": f"{param.name}={number} 大于建议上限 {param.max}",
                            }
                        )
            for source in node.inputs:
                if source not in seen:
                    issues.append(
                        {
                            "code": "UNKNOWN_INPUT",
                            "node": node.id,
                            "message": f"节点 {node.id} 引用了不存在或未启用的上游 {source}",
                        }
                    )
            arity = _INPUT_ARITY.get(node.plugin, 1)
            if spec.kind == "source" and node.inputs:
                warnings.append(
                    {"code": "SOURCE_HAS_INPUT", "node": node.id, "message": "读取插件通常不应有上游"}
                )
            if arity and len(node.inputs) < arity:
                issues.append(
                    {
                        "code": "INPUT_ARITY",
                        "node": node.id,
                        "message": f"节点 {node.id} 需要至少 {arity} 个输入，实际 {len(node.inputs)} 个",
                    }
                )

        order = normalized.order()
        if len(order) != len(nodes):
            issues.append({"code": "CYCLE", "message": "检测到环路，流水线无法拓扑排序"})

        if not any(catalog.get(n.plugin) and catalog[n.plugin].kind == "sink" for n in nodes):
            warnings.append({"code": "NO_SINK", "message": "没有写出节点，结果只保留在内存中"})

        return {
            "ok": not issues,
            "issues": issues,
            "warnings": warnings,
            "order": order,
            "node_count": len(nodes),
            "checks": [
                {"label": "节点完整", "pass": bool(nodes)},
                {"label": "插件已注册", "pass": not any(i["code"] == "UNKNOWN_PLUGIN" for i in issues)},
                {"label": "参数合法", "pass": not any(i["code"] in {"MISSING_PARAM", "BAD_PARAM_TYPE"} for i in issues)},
                {"label": "无环路", "pass": not any(i["code"] == "CYCLE" for i in issues)},
                {"label": "上游存在", "pass": not any(i["code"] == "UNKNOWN_INPUT" for i in issues)},
                {"label": "包含写出", "pass": any(catalog.get(n.plugin) and catalog[n.plugin].kind == "sink" for n in nodes)},
            ],
        }

    # --------------------------------------------------------------- serialize
    def to_dict(self) -> dict:
        normalized = self.normalized()
        return {
            "name": self.name,
            "description": self.description,
            "meta": dict(self.meta),
            "nodes": [n.to_dict() for n in normalized.nodes],
            "edges": normalized.edges(),
            "node_count": len(normalized.enabled_nodes()),
        }

    @classmethod
    def from_dict(cls, data: dict) -> "Pipeline":
        return cls(
            name=str(data.get("name") or "pipeline"),
            description=str(data.get("description") or ""),
            nodes=[Node.from_dict(n) for n in (data.get("nodes") or [])],
            meta=dict(data.get("meta") or {}),
        )


_SOURCE_DEFAULT = {
    "warehouse_sql",
    "csv_source",
    "inline_source",
    "api_source",
    "memory_source",
}

_INPUT_ARITY = {
    "warehouse_sql": 0,
    "csv_source": 0,
    "inline_source": 0,
    "api_source": 0,
    "memory_source": 0,
    "join": 2,
    "append": 1,
}
