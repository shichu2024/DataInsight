"""算子注册表：登记算子的名称、类型、参数清单和列名的位置（约束 C2）。"""

from __future__ import annotations

from dataclasses import dataclass, replace
from typing import Any, Callable, Iterable

from dag_engine.errors import DagError
from dag_engine.model import SUMMARY, TABLE, Dag, Node

ALL = "*"     # 列表中的每一项
KEYS = "**"   # 对象的每个键


@dataclass(frozen=True)
class OperatorSpec:
    name: str
    kind: str = TABLE                  # TABLE（表型）或 SUMMARY（总结型）
    required: tuple[str, ...] = ()
    optional: tuple[str, ...] = ()
    output_keys: tuple[str, ...] = ()  # 总结型算子的结论对象中有哪些字段
    columns_at: tuple[tuple[str, ...], ...] = ()  # params 中哪些位置上是列名
    description: str = ""
    run: Callable[..., Any] | None = None


def _items(value: Any) -> list[Any]:
    return list(value) if isinstance(value, (list, tuple)) else []


def column_names(spec: OperatorSpec, params: dict) -> list[str]:
    """按算子的声明，取出 params 中所有写着列名的位置上的值。"""
    names: list[str] = []
    for path in spec.columns_at:
        head, *rest = path
        value = params.get(head)
        if not rest:
            if isinstance(value, str):
                names.append(value)
            elif value is not None:
                names.extend(v for v in _items(value) if isinstance(v, str))
            continue
        if rest[0] == KEYS and isinstance(value, dict):
            names.extend(k for k in value if isinstance(k, str))
        elif rest[0] == ALL:
            for item in _items(value):
                if isinstance(item, str):
                    names.append(item)
                elif isinstance(item, dict):
                    key = rest[1] if len(rest) == 2 else "name"
                    if isinstance(item.get(key), str):
                        names.append(item[key])
    return names


class OperatorRegistry:
    """算子注册表。`register` 登记一个算子，之后 DSL 中就可以使用它。"""

    def __init__(self, specs: Iterable[OperatorSpec] = ()) -> None:
        self._specs: dict[str, OperatorSpec] = {}
        for spec in specs:
            self.register(spec)

    def register(self, spec: OperatorSpec) -> OperatorSpec:
        self._specs[spec.name] = spec
        return spec

    def has(self, name: str) -> bool:
        return name in self._specs

    def get(self, name: str) -> OperatorSpec:
        if name not in self._specs:
            raise DagError(f"算子 {name!r} 没有在算子注册表中登记", code="UNKNOWN_OPERATOR", rule="V3")
        return self._specs[name]

    def specs(self) -> list[OperatorSpec]:
        return [self._specs[name] for name in sorted(self._specs)]

    def param_errors(self, name: str, params: dict) -> list[str]:
        spec = self.get(name)
        errors = []
        missing = [key for key in spec.required if key not in params]
        if missing:
            errors.append(f"算子 {name} 缺少参数：{', '.join(missing)}")
        unknown = [key for key in params if key not in spec.required and key not in spec.optional]
        if unknown:
            errors.append(f"算子 {name} 不支持参数：{', '.join(sorted(unknown))}")
        return errors

    def apply_kinds(self, dag: Dag) -> Dag:
        """给每个 python 节点标上算子的类型（表型或总结型）。没有登记的算子按表型处理。"""
        def rekind(node: Node) -> Node:
            if node.type == "python" and self.has(node.operator or ""):
                return replace(node, kind=self.get(node.operator).kind)
            return node

        nodes = {node_id: rekind(node) for node_id, node in dag.nodes.items()}
        subtasks = tuple(replace(sub, nodes=tuple(nodes[node.id] for node in sub.nodes)) for sub in dag.subtasks)
        return replace(dag, subtasks=subtasks, nodes=nodes, sink=nodes[dag.sink.id] if dag.sink else None)


__all__ = ["OperatorRegistry", "OperatorSpec", "ALL", "KEYS", "column_names", "TABLE", "SUMMARY"]
