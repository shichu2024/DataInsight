"""DAG 的内部模型。解析器把 DSL 转换成这里的对象，其余模块只使用这些对象。"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Mapping

NODE_TYPES = ("sql", "file", "api", "python", "sink")
SOURCE_TYPES = ("sql", "file", "api")

# 节点的输出形态
TABLE = "table"      # 一张表
SUMMARY = "summary"  # 一个结论对象，只能被 sink 引用


@dataclass(frozen=True)
class Ref:
    """对上游输出的引用：${节点id} 或 ${节点id.路径}。"""

    node_id: str
    path: tuple[str, ...] = ()

    @property
    def output_name(self) -> str:
        """这个引用在 sink 中对应的输出名称（D29、D37）。"""
        return self.path[-1] if self.path else "data"

    def __str__(self) -> str:
        return "${" + ".".join((self.node_id, *self.path)) + "}"


@dataclass(frozen=True)
class Node:
    id: str
    type: str
    subtask: str
    index: int                    # 在子任务中的位置
    raw: Mapping[str, Any]        # DSL 中这个节点的原始内容
    inputs: tuple[Ref, ...] = ()
    param_refs: tuple[Ref, ...] = ()   # params 的值中出现的引用
    kind: str = TABLE             # TABLE、SUMMARY

    @property
    def operator(self) -> str | None:
        return self.raw.get("operator")

    @property
    def params(self) -> Mapping[str, Any]:
        return self.raw.get("params") or {}

    @property
    def merge(self) -> Mapping[str, Any] | None:
        return self.raw.get("merge")

    @property
    def outputs(self) -> tuple[str, ...]:
        return tuple(self.raw.get("outputs") or ())

    @property
    def references(self) -> tuple[Ref, ...]:
        """节点用到的全部上游引用。"""
        return (*self.inputs, *self.param_refs)

    @property
    def is_source(self) -> bool:
        return self.type in SOURCE_TYPES

    @property
    def is_multi_table_sql(self) -> bool:
        return self.type == "sql" and isinstance(self.params.get("table"), list)


@dataclass(frozen=True)
class Subtask:
    name: str
    nodes: tuple[Node, ...]
    pipeline: bool

    @property
    def last(self) -> Node:
        return self.nodes[-1]


@dataclass(frozen=True)
class Dag:
    subtasks: tuple[Subtask, ...]
    nodes: Mapping[str, Node] = field(compare=False)
    sink: Node | None = field(compare=False, default=None)
    name: str = "dag"

    def ordered_nodes(self) -> list[Node]:
        return [node for sub in self.subtasks for node in sub.nodes]

    def __iter__(self):
        return iter(self.ordered_nodes())
