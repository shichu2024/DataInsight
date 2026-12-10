"""Local 执行器（04_LOCAL_ENGINE.md）：在引擎进程内执行算子。

数据取回之后直接参加算子计算，节点之间的表在内存中的执行上下文里传递，
只有 sink 节点把结果写入 HOFS 对应的结果存储。
"""

from __future__ import annotations

from typing import Any

from dag_engine.executors.base import BaseExecutor
from dag_engine.model import NODE_TYPES, Node
from dag_engine.runtime.context import ExecutionContext, EventEmitter
from dag_engine.runtime.runner import run_python


class LocalExecutor(BaseExecutor):
    name = "local"
    supports = NODE_TYPES
    supports_multi_table_sql = False
    priority = 20
    scale = "small"
    description = "在引擎进程内执行算子，适合小规模数据"

    def _run_python(self, node: Node, ctx: ExecutionContext, events: EventEmitter) -> Any:
        inputs = [ctx.get(ref) for ref in node.inputs]
        return run_python(node.operator, inputs, node.merge, node.params, lookup=ctx.get,
                          registry=self.config.registry, max_table_rows=self.config.max_table_rows)


__all__ = ["LocalExecutor"]
