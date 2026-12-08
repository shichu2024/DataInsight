"""python 节点的执行：合并多个输入，替换 params 中的引用，调用算子（04_LOCAL_ENGINE.md 第 4.4 节）。

Local 执行器和 pipeline 替身共用这里的流程，所以两个执行器中算子的行为一致。
"""

from __future__ import annotations

from typing import Any, Callable, Mapping

import pandas as pd

from dag_engine.dsl.refs import resolve_value
from dag_engine.errors import DagError
from dag_engine.model import Ref
from dag_engine.operators.builtin import run_operator
from dag_engine.runtime.context import check_size, merge_tables
from dag_engine.runtime.registry import OperatorRegistry

Lookup = Callable[[Ref], Any]


def run_python(operator: str, inputs: list[Any], merge: Mapping[str, Any] | None, params: Mapping[str, Any], *,
               lookup: Lookup, registry: OperatorRegistry, max_table_rows: int) -> Any:
    """执行一个 python 节点：取输入、合并、替换 params 中的占位符、运行算子。"""
    if not inputs:
        raise DagError(f"算子 {operator} 没有输入", code="NO_INPUT")
    not_tables = [type(value).__name__ for value in inputs if not isinstance(value, pd.DataFrame)]
    if not_tables:
        raise DagError(f"算子 {operator} 的输入必须是表，实际收到：{', '.join(not_tables)}", code="INPUT_KIND")
    frame = merge_tables(inputs, merge)                      # 1. 合并多个输入
    check_size(frame, max_table_rows)
    resolved = resolve_value(dict(params), lookup)            # 2. 替换 params 中的引用
    return run_operator(operator, frame, registry, **resolved)  # 3. 运行算子，其中包含列名校验（V4）


__all__ = ["run_python"]
