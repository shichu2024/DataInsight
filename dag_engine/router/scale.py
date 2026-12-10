"""数据规模的判定（02_OVERVIEW.md 5.2 节，Q40）：file 节点看文件的大小，sql 节点看查询的预估行数。

任一项超过阈值即为大规模。判断时出错的节点跳过，留给执行阶段报错：取不到信息不应该让路由失败。
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from dag_engine.clients.sql_builder import build_sql
from dag_engine.model import Dag

if TYPE_CHECKING:
    from dag_engine.config import EngineConfig


def judge_scale(dag: Dag, config: EngineConfig) -> tuple[bool, list[str]]:
    """返回数据是否属于大规模，以及得出这个结论的依据。"""
    evidence: list[str] = []
    for node in dag:
        try:
            if node.type == "file" and config.files is not None:
                size = config.files.size(node.params["path"])
                if size > config.large_file_bytes:
                    evidence.append(f"节点 {node.id} 的文件有 {size} 字节，超过 {config.large_file_bytes}")
            elif node.type == "sql" and not node.is_multi_table_sql:
                warnings: list[str] = []
                rows = config.qe.estimate(build_sql(node.params, table_map=config.table_map, warnings=warnings))
                if rows > config.large_sql_rows:
                    evidence.append(f"节点 {node.id} 的查询约有 {rows} 行，超过 {config.large_sql_rows}")
        except Exception:  # noqa: BLE001 - 规模判定失败不等于 DAG 不能执行
            continue
    return bool(evidence), evidence


__all__ = ["judge_scale"]
