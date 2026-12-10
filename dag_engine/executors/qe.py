"""QE 执行器（03_QE_ENGINE.md）：只做查询，不做算子计算。

DAG 中只有读取单张逻辑表的 sql 节点和 sink 节点。每个 sql 节点组装成一条 SQL 交给 QE，
sink 节点把各项结果写入 HDFS 对应的结果存储。
"""

from __future__ import annotations

from dag_engine.executors.base import BaseExecutor


class QeExecutor(BaseExecutor):
    name = "qe"
    supports = ("sql", "sink")
    supports_multi_table_sql = False
    priority = 10
    scale = "any"
    description = "只做查询，不做算子计算"


__all__ = ["QeExecutor"]
