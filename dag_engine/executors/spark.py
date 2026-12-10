"""Spark 执行器（05_SPARK_ENGINE.md）：把 DAG 改写成 pipeline，交给 pipelinemgr 执行。

执行过程：
1. 准备数据。逐个取回数据源节点的数据，上传为数据集。
2. 改写 DAG。数据源节点对应数据集，python 节点对应一个算子步骤，
   关联多张逻辑表的 sql 节点对应一个 SQL 步骤。
3. 下发 pipeline。引擎把 pipeline 交给 pipelinemgr，每个步骤执行时产生这个节点的事件。
4. 取回结果，等待同步。DataCube 把结果同步到右侧的 HOFS。
5. 写入结果。sink 的各项输出写入 HOFS 对应的结果存储。
"""

from __future__ import annotations

from typing import Any, Mapping

import pandas as pd

from dag_engine.clients.pipeline_manager import Lookup
from dag_engine.clients.sql_builder import build_sql
from dag_engine.errors import DagError, UnsupportedNode
from dag_engine.executors.base import BaseExecutor, Output
from dag_engine.model import NODE_TYPES, Dag, Node
from dag_engine.runtime.context import EventEmitter, deref


class SparkExecutor(BaseExecutor):
    name = "spark"
    supports = NODE_TYPES
    supports_pipeline = True
    priority = 30
    scale = "large"
    description = "把 DAG 改写成 pipeline 交给 pipelinemgr，适合大规模数据"

    def _begin(self, dag: Dag, run_id: str | None) -> None:
        super()._begin(dag, run_id)
        self._nodes = {node.id: node for node in dag}
        self._columns: dict[str, list[list[str]]] = {}     # 多表关联节点：每张数据集的列名

    def run(self, dag: Dag, events: EventEmitter, run_id: str | None = None) -> dict[str, Output]:
        self._begin(dag, run_id)
        lookup: Lookup = lambda ref: self.config.datasets.get(ref.node_id)  # noqa: E731
        for node in dag:
            if node.is_source:
                self._guarded(node, events, lambda node=node: self._prepare(node, events))
        pipeline = self._rewrite(dag)
        events.emit("pipeline_submit", pipeline=pipeline)
        if self.config.pipelines is None:
            raise DagError("没有配置 pipelinemgr，无法执行 pipeline", code="PIPELINE_UNAVAILABLE")
        results = self.config.pipelines.run(
            pipeline, lookup, on_step=lambda step, execute: self._guarded(self._nodes[step["id"]], events, execute))
        self._lookup = lambda ref: deref(ref, results[ref.node_id])
        sink = dag.sink
        return self._guarded(sink, events, lambda: self._finish(sink, events))

    # ------------------------------------------------------------- 1. 准备数据

    def _prepare(self, node: Node, events: EventEmitter) -> Any:
        """取回一个数据源节点的数据并上传为数据集。多表关联的 sql 节点，每张表各上传一个数据集。"""
        if not node.is_multi_table_sql:
            return self._upload(node.id, self.execute(node, None, events), events)
        tables = node.params["table"]
        columns = []
        for index, table in enumerate(tables, 1):
            warnings: list[str] = []
            sql = build_sql({"table": table}, table_map=self.config.table_map, warnings=warnings)
            frame = self._query(node, events, sql, warnings, table=table)
            columns.append([str(column) for column in frame.columns])
            self._upload(self._dataset(node.id, index), frame, events)
        self._columns[node.id] = columns
        return None

    def _upload(self, name: str, frame: pd.DataFrame, events: EventEmitter) -> str:
        self.config.datasets.put(name, frame)
        events.emit("dataset_upload", dataset=name, rows=int(len(frame)))
        return name

    @staticmethod
    def _dataset(node_id: str, index: int) -> str:
        return f"{node_id}__{index}"

    # ------------------------------------------------------------- 2. 改写 DAG

    def _rewrite(self, dag: Dag) -> dict:
        """把 DAG 改写成 pipeline（sdd/design.md 第 7 节）。数据源节点的数据集是 pipeline 的输入。"""
        steps = []
        for node in dag:
            if node.type == "python":
                steps.append({"id": node.id, "subtask": node.subtask, "kind": "operator", "operator": node.operator,
                              "inputs": [str(ref) for ref in node.inputs],
                              "merge": dict(node.merge) if node.merge else None, "params": dict(node.params)})
            elif node.is_multi_table_sql:
                tables = node.params["table"]
                steps.append({"id": node.id, "subtask": node.subtask, "kind": "sql",
                              "tables": [self._dataset(node.id, index) for index in range(1, len(tables) + 1)],
                              "sql": build_sql(self._qualified(node.params, self._columns.get(node.id, [])), warnings=[],
                                               table_map={table: f"t{index}" for index, table in enumerate(tables)})})
            elif not node.is_source and node.type != "sink":
                raise UnsupportedNode(f"无法把节点 {node.id} 改写成 pipeline 的步骤",
                                      node_id=node.id, subtask=node.subtask)
        return {"name": dag.name, "steps": steps}

    @staticmethod
    def _qualified(params: Mapping[str, Any], columns: list[list[str]]) -> dict:
        """SQL 步骤在多张数据表上执行，不带表名前缀的列名会有歧义。按各张数据集的实际列名补上它所在的表。"""
        def prefix(name: str) -> str:
            if "." in name or name == "*":
                return name
            owners = [f"t{index}" for index, names in enumerate(columns) if name in names]
            return f"{owners[0]}.{name}" if owners else name

        result = dict(params)
        if result.get("columns"):
            result["columns"] = [prefix(column) for column in result["columns"]]
        if result.get("timeRange"):
            result["timeRange"] = {**result["timeRange"], "timestamp": prefix(result["timeRange"]["timestamp"])}
        if result.get("filter", {}).get("conditions"):
            result["filter"] = {**result["filter"], "conditions": [{**c, "name": prefix(c["name"])} for c in result["filter"]["conditions"]]}
        return result

    # ------------------------------------------------------------- 4、5. 同步并写入结果

    def _finish(self, sink: Node, events: EventEmitter) -> dict[str, Output]:
        values = {ref.output_name: self._lookup(ref) for ref in sink.inputs}
        if self.config.sync is None:
            raise DagError("没有配置结果同步的方式，无法输出 Spark 执行器的结果", code="SYNC_UNAVAILABLE")
        report = self.config.sync.sync(values, self.run_id)
        events.emit("sync_done", **report)
        return self.write_outputs(sink, self._lookup, self.config.store(self.name))


__all__ = ["SparkExecutor"]
