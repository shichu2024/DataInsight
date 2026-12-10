"""执行器的骨架：按键的顺序逐个子任务执行，节点按书写顺序执行，每个节点经过同样的五步。

各个执行器共用的内容都在这里：
- 事件的产生：子任务开始和结束、节点开始、成功、失败，以及执行过程中的附加信息（生成的 SQL、告警）；
- 数据源节点的取数：sql、file、api；
- sink 节点写出结果。

从外部接入一个执行器时继承这个类：用类属性声明它能够处理什么（06_ROUTING.md 第 3 节），路由据此选择执行器，
不需要实例化它；自己特有的节点写成 `_run_<节点类型>` 方法。
"""

from __future__ import annotations

import time
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Callable, Mapping, NoReturn

import pandas as pd

if TYPE_CHECKING:
    from dag_engine.config import EngineConfig

from dag_engine.clients.pipeline_manager import Lookup
from dag_engine.clients.result_store import ResultStore, preview
from dag_engine.clients.sql_builder import build_sql
from dag_engine.errors import DagError, ExecutionError, NodeError, UnsupportedNode
from dag_engine.model import NODE_TYPES, Dag, Node, Ref
from dag_engine.runtime.context import EventEmitter, ExecutionContext, check_size, elapsed_ms, new_run_id, summarize


@dataclass(frozen=True)
class Output:
    """sink 的一项输出。"""

    name: str
    kind: str            # table 或 object
    location: str        # 在结果存储中的位置
    rows: int | None = None
    columns: list[str] | None = None
    preview: list[dict] | None = None
    value: Any = None    # 输出的内容（进程内使用，不写入接口的返回）

    def to_dict(self) -> dict:
        return {"name": self.name, "kind": self.kind, "location": self.location, "rows": self.rows,
                "columns": self.columns, "preview": self.preview}


class BaseExecutor:
    """执行器共用的执行流程。子类声明自己支持的节点，并实现自己特有的节点。"""

    # 路由据以选择执行器的声明（06_ROUTING.md 第 3 节）
    name = "base"
    supports: tuple[str, ...] = ()       # 支持的节点类型
    supports_pipeline = False            # 是否支持 pipeline 子任务
    supports_multi_table_sql = True      # 是否支持关联多张逻辑表的 sql 节点
    priority = 100                       # 候选执行器的先后顺序，数值小的排在前面
    scale = "any"                        # 适合的数据规模：any 不限，small 只适合小规模，large 适合大规模
    description = ""                     # 一句说明，出现在清单里

    def __init__(self, config: EngineConfig) -> None:
        self.config = config
        self.run_id = ""
        self._counts: dict[str, list[int]] = {}    # 每个子任务：[节点数, 已开始的节点数, 已结束的节点数]
        self._pipelines: dict[str, bool] = {}

    # ------------------------------------------------------------- 执行流程

    def _begin(self, dag: Dag, run_id: str | None) -> None:
        self.run_id = run_id or new_run_id()
        self._counts = {sub.name: [len(sub.nodes), 0, 0] for sub in dag.subtasks}
        self._pipelines = {sub.name: sub.pipeline for sub in dag.subtasks}

    def run(self, dag: Dag, events: EventEmitter, run_id: str | None = None) -> dict[str, Output]:
        """逐个子任务、逐个节点执行，返回 sink 的各项输出。任何一个节点出错时停止，抛出 ExecutionError。"""
        self._begin(dag, run_id)
        ctx = ExecutionContext(dag)
        for node in dag:
            value = self._guarded(node, events, lambda node=node: self.execute(node, ctx, events))
            ctx.put(node.id, value)
            ctx.consume(node.id)
        return ctx.get(Ref(dag.sink.id))

    def _guarded(self, node: Node, events: EventEmitter, action: Callable[[], Any]) -> Any:
        """执行一个节点，产生它的事件。子任务的开始和结束事件也在这里产生。"""
        self._enter(node, events)
        events.emit("node_start", subtask=node.subtask, node_id=node.id, node_type=node.type)
        timer = time.perf_counter()
        try:
            value = action()
        except DagError as exc:
            self._fail(node, exc, events, timer)
        except Exception as exc:  # noqa: BLE001 - 节点内的任何异常都转成带位置的节点错误
            self._fail(node, exc, events, timer)
        events.emit("node_ok", subtask=node.subtask, node_id=node.id, elapsed_ms=elapsed_ms(timer),
                    **summarize(value))
        self._leave(node, events)
        return value

    def _enter(self, node: Node, events: EventEmitter) -> None:
        counts = self._counts[node.subtask]
        counts[1] += 1
        if counts[1] == 1:
            events.emit("subtask_start", subtask=node.subtask, pipeline=self._pipelines[node.subtask])

    def _leave(self, node: Node, events: EventEmitter) -> None:
        counts = self._counts[node.subtask]
        counts[2] += 1
        if counts[2] == counts[0]:
            events.emit("subtask_end", subtask=node.subtask)

    def _fail(self, node: Node, error: BaseException, events: EventEmitter, timer: float) -> NoReturn:
        if isinstance(error, NodeError):
            err = error
        elif isinstance(error, DagError):
            err = NodeError(error.message, node_id=node.id, subtask=node.subtask, code=error.code)
            err.rule = error.rule
        else:
            err = NodeError(f"{type(error).__name__}: {error}", node_id=node.id, subtask=node.subtask, cause=error)
        events.emit("node_error", subtask=node.subtask, node_id=node.id, code=err.code, message=err.message,
                    elapsed_ms=elapsed_ms(timer))
        raise ExecutionError(err) from error

    def _emit(self, events: EventEmitter, node: Node, type_: str, **data: Any) -> None:
        events.emit(type_, subtask=node.subtask, node_id=node.id, **data)

    def execute(self, node: Node, ctx: ExecutionContext, events: EventEmitter) -> Any:
        """执行一个节点，返回它的输出。不支持的节点抛出 UnsupportedNode。"""
        handler = getattr(self, f"_run_{node.type}", None)
        unsupported = node.type not in self.supports or handler is None
        unsupported |= self._pipelines[node.subtask] and not self.supports_pipeline
        if unsupported:
            raise UnsupportedNode(f"{self.name} 执行器不支持 {node.type} 节点", node_id=node.id, subtask=node.subtask)
        return handler(node, ctx, events)

    # ------------------------------------------------------------- 数据源节点

    def _run_sql(self, node: Node, ctx: ExecutionContext, events: EventEmitter) -> pd.DataFrame:
        if node.is_multi_table_sql:
            raise UnsupportedNode("这个执行器不支持关联多张逻辑表的 sql 节点", node_id=node.id, subtask=node.subtask)
        warnings: list[str] = []
        return self._query(node, events, self._sql_of(node, self.config.table_map, warnings), warnings)

    @staticmethod
    def _sql_of(node: Node, table_map, warnings: list[str]) -> str:
        return build_sql(node.params, table_map=table_map, warnings=warnings)

    def _query(self, node: Node, events: EventEmitter, sql: str, warnings: list[str] = (), *,
               table: str | None = None) -> pd.DataFrame:
        """把 SQL 交给 QE，取回一张表。SQL 和组装时产生的告警写进事件。多表关联的节点逐张取数，`table` 是这次取的表。"""
        for text in warnings:
            self._emit(events, node, "node_warning", message=text)
        self._emit(events, node, "node_detail", sql=sql)
        frame = self.config.qe.execute(sql, max_rows=self.config.max_table_rows, routing=self._routing(node.params, table))
        check_size(frame, self.config.max_table_rows)
        return frame

    @staticmethod
    def _routing(params: Mapping[str, Any], table: str | None = None) -> list[dict[str, str]]:
        """sql 节点对应 QE 的 routingPolicy：数据源是节点里写的逻辑表名，另外带上数据粒度。"""
        name = table or params.get("table")
        policy: dict[str, str] = {}
        if isinstance(name, str) and name:
            policy["dataSourceName"] = name
        if params.get("dataGranularity"):
            policy["dataGranularity"] = str(params["dataGranularity"])
        return [policy] if policy else []

    def _run_file(self, node: Node, ctx: ExecutionContext, events: EventEmitter) -> pd.DataFrame:
        if self.config.files is None:
            raise DagError("没有配置文件读取器，无法读取 file 节点", code="FILE_UNAVAILABLE")
        params = node.params
        return self.config.files.read(params["path"], params.get("format"), params.get("limit"))

    def _run_api(self, node: Node, ctx: ExecutionContext, events: EventEmitter) -> pd.DataFrame:
        if self.config.api is None:
            raise DagError("没有配置接口服务的基地址，无法调用 api 节点", code="API_UNAVAILABLE")
        params = node.params
        return self.config.api.read(params.get("method", "GET"), params["url"], params.get("body"), params.get("columns"))

    # ------------------------------------------------------------- sink 节点

    def _run_sink(self, node: Node, ctx: ExecutionContext, events: EventEmitter) -> dict[str, Output]:
        return self.write_outputs(node, ctx.get, self.config.store(self.name))

    def write_outputs(self, sink: Node, lookup: Lookup, store: ResultStore) -> dict[str, Output]:
        """把 sink 的每项输入写入结果存储。不带输出路径的输入，输出的名称是 data。"""
        outputs = {}
        for ref in sink.inputs:
            value = lookup(ref)
            table = isinstance(value, pd.DataFrame)
            outputs[ref.output_name] = Output(
                ref.output_name, "table" if table else "object", store.write(self.run_id, ref.output_name, value),
                rows=int(len(value)) if table else None,
                columns=[str(c) for c in value.columns] if table else None,
                preview=preview(value, self.config.preview_rows), value=value)
        return outputs


__all__ = ["BaseExecutor", "Output", "NODE_TYPES"]
