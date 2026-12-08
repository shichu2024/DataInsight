"""执行上下文、事件和节点执行时共用的小工具。"""

from __future__ import annotations

import itertools
import os
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable

import pandas as pd

from dag_engine.errors import DagError
from dag_engine.model import Dag, Ref


# ---------------------------------------------------------------- 执行上下文

class ExecutionContext:
    """保存每个节点的输出，并解析节点之间的引用。

    解析 DAG 时统计每个节点被哪些下游节点引用。一个节点的输出被全部下游节点取用之后就从上下文中移除。
    """

    def __init__(self, dag: Dag) -> None:
        self._values: dict[str, Any] = {}
        # 每个上游节点还有哪些下游节点没有取用它的输出
        self._consumers: dict[str, list[str]] = {}
        for node in dag:
            for upstream in {ref.node_id for ref in node.references}:
                self._consumers.setdefault(upstream, []).append(node.id)

    def put(self, node_id: str, value: Any) -> None:
        self._values[node_id] = value

    def get(self, ref: Ref) -> Any:
        """解析引用：${节点id} 取完整的输出，${节点id.路径} 沿路径取值。"""
        if ref.node_id not in self._values:
            raise DagError(f"引用 {ref} 取不到上游的输出", code="REF_UNAVAILABLE")
        return deref(ref, self._values[ref.node_id])

    def consume(self, consumer_id: str) -> None:
        """一个下游节点取用了输出之后调用。上游的输出不再有下游需要时，从上下文中移除。"""
        for upstream, consumers in self._consumers.items():
            if consumer_id in consumers:
                consumers.remove(consumer_id)
            if not consumers:
                self._values.pop(upstream, None)

    def __contains__(self, node_id: str) -> bool:
        return node_id in self._values

    def __len__(self) -> int:
        return len(self._values)


def deref(ref: Ref, value: Any) -> Any:
    """沿引用的路径从一个节点的输出中取值。不带路径时返回输出本身。"""
    for key in ref.path:
        if isinstance(value, pd.DataFrame) and key == "data":
            continue                      # api 节点的数据在 data 字段下，表本身就是要取的内容
        if isinstance(value, dict) and key in value:
            value = value[key]
        else:
            names = ", ".join(value) if isinstance(value, dict) else type(value).__name__
            raise DagError(f"引用 {ref} 的路径不存在：上游输出中没有 {key!r}（可用的字段：{names}）",
                           code="REF_PATH")
    return value


def check_size(value: Any, limit: int) -> None:
    """节点之间传递的表不能超过行数上限，超过时报错，不截断（Q26）。"""
    if isinstance(value, pd.DataFrame) and len(value) > limit:
        raise DagError(f"表有 {len(value)} 行，超过上限 {limit}", code="ROW_LIMIT")


# ---------------------------------------------------------------- 事件

@dataclass(frozen=True)
class Event:
    seq: int
    type: str
    time: str
    subtask: str | None = None
    node_id: str | None = None
    data: dict = field(default_factory=dict)

    def to_dict(self) -> dict:
        return {"seq": self.seq, "type": self.type, "time": self.time, "subtask": self.subtask,
                "node_id": self.node_id, "data": self.data}


class EventEmitter:
    """产生事件，并交给订阅的回调函数。回调函数中的异常不会影响执行。"""

    def __init__(self, on_event: Callable[[Event], None] | None = None) -> None:
        self.events: list[Event] = []
        self._lock = threading.Lock()
        self._on_event = on_event

    def emit(self, type_: str, *, subtask: str | None = None, node_id: str | None = None, **data: Any) -> Event:
        event = Event(len(self.events), type_, datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
                      subtask, node_id, data)
        with self._lock:
            self.events.append(event)
        if self._on_event:
            try:
                self._on_event(event)
            except Exception:  # noqa: BLE001 - 订阅方的错误不影响执行
                pass
        return event


# ---------------------------------------------------------------- 多个输入的合并

MERGE_HOWS = ("inner", "left", "right", "outer", "cross", "concat")

def merge_tables(frames: list[pd.DataFrame], merge: dict | None) -> pd.DataFrame:
    """按 merge 把多个输入合并成一张表。merge 的写法：{"how": inner|left|right|outer|cross|concat, "on": [列]}。"""
    if not frames:
        raise DagError("没有输入", code="MERGE")
    if len(frames) == 1:
        return frames[0]
    how = (merge or {}).get("how")
    if how is None:
        raise DagError("有多个输入时必须写 merge", code="MERGE")
    if how == "concat":
        return pd.concat(frames, ignore_index=True)
    if how not in MERGE_HOWS:
        raise DagError(f"merge.how 只能是 {', '.join(MERGE_HOWS)}，收到 {how!r}", code="MERGE")
    result = frames[0]
    for frame in frames[1:]:
        on = list(merge.get("on") or [])
        for column in on:
            for source in (result, frame):
                if column not in source.columns:
                    raise DagError(f"merge.on 中的列 {column!r} 不在上游数据中（可用的列：{', '.join(map(str, source.columns))}）",
                                   code="MISSING_COLUMN", rule="V4")
        if how == "cross":
            result = result.merge(frame, how="cross")
        else:
            result = result.merge(frame, how=how, on=on, suffixes=("", "_y"))
    return result.reset_index(drop=True)


def summarize(value: Any) -> dict:
    """节点输出的大小信息，写进事件中。"""
    if isinstance(value, pd.DataFrame):
        return {"rows": int(len(value)), "columns": [str(c) for c in value.columns]}
    if isinstance(value, dict):
        return {"keys": list(value)}
    return {"type": type(value).__name__}


def elapsed_ms(start: float) -> int:
    return int((time.perf_counter() - start) * 1000)


_ids = itertools.count(1)


def temp_name(prefix: str) -> str:
    return f"{prefix}{next(_ids)}"


def new_run_id() -> str:
    """生成一个运行编号：时间、进程号和序号，可以用作目录名。"""
    return f"run_{datetime.now():%Y%m%d_%H%M%S}_{os.getpid()}_{next(_ids)}"
