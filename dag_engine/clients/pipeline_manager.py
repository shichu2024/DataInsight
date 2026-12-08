"""Spark 执行器对接的外部组件（Q70）：数据集存储、pipelinemgr、DataCube 的结果同步。

三者都是接口，当前项目各有一个进程内的替身。替身与真实组件的差别只在"数据放在哪里、由谁执行"，
所以 Spark 执行器的流程（取数、上传数据集、改写 pipeline、下发、等待同步、写入结果）在替身上可以完整走通。
"""

from __future__ import annotations

import json
import sqlite3
from contextlib import closing
from pathlib import Path
from typing import Any, Callable, Protocol

import pandas as pd

from dag_engine.clients.result_store import check_name, to_json_text
from dag_engine.dsl.refs import parse_ref
from dag_engine.errors import DagError
from dag_engine.model import Ref
from dag_engine.runtime.context import check_size, deref
from dag_engine.runtime.registry import OperatorRegistry
from dag_engine.runtime.runner import run_python

Lookup = Callable[[Ref], Any]
# 每开始执行 pipeline 中的一个步骤，替身调用一次这个函数：传入步骤和"执行这个步骤的函数"
OnStep = Callable[[dict, Callable[[], Any]], Any]


class DatasetStore(Protocol):
    """左侧 HDFS 中的数据集。"""

    def put(self, name: str, value: pd.DataFrame) -> str: ...

    def get(self, name: str) -> pd.DataFrame: ...

    def names(self) -> list[str]: ...


class PipelineManager(Protocol):
    """pipelinemgr：接收引擎改写好的 pipeline 并执行。"""

    def run(self, pipeline: dict, lookup: Lookup, on_step: OnStep | None = None) -> dict[str, Any]: ...


class ResultSync(Protocol):
    """DataCube：把左侧 HDFS 中的计算结果同步到右侧 HOFS。"""

    def sync(self, outputs: dict[str, Any], run_id: str) -> dict: ...


# ---------------------------------------------------------------- 数据集

class InMemoryDatasetStore:
    name = "memory"

    def __init__(self) -> None:
        self._items: dict[str, pd.DataFrame] = {}

    def put(self, name: str, value: pd.DataFrame) -> str:
        if not isinstance(value, pd.DataFrame):
            raise DagError(f"数据集 {name} 不是一张表", code="DATASET_KIND")
        self._items[name] = value.reset_index(drop=True)
        return name

    def get(self, name: str) -> pd.DataFrame:
        if name not in self._items:
            raise DagError(f"数据集 {name} 不存在", code="DATASET_NOT_FOUND")
        return self._items[name]

    def names(self) -> list[str]:
        return sorted(self._items)


class LocalDatasetStore:
    """本地目录中的数据集，每个数据集一个 CSV 文件。当前项目用它代替 HDFS。"""

    name = "local"

    def __init__(self, root: str | Path) -> None:
        self.root = Path(root)

    def path(self, name: str) -> Path:
        return self.root / f"{check_name(name, '数据集')}.csv"

    def put(self, name: str, value: pd.DataFrame) -> str:
        if not isinstance(value, pd.DataFrame):
            raise DagError(f"数据集 {name} 不是一张表", code="DATASET_KIND")
        target = self.path(name)
        target.parent.mkdir(parents=True, exist_ok=True)
        try:
            value.to_csv(target, index=False, encoding="utf-8")
        except OSError as exc:
            raise DagError(f"上传数据集 {name} 失败：{exc}", code="DATASET_UPLOAD") from exc
        return name

    def get(self, name: str) -> pd.DataFrame:
        target = self.path(name)
        if not target.is_file():
            raise DagError(f"数据集 {name} 不存在", code="DATASET_NOT_FOUND")
        return pd.read_csv(target, encoding="utf-8")

    def names(self) -> list[str]:
        return sorted(path.stem for path in self.root.glob("*.csv")) if self.root.is_dir() else []


# ---------------------------------------------------------------- pipelinemgr 的替身

class InProcessPipelineManager:
    """pipelinemgr 的替身：在引擎进程内按步骤的顺序执行 pipeline。

    pipeline 的格式见 sdd/design.md 第 7 节。`operator` 步骤在进程内运行算子，
    `sql` 步骤把各个数据集装进一个内存数据库后执行 SQL，相当于由集群完成多张表的关联。
    步骤的结果通过 lookup 提供给后面的步骤。
    """

    name = "in_process"

    def __init__(self, registry: OperatorRegistry | None = None, max_table_rows: int = 100000) -> None:
        self.registry = registry
        self.max_table_rows = max_table_rows

    def run(self, pipeline: dict, lookup: Lookup, on_step: OnStep | None = None) -> dict[str, Any]:
        results: dict[str, Any] = {}

        def find(ref: Ref) -> Any:
            if ref.node_id in results:
                return deref(ref, results[ref.node_id])
            return lookup(ref)

        for step in pipeline.get("steps") or []:
            execute = lambda step=step: self.run_step(step, find)  # noqa: E731 - 绑定当前步骤
            results[step["id"]] = on_step(step, execute) if on_step else execute()
        return results

    def run_step(self, step: dict, lookup: Lookup) -> Any:
        kind = step.get("kind")
        try:
            if kind == "operator":
                inputs = [lookup(parse_ref(ref)) for ref in step.get("inputs") or []]
                return run_python(step["operator"], inputs, step.get("merge"), step.get("params") or {},
                                  lookup=lookup, registry=self.registry, max_table_rows=self.max_table_rows)
            if kind == "sql":
                return self._sql(step, lookup)
        except DagError as exc:
            raise DagError(exc.message, code=exc.code, node_id=step.get("id"), rule=exc.rule) from exc
        raise DagError(f"pipeline 步骤 {step.get('id')!r} 无法执行：未知的步骤类型 {kind!r}", code="PIPELINE_STEP",
                       node_id=step.get("id"))

    def _sql(self, step: dict, lookup: Lookup) -> pd.DataFrame:
        if self.registry is None:
            raise DagError("没有配置算子注册表", code="PIPELINE_CONFIG")
        frames = []
        for name in step.get("tables") or []:
            frame = lookup(Ref(name))
            if not isinstance(frame, pd.DataFrame):
                raise DagError(f"数据集 {name} 不是一张表", code="DATASET_KIND", node_id=step.get("id"))
            frames.append(frame)
        try:
            with closing(sqlite3.connect(":memory:")) as conn:
                for index, frame in enumerate(frames):
                    frame.to_sql(f"t{index}", conn, index=False)
                cursor = conn.execute(step["sql"])
                result = pd.DataFrame(cursor.fetchall(), columns=[column[0] for column in cursor.description])
        except sqlite3.Error as exc:
            raise DagError(f"pipeline 执行 SQL 失败：{exc}", code="QE_FAILED", node_id=step.get("id")) from exc
        check_size(result, self.max_table_rows)
        return result


# ---------------------------------------------------------------- DataCube 的替身

class CopySync:
    """DataCube 的替身：把计算结果复制到同步目录（相当于右侧的 HOFS），并返回同步报告。"""

    name = "copy"

    def __init__(self, directory: str | Path) -> None:
        self.directory = Path(directory)

    def sync(self, outputs: dict[str, Any], run_id: str) -> dict:
        target = self.directory / check_name(run_id, "运行编号")
        target.mkdir(parents=True, exist_ok=True)
        synced = []
        try:
            for name, value in outputs.items():
                if isinstance(value, pd.DataFrame):
                    value.to_csv(target / f"{check_name(name, '输出')}.csv", index=False, encoding="utf-8")
                else:
                    (target / f"{check_name(name, '输出')}.json").write_text(to_json_text(value), encoding="utf-8")
                synced.append(name)
        except OSError as exc:
            raise DagError(f"同步结果失败：{exc}", code="SYNC_FAILED") from exc
        return {"synced": synced, "location": str(target)}


class NullSync:
    """不同步任何内容。用于不关心同步结果的场合。"""

    name = "none"

    def sync(self, outputs: dict[str, Any], run_id: str) -> dict:
        return {"synced": [], "location": None}


def pipeline_text(pipeline: dict) -> str:
    """pipeline 的文本形式，写入日志和事件。"""
    return json.dumps(pipeline, ensure_ascii=False, indent=2, default=str)


__all__ = ["DatasetStore", "PipelineManager", "ResultSync", "OnStep", "InMemoryDatasetStore", "LocalDatasetStore",
           "InProcessPipelineManager", "CopySync", "NullSync", "pipeline_text"]
