"""动态路由：为整个 DAG 选择一个执行器（02_OVERVIEW.md 第 5 节）。

三步：能力过滤 → 规模判定 → 按优先级选择（QE、Local、Spark）。结论中带有每个执行器被排除的原因。
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Iterable

from dag_engine.errors import RouteError
from dag_engine.model import Dag, Node

ENGINES = ("qe", "local", "spark")

# 每个执行器不能处理的节点特征
_UNSUPPORTED = {
    "qe": ("python", "file", "api", "pipeline", "sql_multi"),
    "local": ("pipeline", "sql_multi"),
    "spark": (),
}


@dataclass(frozen=True)
class Rejection:
    engine: str
    reason: str


@dataclass(frozen=True)
class RouteDecision:
    engine: str
    candidates: tuple[str, ...]
    rejected: tuple[Rejection, ...]
    large_scale: bool
    evidence: tuple[str, ...]

    def to_dict(self) -> dict:
        return {"engine": self.engine, "candidates": list(self.candidates),
                "rejected": [{"engine": r.engine, "reason": r.reason} for r in self.rejected],
                "large_scale": self.large_scale, "evidence": list(self.evidence),
                "priority": list(ENGINES)}


def _feature(node: Node, pipeline: bool) -> str | None:
    if pipeline:
        return "pipeline"
    if node.type == "python":
        return "python"
    if node.type == "file":
        return "file"
    if node.type == "api":
        return "api"
    if node.is_multi_table_sql:
        return "sql_multi"
    return None


def _blockers(dag: Dag) -> dict[str, tuple[str, Node | None]]:
    """DAG 中每种特征第一次出现的位置。"""
    found: dict[str, tuple[str, Node | None]] = {}
    for sub in dag.subtasks:
        for node in sub.nodes:
            feature = _feature(node, sub.pipeline)
            if feature and feature not in found:
                found[feature] = (f"子任务 {sub.name}" if feature == "pipeline" else f"节点 {node.id}", node)
    return found


def capable(dag: Dag) -> tuple[str, ...]:
    """通过能力过滤的执行器，按优先级排列。规模判定不在这里做。"""
    blockers = _blockers(dag)
    return tuple(engine for engine in ENGINES if not any(feature in blockers for feature in _UNSUPPORTED[engine]))


def route(dag: Dag, *, large_scale: bool = False, evidence: Iterable[str] = ()) -> RouteDecision:
    blockers = _blockers(dag)
    candidates = list(capable(dag))
    rejected = []
    for engine in ENGINES:
        if engine not in candidates:
            blocking = next(f for f in _UNSUPPORTED[engine] if f in blockers)
            rejected.append(Rejection(engine, f"{blockers[blocking][0]} 含有{_LABEL[blocking]}，{engine} 执行器不支持"))
    if not candidates:
        raise RouteError("没有可以处理这个 DAG 的执行器：" + "；".join(f"{r.engine}：{r.reason}" for r in rejected))
    if "local" in candidates and "spark" in candidates:
        if large_scale:
            candidates.remove("local")
            rejected.append(Rejection("local", "数据规模较大，交给 Spark 执行器：" + "；".join(evidence)))
        else:
            candidates.remove("spark")
            rejected.append(Rejection("spark", "数据规模不大，按优先级选用前面的执行器"))
    return RouteDecision(candidates[0], tuple(candidates), tuple(rejected), large_scale, tuple(evidence))


_LABEL = {"python": " python 节点", "file": " file 节点", "api": " api 节点", "pipeline": " pipeline 子任务",
          "sql_multi": "多张逻辑表关联的 sql 节点"}


__all__ = ["ENGINES", "Rejection", "RouteDecision", "capable", "route"]
