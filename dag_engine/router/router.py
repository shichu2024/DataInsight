"""动态路由：为整个 DAG 选择一个执行器（02_OVERVIEW.md 第 5 节，06_ROUTING.md）。

三步：能力过滤 → 规模比较 → 按先后选择。这里只有算法，有哪些执行器、它们的先后和各自适合的规模
都来自执行器注册表和路由规则。结论中带有每个执行器被排除的原因。
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Callable

from dag_engine.errors import RouteError
from dag_engine.executors.registry import ExecutorRegistry, ExecutorSpec
from dag_engine.model import NODE_TYPES, Dag
from dag_engine.router.rules import RoutingRules

# 被排除的原因中对各种内容的叫法
_LABEL = {node_type: f" {node_type} 节点" for node_type in NODE_TYPES}
_LABEL.update({"pipeline": " pipeline 子任务", "sql_multi": "多张逻辑表关联的 sql 节点"})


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
    priority: tuple[str, ...] = ()       # 参与路由的执行器及其先后顺序

    def to_dict(self) -> dict:
        return {"engine": self.engine, "candidates": list(self.candidates),
                "rejected": [{"engine": r.engine, "reason": r.reason} for r in self.rejected],
                "large_scale": self.large_scale, "evidence": list(self.evidence),
                "priority": list(self.priority)}


def unsupported_of(dag: Dag, spec: ExecutorSpec) -> tuple[str, str] | None:
    """执行器不能处理的内容在 DAG 中第一次出现的位置。都能处理时返回 None。"""
    for sub in dag.subtasks:
        if sub.pipeline and not spec.supports_pipeline:
            return "pipeline", f"子任务 {sub.name}"
        for node in sub.nodes:
            if node.type == "sql" and node.is_multi_table_sql and not spec.supports_multi_table_sql:
                return "sql_multi", f"节点 {node.id}"
            if node.type not in spec.supports:
                return node.type, f"节点 {node.id}"
    return None


def route(dag: Dag, executors: ExecutorRegistry, rules: RoutingRules | None = None,
          judge: Callable[[Dag], tuple[bool, list[str]]] | None = None) -> RouteDecision:
    """为 DAG 选出一个执行器。`judge` 用来判断数据规模，只在候选执行器适合的规模不同时才会调用。

    没有给出 `judge` 时按数据规模不大处理。
    """
    rules = rules or RoutingRules()
    enabled = executors.enabled(rules)
    candidates: list[ExecutorSpec] = []
    rejected: list[Rejection] = []
    for spec in enabled:
        blocker = unsupported_of(dag, spec)
        if blocker is None:
            candidates.append(spec)
        else:
            rejected.append(Rejection(spec.name, f"{blocker[1]} 含有{_LABEL[blocker[0]]}，{spec.name} 执行器不支持"))
    names = tuple(spec.name for spec in enabled)
    if not candidates:
        raise RouteError("没有可以处理这个 DAG 的执行器：" + "；".join(f"{r.engine}：{r.reason}" for r in rejected)
                         or "没有注册执行器")
    large_scale, evidence = _compare_scale(dag, candidates, rules, judge)
    unsuitable = "small" if large_scale else "large"
    kept = [spec for spec in candidates if scale_of(spec, rules) != unsuitable]
    if kept:       # 排除之后一个不剩时不排除，例如数据规模无法判断而只剩适合大规模的执行器
        for spec in candidates:
            if scale_of(spec, rules) == unsuitable:
                reason = (f"数据规模较大，交给{'、'.join(s.name for s in kept)} 执行器：" + "；".join(evidence)
                          if large_scale else "数据规模不大，按优先级选用前面的执行器")
                rejected.append(Rejection(spec.name, reason))
        candidates = kept
    return RouteDecision(candidates[0].name, tuple(spec.name for spec in candidates), tuple(rejected),
                         large_scale, tuple(evidence), names)


def scale_of(spec: ExecutorSpec, rules: RoutingRules) -> str:
    """执行器适合的规模：规则里写了就以规则为准，否则按执行器的声明。"""
    return rules.scale.get(spec.name, spec.scale)


def _compare_scale(dag: Dag, candidates: list[ExecutorSpec], rules: RoutingRules,
                   judge: Callable[[Dag], tuple[bool, list[str]]] | None) -> tuple[bool, list[str]]:
    """判断数据规模。只在判断结果会改变选中的执行器时才调用 `judge`，其余情况按规模不大处理。

    排在第一位的执行器不受规模影响时（它适合任意规模），后面的执行器无论怎么排除都排不到它前面，不必判断。
    """
    first = scale_of(candidates[0], rules)
    if first == "any" or all(scale_of(spec, rules) == first for spec in candidates[1:]):
        return False, []
    return judge(dag) if judge else (False, [])


__all__ = ["Rejection", "RouteDecision", "unsupported_of", "route"]
