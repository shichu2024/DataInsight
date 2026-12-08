"""校验器：按规则表执行 01_DSL.md 第 8 节的校验规则。

每条规则登记为一个 Rule 对象。校验时执行全部规则，汇总所有的违规项后一次返回。
V1、V2 和字段的结构检查在解析阶段完成（dsl/parser.py）；V4（列名）在节点执行时检查；
V12（chart 的来源）对表型和总结型节点都放行，不会产生违规。
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Callable, Iterable

from dag_engine.model import Dag, Node, SUMMARY, TABLE
from dag_engine.policies import is_path_allowed, is_url_allowed
from dag_engine.runtime.registry import OperatorRegistry

MERGE_HOW = ("inner", "left", "right", "outer", "cross", "concat")


@dataclass(frozen=True)
class Violation:
    rule: str
    message: str
    subtask: str | None = None
    node_id: str | None = None

    def to_dict(self) -> dict:
        return {"rule": self.rule, "message": self.message, "subtask": self.subtask, "node_id": self.node_id}


@dataclass(frozen=True)
class ValidationOptions:
    allowed_file_dirs: tuple[str, ...] = ("data",)
    allowed_api_prefixes: tuple[str, ...] = ()


@dataclass(frozen=True)
class Rule:
    code: str
    description: str
    check: Callable[[Dag, ValidationOptions, OperatorRegistry], Iterable[Violation]]


def _v3(dag: Dag, opt: ValidationOptions, reg: OperatorRegistry):
    for node in dag:
        if node.type != "python":
            continue
        if not reg.has(node.operator or ""):
            yield Violation("V3", f"算子 {node.operator!r} 没有在算子注册表中登记，可用的算子：{', '.join(s.name for s in reg.specs())}",
                            node.subtask, node.id)
            continue
        for message in reg.param_errors(node.operator, dict(node.params)):
            yield Violation("V3", message, node.subtask, node.id)


def _v5(dag: Dag, opt: ValidationOptions, reg: OperatorRegistry):
    for node in dag:
        for ref in node.references:
            target = dag.nodes.get(ref.node_id)
            if target is None:
                yield Violation("V5", f"引用 {ref} 指向的节点不存在", node.subtask, node.id)
            elif target.subtask == node.subtask and target.index >= node.index:
                yield Violation("V5", f"引用 {ref} 指向的节点排在本节点之后，同一个子任务内只能引用排在本节点之前的节点",
                                node.subtask, node.id)


def _v6(dag: Dag, opt: ValidationOptions, reg: OperatorRegistry):
    order = {sub.name: (i, sub) for i, sub in enumerate(dag.subtasks)}
    for node in dag:
        if node.type == "sink":          # sink 节点可以引用它前面任何子任务中任何节点的输出
            continue
        for ref in node.references:
            target = dag.nodes.get(ref.node_id)
            if target is None or target.subtask == node.subtask:
                continue
            index, sub = order[target.subtask]
            if index >= order[node.subtask][0]:
                yield Violation("V6", f"引用 {ref} 指向后面的子任务 {target.subtask}，只能引用前面子任务的结果",
                                node.subtask, node.id)
            elif target is not sub.last:
                yield Violation("V6", f"引用 {ref} 指向子任务 {target.subtask} 内部的中间节点，跨子任务只能引用它的最后一个节点",
                                node.subtask, node.id)


def _v7_v8(dag: Dag, opt: ValidationOptions, reg: OperatorRegistry):
    for node in dag:
        for ref in node.references:
            target = dag.nodes.get(ref.node_id)
            if target is None:
                continue
            if target.kind == SUMMARY:
                if node.type != "sink":
                    yield Violation("V8", f"引用 {ref} 是总结型算子的结果，只能被 sink 节点引用", node.subtask, node.id)
                    continue
                if target.type == "python" and reg.has(target.operator or ""):
                    keys = reg.get(target.operator).output_keys
                    if ref.path and ref.path[0] not in keys:
                        yield Violation("V7", f"引用 {ref} 的输出路径不在算子 {target.operator} 的输出字段中（可用：{', '.join(keys)}）",
                                        node.subtask, node.id)
                continue
            if ref.path:
                if target.type == "api" and ref.path == ("data",):
                    continue
                where = "api 节点只能用 .data 取出数据" if target.type == "api" else "表型节点的输出是一张表，不能带输出路径"
                yield Violation("V7", f"引用 {ref} 带了输出路径：{where}", node.subtask, node.id)
            elif target.type == "sink":
                yield Violation("V9", f"引用 {ref} 指向 sink 节点，sink 节点不能被引用", node.subtask, node.id)


def _v9(dag: Dag, opt: ValidationOptions, reg: OperatorRegistry):
    sink = dag.sink
    if sink is None:
        return
    last = dag.subtasks[-1]
    if sink.subtask != last.name or sink is not last.last:
        yield Violation("V9", "sink 节点必须是最后一个子任务的最后一个节点", sink.subtask, sink.id)
    elif last.pipeline:
        yield Violation("V9", "sink 节点所在的子任务不能是 pipeline 子任务", sink.subtask, sink.id)


def _v10(dag: Dag, opt: ValidationOptions, reg: OperatorRegistry):
    for node in dag:
        for ref in node.references:
            if ref.node_id == node.id:
                yield Violation("V10", f"节点不能引用自己：{ref}", node.subtask, node.id)


def _v11(dag: Dag, opt: ValidationOptions, reg: OperatorRegistry):
    sink = dag.sink
    if sink is None:
        return
    for ref in sink.inputs:
        target = dag.nodes.get(ref.node_id)
        if ref.output_name == "data" and target is not None and target.kind != TABLE:
            yield Violation("V11", f"名称为 data 的输出只能引用一张表，{ref} 不是表型节点的输出", sink.subtask, sink.id)


def _v13(dag: Dag, opt: ValidationOptions, reg: OperatorRegistry):
    for sub in dag.subtasks:
        state: dict[str, int] = {}

        def visit(node: Node) -> Iterable[Violation]:
            state[node.id] = 1
            for ref in node.inputs:
                target = dag.nodes.get(ref.node_id)
                if target is None or target.subtask != sub.name:
                    continue
                if state.get(target.id) == 1:
                    yield Violation("V13", f"子任务 {sub.name} 内存在环路：{node.id} → {target.id}", sub.name, node.id)
                elif state.get(target.id) is None:
                    yield from visit(target)
            state[node.id] = 2

        for node in sub.nodes:
            if state.get(node.id) is None:
                yield from visit(node)


def _v14(dag: Dag, opt: ValidationOptions, reg: OperatorRegistry):
    for node in dag:
        if node.type == "file" and not is_path_allowed(node.params["path"], opt.allowed_file_dirs):
            yield Violation("V14", f"路径 {node.params['path']} 不在允许的目录之内（允许：{', '.join(opt.allowed_file_dirs) or '无'}）",
                            node.subtask, node.id)


def _v15(dag: Dag, opt: ValidationOptions, reg: OperatorRegistry):
    for node in dag:
        if node.type == "api" and not is_url_allowed(node.params["url"], opt.allowed_api_prefixes):
            yield Violation("V15", f"接口地址 {node.params['url']} 不在允许的范围之内（只允许写路径；允许的前缀：{', '.join(opt.allowed_api_prefixes) or '无'}）",
                            node.subtask, node.id)


def _v16(dag: Dag, opt: ValidationOptions, reg: OperatorRegistry):
    sink = dag.sink
    if sink is None:
        return
    matched: dict[str, int] = {name: 0 for name in sink.outputs}
    for ref in sink.inputs:
        name = ref.output_name
        if name not in matched:
            yield Violation("V16", f"输入 {ref} 对应的输出名称是 {name}，没有出现在 outputs 中（{', '.join(sink.outputs)}）",
                            sink.subtask, sink.id)
        else:
            matched[name] += 1
    for name, count in matched.items():
        if count == 0:
            yield Violation("V16", f"输出 {name} 没有对应的输入", sink.subtask, sink.id)
        elif count > 1:
            yield Violation("V16", f"输出 {name} 对应了 {count} 个输入，每项输出只能对应一个输入", sink.subtask, sink.id)


def _v17(dag: Dag, opt: ValidationOptions, reg: OperatorRegistry):
    sinks = [node for node in dag if node.type == "sink"]
    if len(sinks) != 1:
        where = "、".join(f"{node.subtask}/{node.id}" for node in sinks) or "无"
        yield Violation("V17", f"整个 DAG 必须有且只有一个 sink 节点，现在是 {len(sinks)} 个（{where}）")


def _v18(dag: Dag, opt: ValidationOptions, reg: OperatorRegistry):
    for node in dag:
        if node.type != "python":
            continue
        merge = node.merge
        if len(node.inputs) > 1 and merge is None:
            yield Violation("V18", f"节点有 {len(node.inputs)} 个输入，必须写 merge 说明合并方式", node.subtask, node.id)
        elif merge is not None:
            if len(node.inputs) < 2:
                yield Violation("V18", "只有多个输入时才使用 merge", node.subtask, node.id)
            if merge.get("how") not in MERGE_HOW:
                yield Violation("V18", f"merge.how 只能是 {', '.join(MERGE_HOW)}", node.subtask, node.id)
            elif merge.get("how") not in ("concat", "cross") and not (isinstance(merge.get("on"), list) and merge["on"]
                                                                     and all(isinstance(c, str) for c in merge["on"])):
                yield Violation("V18", f"merge.how 为 {merge.get('how')} 时必须用 on 写明关联的列", node.subtask, node.id)


RULES: tuple[Rule, ...] = (
    Rule("V3", "operator 必须在算子注册表中登记，参数符合算子的清单", _v3),
    Rule("V5", "子任务内的引用只能指向同一个子任务中排在本节点之前的节点", _v5),
    Rule("V6", "跨子任务的引用只能指向前面子任务的最后一个节点，sink 节点不受此限", _v6),
    Rule("V7", "被引用的节点必须有相应的输出", _v7_v8),
    Rule("V8", "总结型算子的结果只能被 sink 节点引用", _v7_v8),
    Rule("V9", "sink 节点必须是最后一个子任务的最后一个节点，不能被引用", _v9),
    Rule("V10", "节点不能引用自己", _v10),
    Rule("V11", "名称为 data 的输出只能引用表型节点的输出", _v11),
    Rule("V13", "每个子任务内的节点构成无环 DAG", _v13),
    Rule("V14", "file 节点的路径必须在允许的目录之内", _v14),
    Rule("V15", "api 节点的地址必须在允许的范围之内", _v15),
    Rule("V16", "sink 节点的输入与 outputs 按名称一一对应", _v16),
    Rule("V17", "整个 DAG 中 sink 节点的数量是 1", _v17),
    Rule("V18", "有多个输入的 python 节点必须写 merge", _v18),
)


def validate(dag: Dag, registry: OperatorRegistry, options: ValidationOptions | None = None) -> list[Violation]:
    """执行规则表中的全部规则，返回全部违规项（按规则编号和节点顺序排列）。

    执行前先按算子注册表给 python 节点标上类型；没有登记的算子按表型处理，由 V3 报告。
    """
    opt = options or ValidationOptions()
    dag = registry.apply_kinds(dag)
    violations: list[Violation] = []
    for rule in RULES:
        violations.extend(rule.check(dag, opt, registry))
    return violations


__all__ = ["RULES", "Rule", "ValidationOptions", "Violation", "validate", "MERGE_HOW"]
