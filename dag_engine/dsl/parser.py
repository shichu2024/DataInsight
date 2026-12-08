"""解析器：把 JSON 文本或对象转换成 DAG 模型。这里只检查结构，引用关系和算子由校验器检查。"""

from __future__ import annotations

import json
import re
from typing import Any, Mapping

from dag_engine.errors import DslError
from dag_engine.dsl.refs import find_refs, parse_ref
from dag_engine.model import Dag, Node, Subtask

_ID = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_FORMATS = ("csv", "json", "jsonl", "parquet")
_METHODS = ("GET", "POST", "PUT", "PATCH")
_JOIN_TYPES = ("inner", "left", "right")

# 每种节点允许出现的字段：必填和可选。表以外的字段一律拒绝（D6）。
_FIELDS: dict[str, tuple[frozenset[str], frozenset[str]]] = {
    "sql": (frozenset({"params"}), frozenset()),
    "file": (frozenset({"params"}), frozenset()),
    "api": (frozenset({"params"}), frozenset()),
    "python": (frozenset({"operator", "inputs", "params"}), frozenset({"merge"})),
    "sink": (frozenset({"outputs", "inputs"}), frozenset()),
}


def _fail(message: str, subtask: str | None, node_id: str | None = None, rule: str | None = None):
    raise DslError(message, code="DSL_STRUCTURE", subtask=subtask, node_id=node_id, rule=rule)


def _check_fields(obj: Mapping[str, Any], node_type: str, subtask: str, node_id: str | None) -> None:
    required, optional = _FIELDS[node_type]
    keys = set(obj)
    missing = sorted(required - keys)
    unknown = sorted(keys - required - optional - {"id", "type"})
    if missing:
        _fail(f"{node_type} 节点缺少必填字段：{', '.join(missing)}", subtask, node_id)
    if unknown:
        _fail(f"{node_type} 节点出现了不允许的字段：{', '.join(unknown)}", subtask, node_id)


def _is_str_list(value: Any) -> bool:
    return isinstance(value, list) and bool(value) and all(isinstance(v, str) for v in value)


def _check_params(params: Any, node_type: str, subtask: str, node_id: str) -> None:
    if not isinstance(params, dict):
        _fail("params 必须是对象", subtask, node_id)
    unknown = sorted(set(params) - _PARAM_FIELDS[node_type])
    if unknown:
        _fail(f"params 中出现了不允许的字段：{', '.join(unknown)}", subtask, node_id)
    check = _PARAM_CHECKS[node_type]
    if check:
        check(params, subtask, node_id)


_PARAM_FIELDS: dict[str, frozenset[str]] = {
    "sql": frozenset({"table", "columns", "timeRange", "dataGranularity", "filter", "joins"}),
    "file": frozenset({"path", "format", "limit"}),
    "api": frozenset({"url", "method", "body", "columns"}),
}


def _bad(message: str, subtask: str, node_id: str):
    raise DslError(message, code="DSL_PARAM", subtask=subtask, node_id=node_id)


def _check_sql(p: Mapping[str, Any], subtask: str, node_id: str) -> None:
    table = p.get("table")
    if not (isinstance(table, str) and table.strip() or _is_str_list(table)):
        _bad("table 必须是表名，或者多张表时是表名数组", subtask, node_id)
    if "columns" in p and not _is_str_list(p["columns"]):
        _bad("columns 必须是非空的字符串数组", subtask, node_id)
    if "timeRange" in p:
        tr = p["timeRange"]
        if not isinstance(tr, dict) or set(tr) != {"timestamp", "start", "end"} \
                or not all(isinstance(tr[k], str) for k in ("timestamp", "start", "end")):
            _bad("timeRange 必须是对象，包含 timestamp、start、end 三个字符串字段", subtask, node_id)
    if "dataGranularity" in p and not isinstance(p["dataGranularity"], str):
        _bad("dataGranularity 必须是字符串", subtask, node_id)
    if "filter" in p:
        flt = p["filter"]
        if not isinstance(flt, dict) or "conditions" not in flt or not isinstance(flt["conditions"], list) \
                or set(flt) - {"criteria", "conditions"}:
            _bad("filter 必须是对象，包含 conditions 数组，可选 criteria", subtask, node_id)
        if "criteria" in flt and not isinstance(flt["criteria"], str):
            _bad("filter.criteria 必须是字符串", subtask, node_id)
        for cond in flt["conditions"]:
            if not isinstance(cond, dict) or not {"id", "name", "operator"} <= set(cond) or set(cond) - {"id", "name", "operator", "values"} \
                    or not all(isinstance(cond[k], str) for k in ("id", "name", "operator")) \
                    or ("values" in cond and not isinstance(cond["values"], list)):
                _bad("每个条件必须是对象，包含 id、name、operator，可选 values 数组", subtask, node_id)
    if "joins" in p:
        joins = p["joins"]
        if not isinstance(joins, list) or not all(
                isinstance(j, dict) and isinstance(j.get("on"), list) and j["on"] and all(
                    isinstance(pair, list) and len(pair) == 2 and all(isinstance(c, str) for c in pair)
                    for pair in j["on"])
                and j.get("type", "inner") in _JOIN_TYPES and set(j) <= {"on", "type"} for j in joins):
            _bad("joins 的每个元素必须是 {\"on\": [[表.列, 表.列]], \"type\": inner|left|right}", subtask, node_id)


def _check_file(p: Mapping[str, Any], subtask: str, node_id: str) -> None:
    if not isinstance(p.get("path"), str) or not p["path"].strip():
        _bad("path 必须是非空的字符串", subtask, node_id)
    if "format" in p and p["format"] not in _FORMATS:
        _bad(f"format 只能是 {', '.join(_FORMATS)}", subtask, node_id)
    if "limit" in p and (isinstance(p["limit"], bool) or not isinstance(p["limit"], int) or p["limit"] <= 0):
        _bad("limit 必须是正整数", subtask, node_id)


def _check_api(p: Mapping[str, Any], subtask: str, node_id: str) -> None:
    if not isinstance(p.get("url"), str) or not p["url"].strip():
        _bad("url 必须是非空的字符串", subtask, node_id)
    if p.get("method") not in _METHODS:
        _bad(f"method 只能是 {', '.join(_METHODS)}", subtask, node_id)
    if "body" in p and not isinstance(p["body"], (dict, list)):
        _bad("body 必须是对象或数组", subtask, node_id)
    if "columns" in p and not _is_str_list(p["columns"]):
        _bad("columns 必须是非空的字符串数组", subtask, node_id)


_PARAM_CHECKS = {"sql": _check_sql, "file": _check_file, "api": _check_api}


def _parse_inputs(value: Any, subtask: str, node_id: str, field: str):
    if not isinstance(value, list):
        _fail(f"{field} 必须是数组", subtask, node_id)
    refs = []
    for item in value:
        if not isinstance(item, dict) or set(item) != {"ref"}:
            _fail(f"{field} 的每个元素必须写成 {{\"ref\": \"${{...}}\"}}", subtask, node_id, rule="V16")
        try:
            refs.append(parse_ref(item["ref"], where=f"{field} 中的引用"))
        except DslError as exc:
            raise DslError(exc.message, code=exc.code, subtask=subtask, node_id=node_id, rule=exc.rule) from None
    return tuple(refs)


def _parse_node(raw: Any, subtask: str, pipeline: bool, index: int) -> Node:
    if not isinstance(raw, dict):
        _fail("节点必须是对象", subtask, None)
    node_id = raw.get("id")
    if not isinstance(node_id, str) or not _ID.match(node_id):
        _fail("节点的 id 必须由字母、数字、下划线组成，且不以数字开头", subtask)
    node_type = raw.get("type")
    if node_type not in _FIELDS:
        raise DslError(f"节点的 type 只能是 sql、file、api、python、sink 之一，现在是 {node_type!r}",
                       code="DSL_STRUCTURE", subtask=subtask, node_id=node_id, rule="V2")
    _check_fields(raw, node_type, subtask, node_id)
    if pipeline and node_type == "sink":
        raise DslError("pipeline 子任务中不能有 sink 节点", code="DSL_STRUCTURE", subtask=subtask,
                       node_id=node_id, rule="V9")
    if node_type in _PARAM_CHECKS:
        _check_params(raw["params"], node_type, subtask, node_id)
    if node_type == "python":
        if not isinstance(raw["params"], dict):
            _fail("params 必须是对象", subtask, node_id)
        if not isinstance(raw["operator"], str) or not raw["operator"].strip():
            _fail("operator 必须是非空的字符串", subtask, node_id)
        if "merge" in raw and not isinstance(raw["merge"], dict):
            _fail("merge 必须是对象", subtask, node_id, rule="V18")
    if node_type == "sink":
        outputs = raw["outputs"]
        if not _is_str_list(outputs) or len(set(outputs)) != len(outputs):
            _fail("outputs 必须是不重复的字符串数组", subtask, node_id)
    inputs = _parse_inputs(raw["inputs"], subtask, node_id, "inputs") if "inputs" in raw else ()
    param_refs = tuple(find_refs(raw.get("params", {})))
    return Node(id=node_id, type=node_type, subtask=subtask, index=index, raw=raw, inputs=inputs,
                param_refs=param_refs, kind="table")


def _parse_subtask(name: str, value: Any) -> Subtask:
    if isinstance(value, list):
        pipeline, nodes = False, value
    elif isinstance(value, dict) and set(value) == {"pipeline", "nodes"} and value["pipeline"] is True:
        pipeline, nodes = True, value["nodes"]
    else:
        _fail("子任务必须是节点数组，或者写成 {\"pipeline\": true, \"nodes\": [...]}（D21）", name, None)
    if not isinstance(nodes, list) or not nodes:
        _fail("子任务中至少要有一个节点", name, None)
    parsed = tuple(_parse_node(raw, name, pipeline, i) for i, raw in enumerate(nodes))
    return Subtask(name=name, nodes=parsed, pipeline=pipeline)


def parse_dsl(source: str | bytes | Mapping[str, Any], *, name: str = "dag") -> Dag:
    """把 DSL 解析成 Dag。结构不符合规范时抛出 DslError。"""
    if isinstance(source, (str, bytes)):
        try:
            source = json.loads(source)
        except ValueError as exc:
            raise DslError(f"输入不是合法的 JSON：{exc}", code="DSL_NOT_JSON") from None
    if not isinstance(source, dict) or not source:
        raise DslError("DAG 必须是一个非空的 JSON 对象，每个键是一个子任务名", code="DSL_STRUCTURE")
    subtasks = []
    for subtask_name, value in source.items():
        if not isinstance(subtask_name, str) or not subtask_name.strip():
            raise DslError("子任务名必须是非空的字符串", code="DSL_STRUCTURE")
        subtasks.append(_parse_subtask(subtask_name, value))
    nodes: dict[str, Node] = {}
    for sub in subtasks:
        for node in sub.nodes:
            if node.id in nodes:
                raise DslError(f"节点 id 重复：{node.id}（节点 id 在整个 DAG 中必须唯一，D11）",
                               code="DSL_STRUCTURE", subtask=node.subtask, node_id=node.id, rule="V1")
            nodes[node.id] = node
    sinks = [node for node in nodes.values() if node.type == "sink"]
    return Dag(subtasks=tuple(subtasks), nodes=nodes, sink=sinks[0] if sinks else None, name=name)


__all__ = ["parse_dsl"]
