"""Logical DAG v2 YAML loader, validator and canonical converter.

The YAML shape borrows stage/port/schema/connection ideas from the physical
pipeline YAML (``pipeline-demo.yaml``) while staying physical-agnostic.  It is
converted to the v1 canonical ``nodes/inputs`` shape so the existing compiler,
OneQuery and Compute Engine keep working unchanged.
"""
from __future__ import annotations

import copy
import re
from pathlib import Path
from typing import Any

import yaml

API_VERSIONS = {"datainsight/v2", "datainsight/v1"}
KINDS = {"source", "transform", "analysis", "sink"}
SCHEMA_TYPES = {
    "string", "text", "long", "integer", "int", "double", "float", "decimal",
    "boolean", "bool", "timestamp", "date", "record", "json", "any",
}
PHYSICAL_KEYS = {
    "enginetype", "engine_type", "spark.executor", "spark.submit",
    "dataset.type", "jdbc", "partition", "compression", "physicaltable",
    "physical_table", "warehouse", "hdfs", "s3", "fileformat",
}
PARAM_ALIASES = {
    "valueColumn": "value_column",
    "timeColumn": "time_column",
    "topN": "top_n",
    "periodDays": "period_days",
    "partitionBy": "partition_by",
    "orderBy": "order_by",
    "dataPath": "data_path",
    "taskId": "task_id",
    "fileName": "name",
    "sinkMode": "mode",
}


class LogicalDagError(ValueError):
    def __init__(self, issues: list[str]):
        super().__init__("；".join(issues))
        self.issues = issues


def load_document(source: str | dict | Path) -> dict:
    """Load a YAML/JSON document from dict, path or raw text."""
    if isinstance(source, dict):
        document = copy.deepcopy(source)
    else:
        text = str(source)
        path = Path(text)
        if path.exists() and path.is_file():
            text = path.read_text(encoding="utf-8")
        try:
            document = yaml.safe_load(text)
        except yaml.YAMLError as exc:
            raise LogicalDagError([f"YAML 解析失败: {exc}"]) from exc
    if not isinstance(document, dict):
        raise LogicalDagError(["DAG 文档必须是 YAML/JSON 对象"])
    return document


def validate(source: str | dict | Path, *, strict: bool = True) -> dict:
    """Validate YAML v2 or v1 JSON; return canonical DAG plus issues."""
    document = load_document(source)
    if "nodes" in document and "apiVersion" not in document:
        return _validate_v1(document, strict=strict)
    return _validate_v2(document, strict=strict)


def to_canonical(source: str | dict | Path) -> dict:
    result = validate(source)
    if result["issues"]:
        raise LogicalDagError(result["issues"])
    return result["canonical"]


def _validate_v1(document: dict, *, strict: bool) -> dict:
    issues: list[str] = []
    canonical = copy.deepcopy(document)
    canonical.setdefault("dag_version", "1.0")
    nodes = canonical.get("nodes")
    if not isinstance(nodes, list) or not nodes:
        issues.append("nodes 不能为空")
        nodes = []
    ids = [str(n.get("id")) for n in nodes if isinstance(n, dict)]
    if len(ids) != len(set(ids)):
        issues.append("node id 重复")
    for node in nodes:
        if not isinstance(node, dict):
            issues.append("node 必须是对象")
            continue
        if not node.get("id"):
            issues.append("node 缺少 id")
        if node.get("kind") not in KINDS:
            issues.append(f"node {node.get('id')} kind 非法")
        if not node.get("plugin"):
            issues.append(f"node {node.get('id')} 缺少 plugin")
        _reject_physical(node, f"node {node.get('id')}", issues)
    if canonical.get("outputs") is None:
        canonical["outputs"] = [{"id": "out", "node": nodes[-1]["id"], "mode": "preview"}] if nodes else []
    if strict:
        _check_cycle({str(n.get("id")): [str(i) for i in (n.get("inputs") or [])] for n in nodes if isinstance(n, dict)}, issues)
        _check_sink_reachability(nodes, canonical.get("outputs") or [], issues)
    return {"ok": not issues, "issues": issues, "warnings": [], "canonical": canonical}


def _validate_v2(document: dict, *, strict: bool) -> dict:
    issues: list[str] = []
    warnings: list[str] = []
    api_version = document.get("apiVersion")
    if api_version not in API_VERSIONS:
        issues.append(f"apiVersion 必须是 {sorted(API_VERSIONS)}")
    if document.get("kind") != "LogicalDag":
        issues.append("kind 必须是 LogicalDag")
    metadata = document.get("metadata") or {}
    for key in ("name", "version"):
        if not metadata.get(key):
            issues.append(f"metadata.{key} 必填")
    spec = document.get("spec") or {}
    for key in ("modelVersion", "queryId"):
        if not spec.get(key):
            issues.append(f"spec.{key} 必填")
    security = spec.get("security") or {}
    if not security.get("policyRef") and not security.get("policy_ref"):
        issues.append("spec.security.policyRef 必填")
    _reject_physical(spec.get("configs") or {}, "spec.configs", issues)
    _reject_physical(security, "spec.security", issues)

    datasets = spec.get("datasets") or []
    dataset_ids = set()
    if not isinstance(datasets, list):
        issues.append("spec.datasets 必须是数组")
        datasets = []
    for dataset in datasets:
        if not isinstance(dataset, dict):
            issues.append("dataset 必须是对象")
            continue
        dataset_id = str(dataset.get("id") or "")
        if not dataset_id:
            issues.append("dataset 缺少 id")
        elif dataset_id in dataset_ids:
            issues.append(f"dataset id 重复: {dataset_id}")
        dataset_ids.add(dataset_id)
        if not dataset.get("model"):
            issues.append(f"dataset {dataset_id} 缺少 model")
        _reject_physical(dataset, f"dataset {dataset_id}", issues)

    stages = spec.get("stages") or []
    if not isinstance(stages, list) or not stages:
        issues.append("spec.stages 不能为空")
        stages = []
    stage_map: dict[str, dict] = {}
    for stage in stages:
        if not isinstance(stage, dict):
            issues.append("stage 必须是对象")
            continue
        stage_id = str(stage.get("id") or "")
        if not stage_id:
            issues.append("stage 缺少 id")
            continue
        if stage_id in stage_map:
            issues.append(f"stage id 重复: {stage_id}")
        stage_map[stage_id] = stage
        if not re.match(r"^[A-Za-z][\w.-]*$", stage_id):
            issues.append(f"stage id 非法: {stage_id}")
        if stage.get("kind") not in KINDS:
            issues.append(f"stage {stage_id} kind 非法")
        operator = stage.get("operator") or {}
        if not operator.get("name"):
            issues.append(f"stage {stage_id} 缺少 operator.name")
        if not operator.get("version"):
            issues.append(f"stage {stage_id} 缺少 operator.version")
        if not isinstance(operator.get("params") or {}, dict):
            issues.append(f"stage {stage_id} operator.params 必须是对象")
        _reject_physical(stage, f"stage {stage_id}", issues)
        _validate_ports(stage_id, stage, issues)
        _validate_schema(stage_id, stage.get("outputs") or [], issues)
        if operator.get("name") in {"api_source", "file_source"}:
            params = operator.get("params") or {}
            if params.get("datasetRef"):
                warnings.append(f"{stage_id}: api/file source 的 datasetRef 仅作说明")

    connections = spec.get("connections") or []
    if not isinstance(connections, list):
        issues.append("spec.connections 必须是数组")
        connections = []
    graph: dict[str, list[str]] = {stage_id: [] for stage_id in stage_map}
    used_inputs: dict[tuple[str, str], str] = {}
    for index, connection in enumerate(connections):
        if not isinstance(connection, dict):
            issues.append(f"connection[{index}] 必须是对象")
            continue
        source = connection.get("from") or {}
        target = connection.get("to") or {}
        from_stage, from_port = str(source.get("stage") or ""), str(source.get("port") or "")
        to_stage, to_port = str(target.get("stage") or ""), str(target.get("port") or "")
        if from_stage not in stage_map:
            issues.append(f"connection[{index}] from.stage 不存在: {from_stage}")
            continue
        if to_stage not in stage_map:
            issues.append(f"connection[{index}] to.stage 不存在: {to_stage}")
            continue
        from_outputs = {str(p.get("port")) for p in (stage_map[from_stage].get("outputs") or []) if isinstance(p, dict)}
        if from_port not in from_outputs:
            issues.append(f"connection[{index}] {from_stage} 没有输出端口 {from_port}")
        to_inputs = {str(p.get("port")) for p in (stage_map[to_stage].get("inputs") or []) if isinstance(p, dict)}
        if to_port not in to_inputs:
            issues.append(f"connection[{index}] {to_stage} 没有输入端口 {to_port}")
        key = (to_stage, to_port)
        if key in used_inputs:
            issues.append(f"输入端口重复连接: {to_stage}.{to_port}")
        used_inputs[key] = from_stage
        graph[to_stage].append(from_stage)

    for stage_id, stage in stage_map.items():
        if stage.get("kind") == "source":
            if stage.get("inputs"):
                issues.append(f"source {stage_id} 不应有 inputs")
            continue
        for port in stage.get("inputs") or []:
            port_name = str(port.get("port")) if isinstance(port, dict) else str(port)
            if (stage_id, port_name) not in used_inputs:
                issues.append(f"stage {stage_id} 输入端口 {port_name} 未连接")

    if strict:
        _check_cycle(graph, issues)
    sinks = [sid for sid, stage in stage_map.items() if stage.get("kind") == "sink"]
    if not sinks:
        issues.append("至少需要一个 sink stage")
    if strict:
        for sink in sinks:
            if not _reachable_from_source(sink, graph):
                issues.append(f"sink {sink} 不可达 source")

    outputs = spec.get("outputs") or []
    if not isinstance(outputs, list) or not outputs:
        issues.append("spec.outputs 至少一个")
        outputs = []
    for output in outputs:
        if not isinstance(output, dict):
            issues.append("output 必须是对象")
            continue
        from_stage = str(output.get("from") or "")
        if from_stage not in stage_map:
            issues.append(f"output from stage 不存在: {from_stage}")
            continue
        port = str(output.get("port") or "")
        stage_outputs = {str(p.get("port")) for p in (stage_map[from_stage].get("outputs") or []) if isinstance(p, dict)}
        if port not in stage_outputs and not (stage_map[from_stage].get("kind") == "sink" and port in {"output", "result"}):
            issues.append(f"output {output.get('name')} 端口不存在: {from_stage}.{port}")

    canonical = _to_canonical(document, stage_map, connections, outputs, issues, warnings)
    return {"ok": not issues, "issues": issues, "warnings": warnings, "canonical": canonical}


def _to_canonical(document: dict, stage_map: dict, connections: list, outputs: list, issues: list, warnings: list) -> dict:
    metadata = document.get("metadata") or {}
    spec = document.get("spec") or {}
    nodes: list[dict] = []
    input_ports: dict[str, list] = {}
    for connection in connections:
        target = connection.get("to") or {}
        if not target:
            continue
        stage_id = str(target.get("stage") or "")
        input_ports.setdefault(stage_id, []).append(
            {
                "port": target.get("port"),
                "from": (connection.get("from") or {}).get("stage"),
                "from_port": (connection.get("from") or {}).get("port"),
            }
        )
    for stage_id, stage in stage_map.items():
        operator = stage.get("operator") or {}
        params = _normalize_params(operator.get("params") or {}, operator.get("name"), stage.get("kind"))
        stage_outputs = copy.deepcopy(stage.get("outputs") or [])
        schema = next((p.get("schema") for p in stage_outputs if isinstance(p, dict) and p.get("schema")), None)
        node = {
            "id": stage_id,
            "kind": stage.get("kind"),
            "plugin": operator.get("name"),
            "version": operator.get("version"),
            "title": stage.get("name") or stage_id,
            "inputs": [x["from"] for x in input_ports.get(stage_id, []) if x.get("from")],
            "input_ports": input_ports.get(stage_id, []),
            "params": params,
            "output_ports": stage_outputs,
            "output_schema": (schema or {}).get("fields", []) if schema else [],
        }
        nodes.append(node)
    security = spec.get("security") or {}
    canonical_outputs = [
        {
            "id": str(o.get("name") or f"out{index + 1}"),
            "node": o.get("from"),
            "port": o.get("port"),
            "mode": o.get("mode") or "preview",
            "schema_ref": o.get("schemaRef") or o.get("schema_ref"),
        }
        for index, o in enumerate(outputs)
    ]
    canonical = {
        "dag_version": "1.0",
        "query_id": spec.get("queryId"),
        "model_version": spec.get("modelVersion"),
        "nodes": nodes,
        "outputs": canonical_outputs,
        "security": {
            "policy_ref": security.get("policyRef") or security.get("policy_ref"),
            "purpose": security.get("purpose"),
            "row_filter": security.get("rowFilter") or security.get("row_filter"),
        },
        "configs": spec.get("configs") or {},
        "datasets": spec.get("datasets") or [],
        "meta": {
            "name": metadata.get("name"),
            "display_name": metadata.get("displayName"),
            "version": metadata.get("version"),
            "labels": metadata.get("labels") or {},
            "type": spec.get("type"),
            "source_format": "yaml-v2",
        },
    }
    return canonical


def _normalize_params(params: dict, operator: str, kind: str) -> dict:
    out = {}
    for key, value in (params or {}).items():
        out[PARAM_ALIASES.get(str(key), str(key))] = value
    if operator == "file" and kind == "sink":
        out.setdefault("format", "csv")
        out.setdefault("name", "insight_result")
    return out


def _validate_ports(stage_id: str, stage: dict, issues: list[str]) -> None:
    for direction in ("inputs", "outputs"):
        ports = stage.get(direction) or []
        if not isinstance(ports, list):
            issues.append(f"stage {stage_id} {direction} 必须是数组")
            continue
        names = []
        for port in ports:
            if not isinstance(port, dict):
                issues.append(f"stage {stage_id} {direction} port 必须是对象")
                continue
            name = str(port.get("port") or "")
            if not name:
                issues.append(f"stage {stage_id} {direction} 缺少 port")
            names.append(name)
        if len(names) != len(set(names)):
            issues.append(f"stage {stage_id} {direction} 端口重复")


def _validate_schema(stage_id: str, outputs: list, issues: list[str]) -> None:
    for output in outputs:
        if not isinstance(output, dict):
            continue
        schema = output.get("schema")
        if not schema:
            continue
        fields = schema.get("fields") or []
        if not isinstance(fields, list) or not fields:
            issues.append(f"stage {stage_id} schema.fields 不能为空")
            continue
        names = []
        for field in fields:
            if not isinstance(field, dict) or not field.get("name"):
                issues.append(f"stage {stage_id} schema field 缺少 name")
                continue
            names.append(field["name"])
            field_type = str(field.get("type") or "any").lower()
            if field_type not in SCHEMA_TYPES:
                issues.append(f"stage {stage_id} schema 类型不支持: {field_type}")
        if len(names) != len(set(names)):
            issues.append(f"stage {stage_id} schema 字段重复")


def _reject_physical(value: Any, path: str, issues: list[str]) -> None:
    if isinstance(value, dict):
        for key, child in value.items():
            lowered = str(key).lower()
            if lowered in PHYSICAL_KEYS or lowered.startswith("spark."):
                issues.append(f"{path} 不允许物理字段: {key}")
            _reject_physical(child, f"{path}.{key}", issues)
    elif isinstance(value, list):
        for index, child in enumerate(value):
            _reject_physical(child, f"{path}[{index}]", issues)


def _check_cycle(graph: dict[str, list[str]], issues: list[str]) -> None:
    visiting: set[str] = set()
    visited: set[str] = set()

    def visit(node: str) -> bool:
        if node in visiting:
            return True
        if node in visited:
            return False
        visiting.add(node)
        for nxt in graph.get(node, []):
            if visit(nxt):
                return True
        visiting.remove(node)
        visited.add(node)
        return False

    for node in graph:
        if visit(node):
            issues.append("DAG 存在环")
            return


def _check_sink_reachability(nodes: list[dict], outputs: list[dict], issues: list[str]) -> None:
    by_id = {str(n.get("id")): n for n in nodes if isinstance(n, dict)}
    sinks = [nid for nid, n in by_id.items() if n.get("kind") == "sink"]
    if not sinks:
        issues.append("至少需要一个 sink")
        return
    for sink in sinks:
        if not _reachable_from_source(sink, {nid: [str(i) for i in (n.get("inputs") or [])] for nid, n in by_id.items()}):
            issues.append(f"sink {sink} 不可达 source")


def _reachable_from_source(node: str, graph: dict[str, list[str]]) -> bool:
    stack = [node]
    seen = set()
    while stack:
        current = stack.pop()
        if current in seen:
            continue
        seen.add(current)
        for parent in graph.get(current, []):
            stack.append(parent)
    return any(not graph.get(x) for x in seen)
