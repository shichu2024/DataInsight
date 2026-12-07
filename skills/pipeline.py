"""Pipeline skills for the insight agent.

These skills turn natural language into an executable task flow, validate it,
run it, and expose the written sinks for inspection.
"""
from __future__ import annotations

import json
import os

from agent.nlu import parse_intent
from agent.registry import SkillResult, skill
from pipeline import bootstrap, design, registry, reload_custom, run_pipeline, summarize
from pipeline.model import KIND_LABEL, Pipeline

bootstrap()


def _intent(ctx):
    return ctx.get("intent") or parse_intent(ctx.analysis_query or ctx.query)


def _pipeline(ctx) -> Pipeline | None:
    pipeline = ctx.memory.get("pipeline_obj")
    if isinstance(pipeline, Pipeline):
        return pipeline
    spec = ctx.get("pipeline_spec")
    if spec:
        return Pipeline.from_dict(spec)
    return None


def _plan_payload(pipeline: Pipeline) -> dict:
    specs = registry.specs()
    normalized = pipeline.normalized()
    nodes = []
    for node in normalized.enabled_nodes():
        spec = specs.get(node.plugin)
        nodes.append(
            {
                "id": node.id,
                "plugin": node.plugin,
                "title": node.title or (spec.title if spec else node.plugin),
                "kind": spec.kind if spec else "unknown",
                "kind_label": KIND_LABEL.get(spec.kind if spec else "", "未知"),
                "description": spec.description if spec else "",
                "params": node.params,
                "param_schema": [p.to_dict() for p in spec.params] if spec else [],
                "inputs": node.inputs,
            }
        )
    kinds: dict[str, int] = {}
    for node in nodes:
        kinds[node["kind"]] = kinds.get(node["kind"], 0) + 1
    return {
        "name": pipeline.name,
        "description": pipeline.description,
        "nodes": nodes,
        "edges": normalized.edges(),
        "kinds": kinds,
        "node_count": len(nodes),
        "strategy": pipeline.meta.get("strategy", "template"),
        "reason": pipeline.meta.get("reason", ""),
    }


@skill(
    "pipeline_design",
    "设计 Pipeline 任务流",
    "把分析意图转换为可执行的插件任务流：数据读取 → 算子 → Python → 写出。",
    ("insight", "pipeline", "planner"),
)
def pipeline_design(ctx, args: dict) -> SkillResult:
    intent = _intent(ctx)
    question = str(args.get("question") or ctx.analysis_query or ctx.query)
    prefer_llm = bool(args.get("prefer_llm", os.environ.get("DATAINSIGHT_PIPELINE_LLM", "1") != "0"))
    plan = ctx.get("analysis_plan") or {}
    pipeline, meta = design(intent, question, prefer_llm=prefer_llm, plan=plan, ctx=ctx)
    pipeline.meta.setdefault("reason", meta.get("reason", ""))
    ctx.memory["pipeline_obj"] = pipeline
    ctx.set("pipeline_spec", pipeline.to_dict())
    ctx.set("pipeline_design_meta", meta)
    payload = _plan_payload(pipeline)
    payload["reason"] = meta.get("reason", "")
    artifact = {
        "kind": "pipeline_plan",
        "title": "Pipeline 任务流",
        "subtitle": f"{payload['node_count']} 节点 · {payload['strategy']}",
        "data": payload,
    }
    ctx.artifact(artifact, "insight")
    kind_text = " · ".join(f"{KIND_LABEL.get(k, k)} {v}" for k, v in payload["kinds"].items())
    return SkillResult(
        summary=f"生成 {payload['node_count']} 节点任务流（{kind_text}）",
        artifacts=[artifact],
        detail=payload.get("reason") or pipeline.description,
    )


@skill(
    "pipeline_validate",
    "校验 Pipeline",
    "校验插件是否注册、参数是否合法、DAG 是否有环、是否包含写出节点。",
    ("insight", "pipeline", "quality"),
)
def pipeline_validate(ctx, args: dict) -> SkillResult:
    pipeline = _pipeline(ctx)
    if pipeline is None:
        return SkillResult(summary="没有可校验的任务流", ok=False)
    validation = pipeline.validate(registry.specs())
    ctx.set("pipeline_validation", validation)
    artifact = {
        "kind": "pipeline_validation",
        "title": "Pipeline 校验",
        "subtitle": f"{sum(1 for c in validation['checks'] if c['pass'])}/{len(validation['checks'])} 项通过",
        "data": validation,
    }
    ctx.artifact(artifact, "insight")
    failed = [c["label"] for c in validation["checks"] if not c["pass"]]
    return SkillResult(
        summary="校验通过，任务流可执行" if validation["ok"] else f"校验未通过：{'、'.join(failed)}",
        artifacts=[artifact],
        detail=f"{validation['node_count']} 节点 · 执行顺序已确定",
        ok=validation["ok"],
    )


@skill(
    "pipeline_execute",
    "执行 Pipeline",
    "按拓扑顺序执行任务流，逐节点记录耗时、行数、指标，并流式输出写出结果。",
    ("insight", "pipeline", "execution"),
)
def pipeline_execute(ctx, args: dict) -> SkillResult:
    pipeline = _pipeline(ctx)
    if pipeline is None:
        return SkillResult(summary="没有可执行的任务流", ok=False)
    run = run_pipeline(pipeline, ctx, animate=bool(args.get("animate", True)))
    ctx.set("pipeline_run", run)
    counts = run["counts"]
    artifact = {
        "kind": "pipeline_run",
        "title": "Pipeline 执行结果",
        "subtitle": f"{counts['done']}/{counts['total']} 成功 · {run['duration_ms']:.0f} ms",
        "data": {
            "ok": run["ok"],
            "duration_ms": run["duration_ms"],
            "counts": counts,
            "nodes": run["nodes"],
            "edges": run["pipeline"]["edges"],
            "files": run["files"],
            "sinks": run["sinks"],
            "metrics": run["metrics"],
        },
    }
    ctx.artifact(artifact, "insight")
    summary = f"{counts['done']}/{counts['total']} 节点成功"
    if counts["error"]:
        errors = [n for n in run["nodes"] if n["status"] == "error"]
        summary += f"，{counts['error']} 个失败"
        first = errors[0]
        detail = f"{first['title']}：{first['error']}"
    else:
        detail = f"耗时 {run['duration_ms']:.0f} ms · 写出 {counts['sink']} 个结果"
    return SkillResult(
        summary=summary,
        artifacts=[artifact],
        detail=detail,
        ok=counts["error"] == 0,
    )


@skill(
    "pipeline_sink_view",
    "查看写出结果",
    "汇总本任务流的写数据结果：表格、图表、文件下载与报告数据源。",
    ("insight", "pipeline", "sink"),
)
def pipeline_sink_view(ctx, args: dict) -> SkillResult:
    run = ctx.get("pipeline_run") or {}
    sinks = [a for a in ctx.artifacts if a.get("kind") == "pipeline_sink"]
    if not sinks and not run.get("sinks"):
        return SkillResult(summary="本次任务流没有写出结果", ok=False)
    entries = []
    for artifact in sinks:
        data = artifact.get("data") or {}
        entries.append(
            {
                "title": artifact.get("title"),
                "subtitle": artifact.get("subtitle"),
                "sink": data.get("sink"),
                "node_id": data.get("node_id"),
                "file": data.get("file"),
                "table": data.get("table"),
                "spec": data.get("spec"),
                "note": data.get("note"),
            }
        )
    files = [entry["file"] for entry in entries if entry.get("file")]
    artifact = {
        "kind": "pipeline_sinks",
        "title": "写出结果查看",
        "subtitle": f"{len(entries)} 个 sink · {len(files)} 个文件",
        "data": {"entries": entries, "files": files, "run_duration_ms": run.get("duration_ms")},
    }
    ctx.artifact(artifact, "insight")
    return SkillResult(
        summary=f"可查看 {len(entries)} 个写出结果" + (f"，{len(files)} 个文件可下载" if files else ""),
        artifacts=[artifact],
        detail="、".join(str(e.get("title")) for e in entries[:4]),
    )


@skill(
    "pipeline_plugin_catalog",
    "插件目录",
    "展示当前可用的读取、算子、Python、自定义与写出插件及其标准参数。",
    ("insight", "pipeline", "catalog"),
)
def pipeline_plugin_catalog(ctx, args: dict) -> SkillResult:
    catalog = registry.catalog()
    grouped: dict[str, list[dict]] = {}
    for item in catalog:
        grouped.setdefault(item["kind"], []).append(item)
    artifact = {
        "kind": "plugin_catalog",
        "title": "Pipeline 插件目录",
        "subtitle": f"{len(catalog)} 个插件 · {len(grouped)} 类",
        "data": {
            "groups": [
                {"kind": kind, "label": KIND_LABEL.get(kind, kind), "plugins": grouped[kind]}
                for kind in ["source", "operator", "python", "custom", "sink"]
                if kind in grouped
            ],
            "total": len(catalog),
        },
    }
    ctx.artifact(artifact, "insight")
    return SkillResult(
        summary=f"{len(catalog)} 个插件可用：{'、'.join(f'{KIND_LABEL.get(k, k)} {len(v)}' for k, v in grouped.items())}",
        artifacts=[artifact],
        detail="插件按标准参数声明，可被模型或人工组合成任务流",
    )
