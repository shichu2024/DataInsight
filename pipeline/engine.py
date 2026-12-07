"""Pipeline executor.

Runs a validated DAG node by node, resolves inputs, coerces parameters, records
timing and row counts, and streams artifacts (python code, sink previews) into
the conversation while the run is still in progress.
"""
from __future__ import annotations

import time
from dataclasses import dataclass, field

import pandas as pd

from pipeline import registry
from pipeline.model import Pipeline, json_safe
from pipeline.registry import PluginOutput, coerce_params
from server.logging_setup import get_logger

log = get_logger("pipeline")


@dataclass
class NodeResult:
    id: str
    plugin: str
    title: str
    kind: str
    status: str = "pending"
    duration_ms: float = 0.0
    rows_in: int = 0
    rows_out: int = 0
    columns: list[str] = field(default_factory=list)
    params: dict = field(default_factory=dict)
    metrics: dict = field(default_factory=dict)
    error: str = ""
    note: str = ""
    preview: list[dict] = field(default_factory=list)
    files: list[dict] = field(default_factory=list)
    artifact_count: int = 0

    def to_dict(self) -> dict:
        return {
            "id": self.id,
            "plugin": self.plugin,
            "title": self.title,
            "kind": self.kind,
            "status": self.status,
            "duration_ms": round(self.duration_ms, 1),
            "rows_in": self.rows_in,
            "rows_out": self.rows_out,
            "columns": self.columns,
            "params": self.params,
            "metrics": self.metrics,
            "error": self.error,
            "note": self.note,
            "preview": self.preview,
            "files": self.files,
            "artifact_count": self.artifact_count,
        }


def _preview(frame: pd.DataFrame | None, limit: int = 5) -> list[dict]:
    if frame is None or frame.empty:
        return []
    sample = frame.head(limit).copy()
    rows = []
    for record in sample.to_dict(orient="records"):
        rows.append({str(key): json_safe(value) for key, value in record.items()})
    return rows


class PipelineExecutor:
    def __init__(self, pipeline: Pipeline, ctx=None, animate: bool = True):
        self.pipeline = pipeline.normalized()
        self.ctx = ctx
        self.animate = animate
        self.outputs: dict[str, PluginOutput] = {}
        self.results: list[NodeResult] = []

    # ------------------------------------------------------------------ public
    def run(self) -> dict:
        started = time.perf_counter()
        validation = self.pipeline.validate(registry.specs())
        results_by_id: dict[str, NodeResult] = {}
        failed: set[str] = set()
        files: list[dict] = []
        all_metrics: dict[str, dict] = {}

        for node_id in validation["order"]:
            node = self.pipeline.node_map().get(node_id)
            if node is None:
                continue
            item = registry.get(node.plugin)
            kind = item.spec.kind if item else "unknown"
            result = NodeResult(
                id=node.id,
                plugin=node.plugin,
                title=node.title or (item.spec.title if item else node.plugin),
                kind=kind,
                params=dict(node.params),
            )

            if item is None:
                result.status = "error"
                result.error = f"未知插件 {node.plugin}"
                failed.add(node.id)
                results_by_id[node.id] = result
                self.results.append(result)
                continue

            upstream = [self.outputs[i] for i in node.inputs if i in self.outputs]
            blocked = [i for i in node.inputs if i in failed]
            if blocked:
                result.status = "skipped"
                result.error = f"上游失败：{', '.join(blocked)}"
                failed.add(node.id)
                results_by_id[node.id] = result
                self.results.append(result)
                continue

            params = coerce_params(node, item.spec)
            node.params = params
            result.params = params
            if self.animate and self.ctx is not None:
                self.ctx.pause(0.45)

            t0 = time.perf_counter()
            try:
                output = item.handler(node, upstream, self.ctx)
                if not isinstance(output, PluginOutput):
                    output = PluginOutput(frame=output if isinstance(output, pd.DataFrame) else None)
            except Exception as exc:  # noqa: BLE001 - surface to the node card
                output = PluginOutput(error=f"{type(exc).__name__}: {exc}")
            result.duration_ms = (time.perf_counter() - t0) * 1000

            if output.error:
                result.status = "error"
                result.error = output.error
                failed.add(node.id)
                log.warning(
                    "node error id=%s plugin=%s error=%s",
                    node.id,
                    node.plugin,
                    output.error[:200],
                )
            else:
                result.status = "done"
                result.rows_out = output.rows
                result.rows_in = upstream[0].rows if upstream else 0
                result.metrics = output.metrics
                result.note = output.note
                result.files = output.files
                result.artifact_count = len(output.artifacts)
                if output.frame is not None:
                    result.columns = [str(c) for c in output.frame.columns][:24]
                    result.preview = _preview(output.frame)
                self.outputs[node.id] = output
                files.extend(output.files)
                all_metrics[node.id] = output.metrics
                log.debug(
                    "node done id=%s plugin=%s rows=%d ms=%.1f",
                    node.id,
                    node.plugin,
                    result.rows_out,
                    result.duration_ms,
                )
                if self.ctx is not None:
                    for artifact in output.artifacts:
                        self.ctx.artifact(artifact, "insight")
                    self.ctx.event(
                        "pipeline_node",
                        node=node.id,
                        plugin=node.plugin,
                        status=result.status,
                        rows=result.rows_out,
                        duration_ms=round(result.duration_ms, 1),
                    )

            results_by_id[node.id] = result
            self.results.append(result)

        duration = (time.perf_counter() - started) * 1000
        snapshots = [r.to_dict() for r in self.results]
        done = [r for r in self.results if r.status == "done"]
        errors = [r for r in self.results if r.status == "error"]
        skipped = [r for r in self.results if r.status == "skipped"]
        sinks = [
            r.to_dict()
            for r in self.results
            if r.kind == "sink" and r.status == "done"
        ]
        run = {
            "pipeline": self.pipeline.to_dict(),
            "order": validation["order"],
            "nodes": snapshots,
            "sinks": sinks,
            "files": files,
            "metrics": all_metrics,
            "duration_ms": round(duration, 1),
            "ok": not errors and not skipped,
            "counts": {
                "total": len(self.results),
                "done": len(done),
                "error": len(errors),
                "skipped": len(skipped),
                "sink": len(sinks),
                "python": len([r for r in self.results if r.kind in {"python", "custom"}]),
            },
            "validation": validation,
        }
        if self.ctx is not None:
            self.ctx.set("pipeline_run", run)
            self.ctx.set("pipeline_metrics", self._merge_metrics(all_metrics))
        return json_safe(run)

    # ----------------------------------------------------------------- helpers
    def _merge_metrics(self, all_metrics: dict[str, dict]) -> dict:
        merged: dict = {}
        for node_id, metrics in all_metrics.items():
            for key in ("slope", "r2", "annualized_pct", "anomaly_count", "breach_count",
                        "persistent_runs", "total_delta", "hhi", "cr3", "level", "peak"):
                if key in metrics and key not in merged:
                    merged[key] = metrics[key]
            if "top" in metrics and "contribution_top" not in merged:
                merged["contribution_top"] = metrics["top"]
            if "bottom" in metrics and "contribution_bottom" not in merged:
                merged["contribution_bottom"] = metrics["bottom"]
            # Custom and Python plugins return their own metric dictionaries.
            for nested_key in ("custom_metrics", "python_metrics"):
                nested = metrics.get(nested_key) or {}
                for key, value in nested.items():
                    if key not in merged:
                        merged[key] = value
        return merged


def run_pipeline(pipeline: Pipeline, ctx, animate: bool = True) -> dict:
    return PipelineExecutor(pipeline, ctx, animate=animate).run()
