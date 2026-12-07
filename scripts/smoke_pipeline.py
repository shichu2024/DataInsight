"""Pipeline smoke test (no HTTP).

Run:
    python scripts/smoke_pipeline.py
"""
from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from agent.context import AgentContext  # noqa: E402
from agent.nlu import parse_intent  # noqa: E402
from pipeline import bootstrap, design, registry, run_pipeline  # noqa: E402
from pipeline.python_plugin import UnsafeCode, validate_code  # noqa: E402


def make_ctx(query: str) -> AgentContext:
    events: list[dict] = []
    ctx = AgentContext(
        query=query,
        conversation_id="conv_pipeline_smoke",
        selected_agents=["insight"],
        emit=events.append,
        animate=False,
        delay_ms=0,
    )
    ctx.meta_events = events  # type: ignore[attr-defined]
    return ctx


def main() -> int:
    report = bootstrap()
    print("custom plugins:", report["loaded"], "failed:", report["failed"])
    catalog = registry.catalog()
    kinds: dict[str, int] = {}
    for item in catalog:
        kinds[item["kind"]] = kinds.get(item["kind"], 0) + 1
    print("catalog:", len(catalog), kinds)

    failures = 0

    def check(label: str, condition: bool, detail: str = "") -> None:
        nonlocal failures
        if condition:
            print(f"  ✓ {label}")
        else:
            failures += 1
            print(f"  ✗ {label} {detail}")

    # ---------------------------------------------------------------- safety
    print("\n[security]")
    for bad in ("import os\ndf['x']=1", "open('x','w')", "df.__class__", "eval('1+1')"):
        try:
            validate_code(bad)
        except UnsafeCode:
            check(f"rejects {bad.splitlines()[0][:28]}", True)
        else:
            check(f"rejects {bad.splitlines()[0][:28]}", False)

    # ---------------------------------------------------------------- design
    question = "分析近 24 个月 GMV 的异常、趋势与动态阈值，找出增长拐点并预测未来 3 个月。"
    intent = parse_intent(question)
    pipeline, meta = design(intent, question, prefer_llm=False)
    validation = pipeline.validate(registry.specs())
    print(f"\n[design] strategy={meta['strategy']} nodes={len(pipeline.nodes)} valid={validation['ok']}")
    check("pipeline validates", validation["ok"], str(validation["issues"]))
    kinds_used = {registry.specs()[n.plugin].kind for n in pipeline.normalized().enabled_nodes() if n.plugin in registry.specs()}
    check("includes source", "source" in kinds_used)
    check("includes operator", "operator" in kinds_used)
    check("includes python", "python" in kinds_used)
    check("includes custom", "custom" in kinds_used, str(kinds_used))
    check("includes sink", "sink" in kinds_used)
    check("long workflow (>=10 nodes)", len(pipeline.nodes) >= 10, str(len(pipeline.nodes)))

    # --------------------------------------------------------------- execute
    ctx = make_ctx(question)
    ctx.set("intent", intent)
    run = run_pipeline(pipeline, ctx, animate=False)
    print(f"\n[execute] ok={run['ok']} counts={run['counts']} duration={run['duration_ms']}ms")
    for node in run["nodes"]:
        mark = {"done": "✓", "error": "✗", "skipped": "-"}.get(node["status"], "?")
        print(f"  {mark} {node['id']:<18} {node['plugin']:<18} {node['status']:<7} "
              f"{node['rows_out']:>6} rows {node['duration_ms']:>6.1f} ms {node['error'][:60]}")
    check("run ok", run["ok"], str([n for n in run["nodes"] if n["status"] != "done"]))
    check("has python artifacts", any(a["kind"] == "python_code" for a in ctx.artifacts))
    check("has sink artifacts", any(a["kind"] == "pipeline_sink" for a in ctx.artifacts))
    check("has files", len(run["files"]) >= 1, str(run["files"]))
    check("metrics merged", bool(ctx.get("pipeline_metrics")), str(ctx.get("pipeline_metrics")))

    for file_info in run["files"]:
        path = Path(file_info["path"])
        check(f"file exists {file_info['filename']}", path.is_file(), file_info["path"])
        if path.suffix == ".json":
            import json

            payload = json.loads(path.read_text(encoding="utf-8"))
            check("json file readable", payload.get("row_count", 0) > 0, str(payload.get("row_count")))

    # custom plugin metrics
    custom_nodes = [n for n in run["nodes"] if n["kind"] == "custom"]
    check("custom plugin executed", bool(custom_nodes) and all(n["status"] == "done" for n in custom_nodes),
          str([(n["id"], n["error"]) for n in custom_nodes]))
    if custom_nodes:
        metrics = custom_nodes[0]["metrics"].get("custom_metrics", {})
        print("  custom metrics:", metrics)
        check("custom plugin returned metrics", bool(metrics))

    # python node metrics
    py_nodes = [n for n in run["nodes"] if n["kind"] == "python"]
    if py_nodes:
        print("  python metrics:", py_nodes[0]["metrics"].get("python_metrics", {}))

    # ------------------------------------------------------- invalid pipeline
    print("\n[validation]")
    bad_spec = {
        "name": "bad",
        "nodes": [
            {"id": "src", "plugin": "warehouse_sql", "params": {"preset": "monthly"}, "inputs": []},
            {"id": "x", "plugin": "not_a_plugin", "params": {}, "inputs": ["src"]},
        ],
    }
    from pipeline.model import Pipeline

    bad = Pipeline.from_dict(bad_spec).validate(registry.specs())
    check("rejects unknown plugin", not bad["ok"] and any(i["code"] == "UNKNOWN_PLUGIN" for i in bad["issues"]))

    cyclic = Pipeline.from_dict(
        {
            "name": "cycle",
            "nodes": [
                {"id": "a", "plugin": "rolling_stats", "params": {}, "inputs": ["b"]},
                {"id": "b", "plugin": "rolling_stats", "params": {}, "inputs": ["a"]},
            ],
        }
    ).validate(registry.specs())
    check("detects cycle", any(i["code"] == "CYCLE" for i in cyclic["issues"]), str(cyclic["issues"]))

    missing = Pipeline.from_dict(
        {
            "name": "missing",
            "nodes": [{"id": "src", "plugin": "warehouse_sql", "params": {}, "inputs": []}],
        }
    ).validate(registry.specs())
    check("warns missing sink", any(w["code"] == "NO_SINK" for w in missing["warnings"]))

    print(f"\n{'PASSED' if failures == 0 else f'FAILED ({failures})'}")
    return 0 if failures == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
