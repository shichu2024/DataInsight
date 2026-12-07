"""Verify that analysis follows the user's real intent and window.

Run:
    python scripts/smoke_intent.py
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from agent.context import AgentContext  # noqa: E402
from agent.nlu import build_insight_sqls, parse_intent  # noqa: E402
from agent.planning import build_plan, steps_for  # noqa: E402
from agent.orchestrator import run_turn  # noqa: E402

FAILURES = 0


def check(label: str, condition: bool, detail: str = "") -> None:
    global FAILURES
    if condition:
        print(f"  ✓ {label}")
    else:
        FAILURES += 1
        print(f"  ✗ {label} {detail}")


def collect(query: str, agents: list[str]) -> tuple[list[dict], dict]:
    events: list[dict] = []

    def emit(event: dict) -> None:
        events.append(event)

    run_turn("conv_intent_smoke", query, agents, [], emit, animate=False, delay_ms=0)
    final = next((e for e in reversed(events) if e["type"] == "final"), None)
    return events, final or {}


def main() -> int:
    print("[windows]")
    three = parse_intent("分析近 3 个月 GMV 的异常和趋势")
    sqls = build_insight_sqls(three)
    check("3-month window start", sqls["start"] == "2026-08-01", sqls["start"])
    check("3-month window end", sqls["end"] == "2026-10-31", sqls["end"])
    check("label", "3 个月" in three.date_label, three.date_label)

    day = parse_intent("最近 14 天 GMV 波动")
    day_sqls = build_insight_sqls(day)
    check("14-day window", day_sqls["window_days"] == 14, str(day_sqls["window_days"]))
    check("short window gets baseline lookback", day_sqls["lookback_days"] == 56, str(day_sqls["lookback_days"]))

    full = parse_intent("分析近 24 个月 GMV 的异常、趋势与动态阈值")
    full_sqls = build_insight_sqls(full)
    check("24-month window", full_sqls["start"] == "2024-11-01" and full_sqls["end"] == "2026-10-31",
          f"{full_sqls['start']}..{full_sqls['end']}")

    print("\n[adaptive plan]")
    ctx = AgentContext(query="分析近 3 个月 GMV 的异常、趋势并预测未来", selected_agents=["insight"],
                       conversation_id="conv_plan", animate=False, delay_ms=0)
    plan, intent = build_plan(ctx)
    print("  plan:", json.dumps(plan.to_dict(), ensure_ascii=False))
    check("plan window follows request", plan.start == "2026-08-01" and plan.end == "2026-10-31",
          f"{plan.start}..{plan.end}")
    check("plan selects relevant operators", {"anomaly", "trend", "forecast"} <= set(plan.operators),
          str(plan.operators))
    check("plan includes pipeline", plan.pipeline is True)

    lookup_ctx = AgentContext(query="华东大区 3 月 GMV 是多少", selected_agents=["insight"],
                              conversation_id="conv_plan2", animate=False, delay_ms=0)
    lookup_plan, _ = build_plan(lookup_ctx)
    print("  lookup plan:", json.dumps(lookup_plan.to_dict(), ensure_ascii=False))
    check("lookup does not force analysis", lookup_plan.operators in ([], ["quality"]),
          str(lookup_plan.operators))
    check("lookup skips pipeline", lookup_plan.pipeline is False)
    lookup_steps = [s["id"] for s in steps_for(lookup_plan)]
    check("lookup step list is short", len(lookup_steps) <= 5, str(lookup_steps))

    print("\n[3-month insight run]")
    events, final = collect("分析近 3 个月 GMV 的异常和趋势", ["insight"])
    artifacts = final.get("artifacts") or []
    kinds = [a["kind"] for a in artifacts]
    dataset = next((a for a in artifacts if a["kind"] == "dataset"), None)
    check("run produced final", bool(final.get("content")))
    check("dataset scope", bool(dataset) and dataset["data"]["range"] == "2026-08-01 → 2026-10-31",
          str(dataset and dataset["data"].get("range")))
    anomaly = next((a for a in artifacts if a["kind"] == "anomaly"), None)
    labels = ((anomaly or {}).get("data", {}).get("chart") or {}).get("labels") or []
    check("anomaly chart starts in window", bool(labels) and labels[0] >= "2026-08-01",
          f"{labels[:1]}..{labels[-1:]}")
    threshold = next((a for a in artifacts if a["kind"] == "threshold"), None)
    if threshold:
        tlabels = ((threshold or {}).get("data", {}).get("chart") or {}).get("labels") or []
        check("threshold chart starts in window", bool(tlabels) and tlabels[0] >= "2026-08-01",
              f"{tlabels[:1]}..{tlabels[-1:]}")
    else:
        check("threshold not required for this plan", True)
    content = final.get("content") or ""
    check("narrative states window", "2026-08-01" in content and "分析窗口" in content, content[:160])
    check("no 24-month leakage", "2024-11-01" not in content and "24 个月" not in content, content[:200])
    check("analysis plan artifact", "analysis_plan" in kinds, str(kinds))

    print("\n[24-month insight run]")
    events2, final2 = collect("分析近 24 个月 GMV 的异常、趋势与动态阈值", ["insight"])
    dataset2 = next((a for a in (final2.get("artifacts") or []) if a["kind"] == "dataset"), None)
    check("24-month dataset scope", bool(dataset2) and dataset2["data"]["range"].startswith("2024-11-01"),
          str(dataset2 and dataset2["data"].get("range")))

    print("\n[insight detail run]")
    events3, final3 = collect("查询10个客户", ["insight"])
    artifacts3 = final3.get("artifacts") or []
    intent3 = next((a["data"]["intent"] for a in artifacts3 if a["kind"] == "intent"), {})
    table3 = next((a["data"] for a in artifacts3 if a["kind"] == "table"), None)
    content3 = final3.get("content") or ""
    check("insight rows intent", intent3.get("query_type") == "rows" and intent3.get("entity") == "customer",
          f"{intent3.get('query_type')}/{intent3.get('entity')}")
    check("insight rows table", bool(table3) and table3["row_count"] == 10,
          str(table3 and table3.get("row_count")))
    check("insight rows narrative", "明细" in content3 and "GMV" not in content3, content3[:120])
    check("insight rows skips pipeline", not any(a["kind"].startswith("pipeline") for a in artifacts3),
          str([a["kind"] for a in artifacts3]))

    print(f"\n{'PASSED' if FAILURES == 0 else f'FAILED ({FAILURES})'}")
    return 0 if FAILURES == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
