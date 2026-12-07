"""Verify the full LLM reasoning chain: intent → plan → NL2SQL → pipeline → deck.

Run with the app stopped:
    DATAINSIGHT_LLM=auto python scripts/smoke_llm_chain.py
The script exits 0 and prints SKIP when no model route is available.
"""
from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from agent import llm  # noqa: E402
from agent.orchestrator import run_turn  # noqa: E402

FAILURES = 0


def check(label: str, condition: bool, detail: str = "") -> None:
    global FAILURES
    if condition:
        print(f"  ✓ {label}")
    else:
        FAILURES += 1
        print(f"  ✗ {label} {detail}")


def collect(query: str, agents: list[str]) -> dict:
    events: list[dict] = []

    def emit(event: dict) -> None:
        events.append(event)

    run_turn("conv_llm_chain", query, agents, [], emit, animate=False, delay_ms=0)
    return next((e for e in reversed(events) if e["type"] == "final"), {}) or {}


def main() -> int:
    if not llm.available():
        print("SKIP: no LLM route")
        return 0
    print("route:", llm.status().get("provider"), llm.status().get("model"))

    print("\n[intent + NL2SQL]")
    final = collect("查询10个客户", ["query"])
    arts = final.get("artifacts") or []
    intent = next((a["data"] for a in arts if a["kind"] == "intent"), {})
    sql = next((a["data"] for a in arts if a["kind"] == "sql"), {})
    check("intent source=llm", intent.get("source") == "llm", str(intent.get("source")))
    check("rows intent", intent.get("query_type") == "rows" and intent.get("entity") == "customer",
          f"{intent.get('query_type')}/{intent.get('entity')}")
    check("nl2sql source=llm", sql.get("source") == "llm", str(sql.get("source")))

    print("\n[insight plan + pipeline + synthesis]")
    final = collect("分析近 3 个月 GMV 的异常和趋势", ["insight"])
    arts = final.get("artifacts") or []
    plan = next((a["data"] for a in arts if a["kind"] == "analysis_plan"), {})
    pipe = next((a["data"] for a in arts if a["kind"] == "pipeline_plan"), {})
    run = next((a["data"] for a in arts if a["kind"] == "pipeline_run"), {})
    board = next((a["data"] for a in arts if a["kind"] == "insight_board"), {})
    check("plan source=llm", plan.get("source") == "llm", str(plan.get("source")))
    check("pipeline blueprint=llm", pipe.get("strategy") == "llm", str(pipe.get("strategy")))
    check("pipeline executed", bool(run.get("ok")) and (run.get("counts") or {}).get("error", 1) == 0,
          str(run.get("counts")))
    check("board reflection", bool(board.get("model_reflection")), str(board.get("model_reflection")))

    print("\n[report deck]")
    final = collect("基于 2026 年经营数据生成一份经营复盘报告", ["report"])
    deck = next((a["data"] for a in (final.get("artifacts") or []) if a["kind"] == "deck_outline"), {})
    check("deck source=llm", deck.get("source") == "llm", str(deck.get("source")))
    check("deck has 7 slides", len(deck.get("slides") or []) == 7, str(len(deck.get("slides") or [])))

    print(f"\n{'PASSED' if FAILURES == 0 else f'FAILED ({FAILURES})'}")
    return 0 if FAILURES == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
