"""Verify LLM-driven NL2SQL (and template fallback).

Run with the app stopped (direct agent run):
    DATAINSIGHT_LLM=auto python scripts/smoke_nl2sql.py
    DATAINSIGHT_LLM=off  python scripts/smoke_nl2sql.py
"""
from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from agent.orchestrator import run_turn  # noqa: E402

CASES = [
    ("查询 2026 年各品类销售额", "category", "revenue"),
    ("2026 年各渠道退款率是多少", "channel", "refund_rate"),
    ("近 3 个月华东大区 GMV 趋势", "order_month", "revenue"),
]

FAILURES = 0


def check(label: str, condition: bool, detail: str = "") -> None:
    global FAILURES
    if condition:
        print(f"  ✓ {label}")
    else:
        FAILURES += 1
        print(f"  ✗ {label} {detail}")


def collect(query: str) -> tuple[list[dict], dict]:
    events: list[dict] = []

    def emit(event: dict) -> None:
        events.append(event)

    run_turn("conv_nl2sql", query, ["query"], [], emit, animate=False, delay_ms=0)
    final = next((e for e in reversed(events) if e["type"] == "final"), None) or {}
    return events, final


ROWS_CASES = [
    ("查询10个客户", "customer", "dim_customer", 10),
    ("列出前5个商品", "product", "dim_product", 5),
    ("查询最近10个订单", "order", "fact_orders", 10),
]


def check_rows(query: str, entity: str, table_name: str, limit: int) -> None:
    print(f"\n[rows: {query}]")
    _events, final = collect(query)
    artifacts = final.get("artifacts") or []
    intent_art = next((a for a in artifacts if a["kind"] == "intent"), None)
    sql_art = next((a for a in artifacts if a["kind"] == "sql"), None)
    table = next((a for a in artifacts if a["kind"] == "table"), None)
    kpi = next((a for a in artifacts if a["kind"] == "kpi"), None)
    content = final.get("content") or ""
    if not (intent_art and sql_art and table):
        check("rows artifacts", False, str([a["kind"] for a in artifacts]))
        return
    intent = intent_art["data"]["intent"]
    sql = sql_art["data"]
    print("  intent:", intent.get("query_type"), intent.get("entity"), intent.get("metric"), "| source:", sql.get("source"))
    print("  sql:", " ".join(sql["sql"].split())[:170])
    check("rows intent", intent.get("query_type") == "rows" and intent.get("entity") == entity,
          f"{intent.get('query_type')}/{intent.get('entity')}")
    check("not GMV aggregate", intent.get("metric") == "rows", str(intent.get("metric")))
    check("source", sql.get("source") in {"llm", "template"}, str(sql.get("source")))
    check("known table", table_name in sql["sql"].lower(), sql["sql"][:100])
    check("no sum(revenue)", "sum(revenue)" not in sql["sql"].lower().replace(" ", ""), sql["sql"][:120])
    check("row count", table["data"]["row_count"] == limit, str(table["data"]["row_count"]))
    check("narrative is rows", "明细" in content and "GMV" not in content and "合计" not in content, content[:160])
    labels = [item.get("label") for item in ((kpi or {}).get("data", {}).get("items") or [])]
    check("kpi is rows", "返回行数" in labels and "GMV" not in labels, str(labels))


def main() -> int:
    for query, expected_dim, expected_metric in CASES:
        print(f"\n[{query}]")
        events, final = collect(query)
        artifacts = final.get("artifacts") or []
        sql_art = next((a for a in artifacts if a["kind"] == "sql"), None)
        table = next((a for a in artifacts if a["kind"] == "table"), None)
        chart = next((a for a in artifacts if a["kind"] == "chart"), None)
        check("sql artifact", bool(sql_art))
        if not sql_art:
            continue
        data = sql_art["data"]
        source = data.get("source")
        print("  source:", source, "| model:", data.get("model"), "| sql:", " ".join(data["sql"].split())[:120])
        if data.get("fallback_reason"):
            print("  fallback:", data["fallback_reason"][:120])
        check("source recorded", source in {"llm", "template"}, str(source))
        check("single readonly select", data["sql"].lstrip().lower().startswith("select"))
        check("excludes cancelled", "cancelled" in data["sql"].lower())
        check("window in sql", source == "template" or
              data.get("checks", {}).get("window", "").split(" → ")[0] in data["sql"] or
              data.get("checks", {}).get("window", "").split(" → ")[0][:7] in data["sql"],
              str(data.get("checks", {}).get("window")))
        check("execution produced rows", bool(table) and table["data"]["row_count"] > 0,
              str(table and table["data"].get("row_count")))
        check("chart produced", bool(chart))
        plan = next((e for e in events if e["type"] == "artifact" and e["artifact"]["kind"] == "sql"), None)
        if plan:
            dims = data.get("checks", {}).get("tables") or []
            check("known tables", set(dims) <= {"fact_orders", "dim_customer", "dim_product", "dim_region", "marketing_spend"},
                  str(dims))
        # metric/dimension alignment with the question (best effort)
        intent_art = next((a for a in artifacts if a["kind"] == "intent"), None)
        if intent_art:
            intent = intent_art["data"]["intent"]
            print("  intent:", intent.get("metric"), "/", intent.get("dimension"))
            check("metric aligned", intent.get("metric") == expected_metric, str(intent.get("metric")))
            if expected_dim:
                check("dimension aligned", intent.get("dimension") == expected_dim, str(intent.get("dimension")))

    # KPI path: no dimension
    print("\n[近 12 个月 GMV 是多少]")
    events, final = collect("近 12 个月 GMV 是多少")
    sql_art = next((a for a in (final.get("artifacts") or []) if a["kind"] == "sql"), None)
    kpi = next((a for a in (final.get("artifacts") or []) if a["kind"] == "kpi"), None)
    check("kpi sql", bool(sql_art))
    check("kpi card", bool(kpi))
    if sql_art:
        text = sql_art["data"]["sql"].lower()
        check("no group by for kpi", "group by" not in text, " ".join(text.split())[:120])

    for query, entity, table_name, limit in ROWS_CASES:
        check_rows(query, entity, table_name, limit)

    # Invalid model SQL must fall back to the deterministic template.
    from agent import llm

    if llm.available():
        print("\n[invalid LLM SQL fallback]")
        original = llm.generate_nl2sql
        try:
            llm.generate_nl2sql = lambda *a, **k: {
                "sql": "SELECT * FROM secret_table WHERE order_date >= '2026-01-01'",
                "metric": "revenue",
                "dimension": "category",
            }
            events, final = collect("查询 2026 年各品类销售额")
            sql_art = next((a for a in (final.get("artifacts") or []) if a["kind"] == "sql"), None)
            check("fallback to template", bool(sql_art) and sql_art["data"]["source"] == "template", str(sql_art and sql_art["data"]["source"]))
            check("fallback reason recorded", bool(sql_art) and "未知表" in (sql_art["data"].get("fallback_reason") or ""),
                  str(sql_art and sql_art["data"].get("fallback_reason")))
            table = next((a for a in (final.get("artifacts") or []) if a["kind"] == "table"), None)
            check("fallback still executes", bool(table) and table["data"]["row_count"] > 0)
        finally:
            llm.generate_nl2sql = original

    print(f"\n{'PASSED' if FAILURES == 0 else f'FAILED ({FAILURES})'}")
    return 0 if FAILURES == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
