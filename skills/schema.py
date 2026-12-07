"""Table and column retrieval skill (shared platform capability)."""
from __future__ import annotations

from agent.registry import SkillResult, skill
from server.schema import search_schema


@skill(
    "schema_search",
    "表列检索",
    "在语义层检索相关的表与字段，返回表粒度、命中列和 join 路径。",
    ("shared", "retrieval"),
)
def schema_search(ctx, args: dict) -> SkillResult:
    query = args.get("query") or ctx.analysis_query or ctx.query
    hits = search_schema(query, limit=int(args.get("limit", 4)))
    ctx.set("schema_hits", [h.__dict__ for h in hits])
    selected = hits[0].table if hits else "fact_orders"
    ctx.set("selected_table", selected)
    artifact = {
        "kind": "schema",
        "title": "表列检索",
        "subtitle": f"语义层 · {len(hits)} 张候选表",
        "data": {
            "query": query,
            "hits": [
                {
                    "table": h.table,
                    "label": h.label,
                    "description": h.description,
                    "score": h.score,
                    "columns": h.columns,
                }
                for h in hits
            ],
            "selected": selected,
            "join_path": "fact_orders.customer_id → dim_customer.customer_id"
            if any("segment" in c["name"] for h in hits for c in h.columns)
            else None,
        },
    }
    ctx.artifact(artifact, "shared")
    return SkillResult(
        summary=f"锁定 {hits[0].label if hits else '订单事实表'}，命中 {sum(len(h.columns) for h in hits)} 个字段",
        artifacts=[artifact],
        detail="语义层表列召回",
    )
