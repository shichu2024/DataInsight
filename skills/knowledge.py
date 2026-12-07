"""Knowledge retrieval skill (shared platform capability)."""
from __future__ import annotations

from agent.registry import SkillResult, skill
from server.knowledge import KB


@skill(
    "knowledge_search",
    "知识检索",
    "检索指标口径、数据字典、业务规则与分析 playbook，为后续 NL2SQL 和分析提供上下文。",
    ("shared", "retrieval"),
)
def knowledge_search(ctx, args: dict) -> SkillResult:
    query = args.get("query") or ctx.analysis_query or ctx.query
    hits = KB.search(query, limit=int(args.get("limit", 3)))
    ctx.set("knowledge_hits", hits)
    artifact = {
        "kind": "knowledge",
        "title": "知识检索",
        "subtitle": f"BM25 · {len(hits)} 条命中",
        "data": {"query": query, "results": hits, "stats": KB.stats()},
    }
    ctx.artifact(artifact, "shared")
    return SkillResult(
        summary=f"命中 {len(hits)} 条知识：{'、'.join(h['title'] for h in hits)}",
        artifacts=[artifact],
        detail="检索指标口径与业务规则",
    )
