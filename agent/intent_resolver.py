"""Resolve user intent with the model, falling back to deterministic rules.

The rule parser is good at dates and metrics but used to default unknown
questions (for example "查询 10 个客户") to GMV.  In model mode the intent is
therefore reviewed by the model first, then validated/merged field by field.
"""
from __future__ import annotations

from datetime import date

from agent import llm
from agent.nlu import DIMENSIONS, METRICS, Intent, has_explicit_time, parse_intent
from server import warehouse
from server.logging_setup import get_logger

log = get_logger("intent")

VALID_INTENT_TYPES = {"trend", "breakdown", "ranking", "comparison", "kpi", "diagnosis", "list"}
VALID_ENTITIES = {"customer", "product", "order"}


def _valid_date(value: str) -> bool:
    try:
        date.fromisoformat(value)
        return True
    except (TypeError, ValueError):
        return False


def _merge(rule: Intent, payload: dict) -> Intent:
    if not isinstance(payload, dict) or not payload:
        return rule

    query_type = str(payload.get("query_type") or "").strip().lower()
    entity = str(payload.get("entity") or "").strip().lower()
    if entity in VALID_ENTITIES:
        rule.entity = entity
    if query_type in {"aggregate", "rows"}:
        rule.query_type = query_type

    metric = str(payload.get("metric") or "").strip()
    if metric in METRICS:
        rule.metric = metric
        rule.metric_label = METRICS[metric]["label"]

    dimension = payload.get("dimension")
    if isinstance(dimension, str) and dimension in DIMENSIONS:
        rule.dimension = dimension
        rule.dimension_label = DIMENSIONS[dimension]["label"]
    elif dimension in {None, "", "null", "None"}:
        rule.dimension = None
        rule.dimension_label = "整体"

    if isinstance(payload.get("filters"), dict):
        for key, value in payload["filters"].items():
            if key in {"region", "category", "channel", "customer_type"} and isinstance(value, (str, int)):
                rule.filters[key] = str(value)

    try:
        top_n = int(payload.get("top_n"))
        if 1 <= top_n <= 200:
            rule.top_n = top_n
    except (TypeError, ValueError):
        pass

    intent_type = str(payload.get("intent_type") or "").strip()
    if intent_type in VALID_INTENT_TYPES:
        rule.intent_type = intent_type

    if not has_explicit_time(rule.question):
        start = str(payload.get("date_start") or "").strip()
        end = str(payload.get("date_end") or "").strip()
        if _valid_date(start) and _valid_date(end) and start <= end:
            rule.date_start = start
            rule.date_end = end

    try:
        confidence = float(payload.get("confidence"))
        rule.confidence = max(0.0, min(1.0, confidence))
    except (TypeError, ValueError):
        pass

    rationale = str(payload.get("rationale") or "").strip()
    if rationale:
        rule.rationale = rationale[:300]

    # Rows mode wins over aggregate fields: a detail request must not be turned
    # into a GMV aggregate by a partial model response.
    if rule.query_type == "rows":
        rule.metric = "rows"
        rule.metric_label = "明细"
        rule.dimension = None
        rule.dimension_label = "明细"
        rule.chart_type = "table"
        rule.intent_type = "list" if rule.intent_type not in {"list"} else rule.intent_type
        rule.entity = rule.entity or "order"
        rule.rationale = rule.rationale or f"明细查询：返回 {rule.top_n} 条 {rule.entity} 记录"
    elif rule.intent_type == "list" and rule.entity:
        # The model said "list" but not rows mode; keep it consistent.
        rule.query_type = "rows"
        rule.metric = "rows"
        rule.metric_label = "明细"
        rule.dimension = None
        rule.dimension_label = "明细"
        rule.chart_type = "table"

    # Clamp to the warehouse's real date range.
    try:
        min_day, max_day = warehouse.order_date_range()
        if min_day and rule.date_start < min_day:
            rule.date_start = min_day
        if max_day and rule.date_end > max_day:
            rule.date_end = max_day
        if rule.date_start > rule.date_end:
            rule.date_start, rule.date_end = rule.date_end, rule.date_start
    except Exception:  # noqa: BLE001 - bounds are best effort
        pass
    return rule


def resolve_intent(question: str, use_llm: bool = True) -> Intent:
    rule = parse_intent(question)
    if not use_llm or not llm.available():
        return rule
    try:
        payload = llm.parse_intent(question)
    except Exception as exc:  # noqa: BLE001 - rules remain authoritative
        log.warning("intent model failed: %s", str(exc)[:200])
        return rule
    merged = _merge(rule, payload)
    merged.source = "llm"
    if merged.query_type != rule.query_type or merged.metric != rule.metric:
        log.info(
            "intent model corrected query_type=%s metric=%s entity=%s top_n=%s",
            merged.query_type,
            merged.metric,
            merged.entity,
            merged.top_n,
        )
    return merged
