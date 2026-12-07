"""NL2SQL pipeline skills.

SQL generation is model-driven when a model route is available:

    question + intent + schema + metric rules + window
        → LLM writes one read-only SELECT
        → SQL guard validates (single statement, read-only, LIMIT)
        → table allow-list + window compliance checks
        → execute; any failure falls back to the deterministic template

The template remains as an offline/fallback path so the demo never breaks, but
the default path is LLM reasoning rather than intent→SQL struct conversion.
"""
from __future__ import annotations

import re
from dataclasses import replace

from agent import llm
from agent.intent_resolver import resolve_intent
from agent.nlu import (
    CATEGORIES,
    CHANNELS,
    DIMENSIONS,
    METRICS,
    REGIONS,
    Intent,
    build_sql,
    comparison_sql,
    parse_intent,
)
from agent.registry import SkillResult, skill
from server import warehouse
from server.schema import TABLE_META
from tools import sql_guard

MAX_ROWS = 5000
_VALUE_CACHE: dict[str, list[str]] = {}
ROW_LABELS = {
    "customer_id": "客户ID",
    "customer_name": "客户名称",
    "segment": "客户分层",
    "region": "大区",
    "signup_date": "注册日期",
    "lifetime_value": "生命周期价值",
    "product_id": "商品ID",
    "product_name": "商品名称",
    "category": "品类",
    "unit_price": "单价",
    "unit_cost": "成本",
    "launch_date": "上市日期",
    "order_id": "订单号",
    "order_date": "下单日期",
    "channel": "渠道",
    "revenue": "收入",
    "status": "状态",
}


def _allowed_values() -> dict:
    if _VALUE_CACHE:
        return _VALUE_CACHE
    hints = {
        "category": list(CATEGORIES),
        "region": list(REGIONS),
        "channel": list(CHANNELS),
        "customer_type": ["新客", "老客"],
    }
    try:
        rows = warehouse.query(
            "SELECT DISTINCT category, region, channel FROM fact_orders LIMIT 200",
            (),
            max_rows=200,
        )["rows"]
        for key in ("category", "region", "channel"):
            values = sorted({str(row[key]) for row in rows if row.get(key)})
            if values:
                hints[key] = values
    except Exception:  # noqa: BLE001 - hints are optional
        pass
    _VALUE_CACHE.update(hints)
    return hints


def _schema_text(ctx) -> str:
    lines: list[str] = []
    for name, meta in TABLE_META.items():
        columns = ", ".join(f"{col} {spec[2]}" for col, spec in meta["columns"].items())
        lines.append(f"- {name}（{meta['label']}，粒度 {meta['grain']}）: {columns}")
    hits = ctx.get("schema_hits") or []
    if hits:
        top = hits[0]
        columns = ", ".join(col.get("name", "") for col in (top.get("columns") or [])[:10])
        lines.append(f"语义层高相关表: {top.get('table')}；相关列: {columns}")
    return "\n".join(lines)


def _knowledge_text(ctx) -> str:
    hits = ctx.get("knowledge_hits") or []
    if not hits:
        return "GMV=SUM(revenue) 排除取消订单；订单量=COUNT(DISTINCT order_id)；退款率=SUM(is_refund)/COUNT(*)。"
    return "\n".join(f"- {hit.get('title')}: {hit.get('snippet')}" for hit in hits[:3])


def _tables_in(sql: str) -> set[str]:
    return set(re.findall(r"\b(?:from|join)\s+([a-zA-Z_][\w]*)", sql, re.I))


def _window_respected(sql: str, start: str, end: str) -> bool:
    start_tokens = {start, start[:7], start.replace("-", "")}
    end_tokens = {end, end[:7], end.replace("-", "")}
    return any(token in sql for token in start_tokens) and any(token in sql for token in end_tokens)


def _infer_dimension(sql: str) -> tuple[str | None, bool]:
    """Infer the output dimension from the SQL's ``dim`` alias expression."""
    match = re.search(r"select\s+(.*?)\s+from\b", sql, re.I | re.S)
    if not match:
        return None, False
    first = match.group(1).split(",")[0]
    if not re.search(r"\bas\s+dim\b", first, re.I):
        return None, False
    expr = re.sub(r"\bas\s+dim\b.*", "", first, flags=re.I)
    stop = {"cast", "as", "text", "integer", "real", "f", "c"}
    for key, spec in DIMENSIONS.items():
        tokens = [t for t in re.findall(r"[a-zA-Z_][\w]*", spec["sql"]) if t.lower() not in stop]
        if any(re.search(rf"\b{re.escape(token)}\b", expr) for token in tokens):
            return key, True
    return None, True


def _validate_llm_sql(sql: str, start: str, end: str, mode: str = "aggregate") -> tuple[str, str]:
    cleaned = sql_guard.validate(sql, max_rows=MAX_ROWS)
    if not re.match(r"^(select|with)\b", cleaned, re.I):
        raise sql_guard.SQLRejected("SQL 必须以 SELECT/WITH 开头")
    tables = _tables_in(cleaned)
    unknown = tables - set(TABLE_META)
    if unknown:
        raise sql_guard.SQLRejected(f"SQL 引用了未知表：{', '.join(sorted(unknown))}")
    # Aggregate questions must pin the user window. Detail rows of dimension
    # tables (customers/products) have no order_date, so the check only applies
    # to fact_orders.
    if mode == "aggregate" or "fact_orders" in tables:
        if not _window_respected(cleaned, start, end):
            raise sql_guard.SQLRejected("SQL 未遵守用户时间窗口")
    return cleaned, "ok"


def _update_intent(intent: Intent, payload: dict) -> Intent:
    metric = str(payload.get("metric") or "").strip()
    dimension = payload.get("dimension")
    if metric in METRICS:
        intent.metric = metric
        intent.metric_label = METRICS[metric]["label"]
    if dimension in DIMENSIONS:
        intent.dimension = str(dimension)
        intent.dimension_label = DIMENSIONS[str(dimension)]["label"]
    elif dimension in {None, "", "null", "None"}:
        intent.dimension = None
        intent.dimension_label = "整体"
    chart = str(payload.get("chart") or "").strip()
    if chart in {"line", "bar", "hbar", "donut", "kpi"}:
        intent.chart_type = chart
    return intent


def _enforce_row_limit(sql: str, limit: int) -> str:
    body = sql.strip().rstrip(";")
    match = list(re.finditer(r"\blimit\s+(\d+)\s*$", body, re.I))
    if not match:
        return f"{body} LIMIT {limit}"
    current = int(match[-1].group(1))
    if current <= limit:
        return body
    start, end = match[-1].span(1)
    return body[:start] + str(limit) + body[end:]


def _row_plan(intent: Intent, cleaned: str, payload: dict) -> dict:
    intent.query_type = "rows"
    intent.metric = "rows"
    intent.metric_label = "明细"
    intent.dimension = None
    intent.dimension_label = "明细"
    intent.chart_type = "table"
    intent.intent_type = "list"
    entity = str(payload.get("entity") or intent.entity or "order").strip().lower()
    if entity not in {"customer", "product", "order"}:
        entity = intent.entity or "order"
    intent.entity = entity
    columns = []
    for col in payload.get("columns") or []:
        if isinstance(col, dict) and col.get("key"):
            columns.append(
                {
                    "key": str(col["key"]),
                    "label": str(col.get("label") or col["key"]),
                    "type": str(col.get("type") or "text"),
                }
            )
    return {
        "sql": cleaned,
        "params": (),
        "title": f"{intent.top_n} 条{entity}明细",
        "dimension": None,
        "dimension_label": "明细",
        "metric": "rows",
        "metric_label": "明细",
        "chart": "table",
        "format": "number",
        "unit": "行",
        "mode": "rows",
        "entity": entity,
        "columns": columns,
        "source": "llm",
        "confidence": payload.get("confidence"),
        "explanation": str(payload.get("explanation") or "")[:300],
        "rationale": str(payload.get("rationale") or "")[:400],
        "model": llm.status().get("model", ""),
    }


def _llm_plan(ctx, intent: Intent) -> dict | None:
    if not llm.available():
        return None
    window = {"start": intent.date_start, "end": intent.date_end, "label": intent.date_label}
    payload = llm.generate_nl2sql(
        ctx.analysis_query or ctx.query,
        intent.to_dict(),
        _schema_text(ctx),
        _knowledge_text(ctx),
        window,
        _allowed_values(),
    )
    sql = str(payload.get("sql") or "").strip()
    if not sql:
        return None
    mode = "rows" if intent.query_type == "rows" or str(payload.get("mode") or "").lower() == "rows" else "aggregate"
    if mode == "rows":
        sql = _enforce_row_limit(sql, max(1, min(int(intent.top_n or 10), 200)))
    cleaned, _ = _validate_llm_sql(sql, intent.date_start, intent.date_end, mode)
    if mode == "rows":
        return _row_plan(intent, cleaned, payload)

    intent = _update_intent(intent, payload)
    # The SQL is the source of truth: if the dim alias groups by another known
    # column, follow the SQL so labels/match formatting stay correct.
    inferred, has_dim_alias = _infer_dimension(cleaned)
    claims_dimension = str(payload.get("dimension") or "").strip() not in {"", "null", "None"}
    if claims_dimension and not has_dim_alias:
        raise sql_guard.SQLRejected("模型声明了维度但 SQL 缺少 dim 别名")
    if has_dim_alias and inferred:
        intent.dimension = inferred
        intent.dimension_label = DIMENSIONS[inferred]["label"]
    elif has_dim_alias and not inferred:
        raise sql_guard.SQLRejected("无法从 SQL 的 dim 别名识别维度")
    elif not has_dim_alias:
        intent.dimension = None
        intent.dimension_label = "整体"
    format_spec = METRICS[intent.metric]
    plan = {
        "sql": cleaned,
        "params": (),
        "title": build_sql(intent)["title"],
        "dimension": intent.dimension,
        "dimension_label": intent.dimension_label,
        "metric": intent.metric,
        "metric_label": intent.metric_label,
        "chart": intent.chart_type,
        "format": format_spec["format"],
        "unit": format_spec["unit"],
        "source": "llm",
        "confidence": payload.get("confidence"),
        "explanation": str(payload.get("explanation") or "")[:300],
        "rationale": str(payload.get("rationale") or "")[:400],
        "model": llm.status().get("model", ""),
    }
    return plan


@skill(
    "intent_parse",
    "意图识别",
    "把自然语言问题解析为指标、维度、时间范围、过滤条件与任务类型。",
    ("query", "reasoning"),
)
def intent_parse(ctx, args: dict) -> SkillResult:
    # Reuse the intent computed by the adaptive planner when available so the
    # window shown to the user and the window used by SQL agree.
    intent = ctx.get("intent")
    if intent is None or args.get("force"):
        intent = resolve_intent(ctx.analysis_query or ctx.query)
    ctx.set("intent", intent)
    entities = [
        {"label": "指标", "value": intent.metric_label},
        {"label": "时间", "value": intent.date_label},
    ]
    if intent.dimension:
        entities.append({"label": "维度", "value": intent.dimension_label})
    for key, value in intent.filters.items():
        entities.append({"label": key, "value": value})
    if intent.comparison:
        entities.append({"label": "对比", "value": intent.comparison})

    artifact = {
        "kind": "intent",
        "title": "意图识别",
        "subtitle": f"置信度 {intent.confidence * 100:.0f}%",
        "data": {
            "intent": intent.to_dict(),
            "entities": entities,
            "confidence": intent.confidence,
            "rationale": intent.rationale,
            "route": f"{intent.intent_type} · {intent.metric_label}",
            "source": intent.source,
            "query_type": intent.query_type,
            "entity": intent.entity,
        },
    }
    ctx.artifact(artifact, ctx.current_agent or "query")
    return SkillResult(
        summary=f"{intent.intent_type} / {intent.metric_label} / {intent.date_label}",
        artifacts=[artifact],
        detail=intent.rationale,
    )


@skill(
    "sql_generate",
    "SQL 生成",
    "用 LLM 推理把自然语言问题翻译为只读 SQL；模型不可用或校验失败时回退模板。",
    ("query", "sql", "nl2sql"),
)
def sql_generate(ctx, args: dict) -> SkillResult:
    intent: Intent = ctx.get("intent") or parse_intent(ctx.query)
    source = "template"
    fallback_reason = ""

    plan = None
    if not args.get("force_template"):
        try:
            plan = _llm_plan(ctx, intent)
            if plan:
                source = "llm"
        except Exception as exc:  # noqa: BLE001 - fall back to the template
            fallback_reason = f"{type(exc).__name__}: {exc}"[:240]

    if plan is None:
        plan = build_sql(intent)
        plan["sql"] = sql_guard.validate(plan["sql"], max_rows=MAX_ROWS)
        plan["source"] = "template"
        plan["explanation"] = (
            f"按 {plan['dimension_label'] or '整体'} 聚合 {plan['metric_label']}，"
            f"时间范围 {intent.date_label}。"
        )
        plan["rationale"] = "模型不可用或生成结果未通过校验，使用确定性模板保证可执行。"

    ctx.set("intent", intent)
    ctx.set("sql_plan", plan)
    checks = sql_guard.summary(plan["sql"])
    checks["estimated_scan"] = warehouse.estimate_scan(intent.date_start, intent.date_end)["rows"]
    checks["window"] = f"{intent.date_start} → {intent.date_end}"
    checks["tables"] = sorted(_tables_in(plan["sql"]))
    artifact = {
        "kind": "sql",
        "title": "NL2SQL",
        "subtitle": ("LLM 推理 · 只读校验通过" if source == "llm" else "模板回退 · 只读校验通过"),
        "data": {
            "sql": plan["sql"],
            "explanation": plan.get("explanation") or "",
            "rationale": plan.get("rationale") or "",
            "source": source,
            "model": plan.get("model") or "",
            "confidence": plan.get("confidence"),
            "fallback_reason": fallback_reason,
            "checks": checks,
            "dialect": "SQLite 3",
        },
    }
    ctx.artifact(artifact, "query")
    if source == "llm":
        summary = "LLM 推理生成只读 SQL，并通过安全与窗口校验"
        detail = plan.get("rationale") or "模型生成 · 单语句 · 只读 · 窗口内"
    else:
        summary = "使用模板生成只读 SQL" + (f"（{fallback_reason.split(':')[0]}）" if fallback_reason else "")
        detail = fallback_reason or "SELECT · 单语句 · 只读 · LIMIT"
    return SkillResult(summary=summary, artifacts=[artifact], detail=detail)


@skill(
    "sql_execute",
    "数据查询",
    "在只读查询引擎执行 SQL；LLM SQL 失败时自动回退模板并重试。",
    ("query", "execution"),
)
def sql_execute(ctx, args: dict) -> SkillResult:
    intent: Intent = ctx.get("intent") or parse_intent(ctx.query)
    plan = ctx.get("sql_plan") or build_sql(intent)
    fallback_note = ""
    try:
        result = warehouse.query(plan["sql"], plan.get("params") or (), max_rows=MAX_ROWS)
    except Exception as exc:  # noqa: BLE001 - fall back to the deterministic SQL
        if plan.get("source") != "llm":
            raise
        fallback_note = f"LLM SQL 执行失败，已回退模板：{exc}"[:240]
        plan = build_sql(intent)
        plan["sql"] = sql_guard.validate(plan["sql"], max_rows=MAX_ROWS)
        plan["source"] = "template-fallback"
        ctx.set("sql_plan", plan)
        result = warehouse.query(plan["sql"], plan.get("params") or (), max_rows=MAX_ROWS)

    rows = result["rows"]
    ctx.set("query_result", {**result, "plan": plan})
    is_rows = plan.get("mode") == "rows"
    comparison = None

    if is_rows:
        total = {"rows": result["row_count"], "count": result["row_count"]}
        ctx.set("query_total", total)
        ctx.set("query_comparison", None)
    else:
        # Overall total for KPI cards (deterministic, so formatting stays stable).
        total_intent = replace(intent, dimension=None, intent_type="kpi")
        total_plan = build_sql(total_intent)
        total_rows = warehouse.query(total_plan["sql"], total_plan.get("params", ()), max_rows=2)["rows"]
        total = total_rows[0] if total_rows else {}
        ctx.set("query_total", total)

        # Period-over-period comparison (skip for very long ranges where the
        # previous window has little/no overlap with the warehouse).
        comparison = None
        from datetime import date

        span = (date.fromisoformat(intent.date_end) - date.fromisoformat(intent.date_start)).days + 1
        if span <= 400 and total:
            try:
                c_sql, c_params = comparison_sql(intent)
                c_rows = warehouse.query(c_sql, c_params, max_rows=4)["rows"]
                comparison = {row["period"]: row for row in c_rows}
                current = comparison.get("current", {})
                previous = comparison.get("previous", {})
                if previous.get("metric"):
                    total["delta_pct"] = round(
                        (float(current.get("metric") or 0) - float(previous["metric"])) / abs(float(previous["metric"])) * 100,
                        1,
                    )
                    total["previous_metric"] = previous["metric"]
            except Exception:
                comparison = None
        ctx.set("query_comparison", comparison)
        ctx.set("query_total", total)

    labels = {
        "dim": plan["dimension_label"] or "维度",
        "metric": plan["metric_label"],
        "orders": "订单量",
        "refunds": "退款单数",
        "order_count": "订单量",
        "aov": "客单价",
        "refund_rate": "退款率",
        "margin": "利润率",
        "profit": "利润",
        "revenue": "收入",
        "quantity": "销量",
        "customers": "客户数",
        "_one": "",
    }
    column_formats = {
        "dim": "text",
        "metric": plan["format"],
        "orders": "number",
        "order_count": "number",
        "refunds": "number",
        "quantity": "number",
        "customers": "number",
        "aov": "currency",
        "refund_rate": "percent",
        "margin": "percent",
        "profit": "currency_wan",
        "revenue": "currency_wan",
    }
    if is_rows:
        text_keys = {
            "customer_id", "customer_name", "segment", "region", "signup_date",
            "product_id", "product_name", "category", "launch_date",
            "order_id", "order_date", "status", "channel",
        }
        columns = plan.get("columns") or []
        if not columns:
            columns = [
                {
                    "key": col,
                    "label": ROW_LABELS.get(col, col),
                    "type": "text" if col in text_keys else "number",
                    "format": "text" if col in text_keys else
                    ("currency" if col in {"lifetime_value", "unit_price", "unit_cost"} else
                     "currency_wan" if col == "revenue" else "number"),
                }
                for col in result["columns"]
            ]
        else:
            for col in columns:
                col.setdefault("format", "text" if col.get("type") == "text" else "number")
    else:
        columns = [
            {
                "key": col,
                "label": labels.get(col, col),
                "type": "number" if col != "dim" else "text",
                "format": column_formats.get(col, "number"),
            }
            for col in result["columns"]
        ]
    artifact = {
        "kind": "table",
        "title": "数据查询",
        "subtitle": f"{result['row_count']} 行 · {result['elapsed_ms']} ms",
        "data": {
            "columns": columns,
            "rows": rows,
            "row_count": result["row_count"],
            "truncated": result["truncated"],
            "elapsed_ms": result["elapsed_ms"],
            "total": total,
            "comparison": comparison,
            "format": plan["format"],
            "source": plan.get("source"),
            "mode": plan.get("mode", "aggregate"),
            "entity": plan.get("entity", ""),
        },
    }
    ctx.artifact(artifact, "query")
    detail = f"{result['elapsed_ms']} ms · SQLite 本地引擎"
    if fallback_note:
        detail += f" · {fallback_note}"
    return SkillResult(
        summary=f"查询返回 {result['row_count']} 行，扫描约 {warehouse.estimate_scan(intent.date_start, intent.date_end)['rows']:,} 行",
        artifacts=[artifact],
        detail=detail,
    )
