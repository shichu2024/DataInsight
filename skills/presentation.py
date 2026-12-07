"""Presentation skill: turn query rows into KPI, chart and narrative artifacts."""
from __future__ import annotations

from agent.nlu import METRICS, Intent
from agent.registry import SkillResult, skill
from skills.common import PALETTE, delta_pct, fmt_metric, month_label, pct, scale_values, spark_points


@skill(
    "present_result",
    "UI 呈现",
    "把查询结果组织为 KPI、可交互图表和结论摘要，供对话界面直接渲染。",
    ("presentation", "ui"),
)
def present_result(ctx, args: dict) -> SkillResult:
    intent: Intent = ctx.get("intent")
    plan = ctx.get("sql_plan") or {}
    result = ctx.get("query_result") or {}
    total = ctx.get("query_total") or {}
    rows = result.get("rows") or []
    if not intent or not rows:
        return SkillResult(summary="没有可呈现的数据", ok=False)
    if plan.get("mode") == "rows" or intent.query_type == "rows":
        return _present_rows(ctx, intent, plan, result)

    metric = intent.metric
    fmt = METRICS[metric]["format"]
    labels = [month_label(str(r.get("dim"))) if intent.dimension == "order_month" else str(r.get("dim")) for r in rows]
    values = [float(r.get("metric") or 0) for r in rows]
    chart_values, scale, suffix = scale_values(values) if fmt == "currency_wan" else (values, 1, "")
    chart_type = plan.get("chart") or intent.chart_type
    if len(rows) == 1:
        chart_type = "kpi"
    if chart_type == "bar" and len(rows) > 10:
        chart_type = "hbar"
    if metric in {"refund_rate", "margin"}:
        chart_type = "bar" if len(rows) <= 8 else "hbar"
    if chart_type == "hbar" and intent.dimension == "product_name":
        labels = [l if len(l) <= 10 else l[:9] + "…" for l in labels]

    chart_spec = {
        "type": chart_type,
        "title": plan.get("title") or intent.question,
        "labels": labels,
        "series": [
            {
                "name": intent.metric_label,
                "values": chart_values,
                "raw_values": values,
                "color": PALETTE[0],
            }
        ],
        "format": fmt,
        "unit": METRICS[metric]["unit"],
        "value_scale": scale,
        "value_suffix": suffix,
        "dimension": intent.dimension,
        "metric": metric,
    }
    # For donut charts expose the share directly for labels.
    if chart_type == "donut":
        total_value = sum(values) or 1
        chart_spec["shares"] = [pct(v, total_value) for v in values]

    chart_artifact = {
        "kind": "chart",
        "title": "可视化呈现",
        "subtitle": f"{chart_type} · {intent.metric_label}",
        "data": {"spec": chart_spec},
    }
    ctx.artifact(chart_artifact, "query")

    primary = total.get("metric")
    orders = total.get("orders") or total.get("order_count")
    aov = total.get("aov")
    delta = total.get("delta_pct")
    kpi_items = [
        {
            "label": intent.metric_label,
            "value": primary,
            "format": fmt,
            "delta": delta,
            "delta_label": "较上期",
            "tone": "brand" if (delta or 0) >= 0 else "coral",
            "spark": spark_points(chart_values[:18]),
        },
        {
            "label": "订单量",
            "value": orders,
            "format": "number",
            "sub": f"覆盖 {len(rows)} 个{intent.dimension_label}" if intent.dimension else intent.date_label,
            "tone": "ink",
        },
    ]
    if aov:
        kpi_items.append(
            {"label": "客单价", "value": aov, "format": "currency", "sub": "折后口径", "tone": "ink"}
        )
    if intent.dimension and intent.dimension not in {"order_month", "year"}:
        top = max(values) if values else 0
        if metric in {"refund_rate", "margin"}:
            kpi_items.append(
                {
                    "label": "最高" + intent.metric_label,
                    "value": top,
                    "format": "percent",
                    "sub": labels[values.index(top)] if values else "",
                    "tone": "amber",
                }
            )
        else:
            kpi_items.append(
                {
                    "label": "头部集中度",
                    "value": pct(top, sum(values)) if sum(values) else 0,
                    "format": "percent",
                    "sub": labels[values.index(top)] if values else "",
                    "tone": "amber",
                }
            )
    else:
        kpi_items.append(
            {
                "label": "数据行数",
                "value": result.get("row_count"),
                "format": "number",
                "sub": f"{result.get('elapsed_ms', 0)} ms",
                "tone": "ink",
            }
        )
    kpi_artifact = {
        "kind": "kpi",
        "title": "经营快照",
        "subtitle": intent.date_label,
        "data": {"items": kpi_items},
    }
    ctx.artifact(kpi_artifact, "query")

    answer, evidence = _narrative(intent, rows, labels, values, total)
    narrative_artifact = {
        "kind": "narrative",
        "title": "查询结论",
        "data": {"answer": answer, "evidence": evidence, "confidence": intent.confidence},
    }
    ctx.artifact(narrative_artifact, "query")
    ctx.set("query_narrative", {"answer": answer, "evidence": evidence})
    return SkillResult(
        summary="已生成 KPI、图表与结论",
        artifacts=[kpi_artifact, chart_artifact, narrative_artifact],
        detail=f"呈现 {len(rows)} 个数据点",
    )


def _present_rows(ctx, intent: Intent, plan: dict, result: dict) -> SkillResult:
    rows = result.get("rows") or []
    entity_label = {"customer": "客户", "product": "商品", "order": "订单"}.get(
        plan.get("entity") or intent.entity or "", "记录"
    )
    columns = plan.get("columns") or []
    if not columns and rows:
        columns = [{"key": key, "label": key} for key in rows[0].keys()]
    kpi_items = [
        {
            "label": "返回行数",
            "value": len(rows),
            "format": "number",
            "sub": f"{entity_label}明细",
            "tone": "brand",
        },
        {
            "label": "查询耗时",
            "value": result.get("elapsed_ms", 0),
            "format": "number",
            "sub": "ms · SQLite",
            "tone": "ink",
        },
        {
            "label": "字段数",
            "value": len(columns),
            "format": "number",
            "sub": "明细列",
            "tone": "ink",
        },
    ]
    kpi_artifact = {
        "kind": "kpi",
        "title": "明细结果",
        "subtitle": plan.get("title") or f"{entity_label}明细",
        "data": {"items": kpi_items},
    }
    ctx.artifact(kpi_artifact, "query")

    preview = "、".join(str(col.get("label") or col.get("key")) for col in columns[:6]) or "—"
    source_label = "LLM 推理" if plan.get("source") == "llm" else "模板回退"
    answer = (
        f"已返回 **{len(rows)} 条{entity_label}明细**（未做聚合）。\n\n"
        f"字段：{preview}。\n\n"
        f"> 这是明细查询：{source_label}直接返回原始记录，不做 KPI、同比或图表推断。"
    )
    narrative_artifact = {
        "kind": "narrative",
        "title": "查询结论",
        "data": {
            "answer": answer,
            "evidence": [f"返回 {len(rows)} 行", f"实体：{entity_label}", f"列：{preview}"],
            "confidence": intent.confidence,
        },
    }
    ctx.artifact(narrative_artifact, "query")
    ctx.set("query_narrative", {"answer": answer, "evidence": narrative_artifact["data"]["evidence"]})
    return SkillResult(
        summary=f"返回 {len(rows)} 条{entity_label}明细",
        artifacts=[kpi_artifact, narrative_artifact],
        detail="明细模式：不做聚合、同比与图表",
    )


def _narrative(intent: Intent, rows, labels, values, total) -> tuple[str, list[str]]:
    primary = total.get("metric")
    fmt = METRICS[intent.metric]["format"]
    lines = []
    evidence = []
    lines.append(
        f"在 **{intent.date_label}**，{intent.metric_label}合计 **{fmt_metric(primary, intent.metric)}**，"
        f"覆盖 **{int(total.get('orders') or 0)}** 笔订单。"
    )
    if intent.filters:
        lines.append("筛选条件：" + "、".join(f"**{k} = {v}**" for k, v in intent.filters.items()) + "。")

    if intent.dimension == "order_month" and len(values) >= 2:
        growth = delta_pct(values[-1], values[0])
        peak_idx = max(range(len(values)), key=lambda i: values[i])
        low_idx = min(range(len(values)), key=lambda i: values[i])
        if len(values) >= 24:
            current12 = sum(values[-12:])
            previous12 = sum(values[-24:-12])
            growth = delta_pct(current12, previous12) or growth
            lines.append(
                f"近 12 个月合计 **{fmt_metric(current12, intent.metric)}**，"
                f"较前 12 个月 **{growth:+.1f}%**，峰值出现在 **{labels[peak_idx]}**。"
            )
        else:
            lines.append(
                f"趋势从 **{labels[0]}** 的 {fmt_metric(values[0], intent.metric)} 变化到 "
                f"**{labels[-1]}** 的 {fmt_metric(values[-1], intent.metric)}，区间增幅 **{growth:+.1f}%**。"
            )
        lines.append(
            f"峰值出现在 **{labels[peak_idx]}**（{fmt_metric(values[peak_idx], intent.metric)}），"
            f"谷值在 **{labels[low_idx]}**（{fmt_metric(values[low_idx], intent.metric)}）。"
        )
        evidence.append(f"峰值月：{labels[peak_idx]} · {fmt_metric(values[peak_idx], intent.metric)}")
        evidence.append(f"谷值月：{labels[low_idx]} · {fmt_metric(values[low_idx], intent.metric)}")
    elif intent.dimension and values and intent.metric in {"refund_rate", "margin"}:
        order = sorted(range(len(values)), key=lambda i: -values[i])
        top_i, low_i = order[0], order[-1]
        spread = values[top_i] - values[low_i]
        lines.append(
            f"**{labels[top_i]}** 最高，为 **{values[top_i]:.2f}%**；"
            f"**{labels[low_i]}** 最低，为 {values[low_i]:.2f}%；极差 **{spread:.2f} 个百分点**。"
        )
        evidence.append(f"最高：{labels[top_i]} · {values[top_i]:.2f}%")
        evidence.append(f"最低：{labels[low_i]} · {values[low_i]:.2f}%")
    elif intent.dimension and values:
        total_value = sum(values) or 1
        order = sorted(range(len(values)), key=lambda i: -values[i])
        top_i = order[0]
        top3 = sum(values[i] for i in order[:3]) / total_value * 100
        lines.append(
            f"**{labels[top_i]}** 以 {fmt_metric(values[top_i], intent.metric)} 位居第一，"
            f"占比 **{pct(values[top_i], total_value):.1f}%**；前三名合计贡献 **{top3:.1f}%**。"
        )
        if len(order) > 1:
            lines.append(
                f"尾部 **{labels[order[-1]]}** 为 {fmt_metric(values[order[-1]], intent.metric)}，"
                f"仅占 {pct(values[order[-1]], total_value):.1f}%。"
            )
        evidence.append(f"Top 1：{labels[top_i]} · {pct(values[top_i], total_value):.1f}%")
        evidence.append(f"Top 3 集中度：{top3:.1f}%")
    if total.get("delta_pct") is not None:
        direction = "增长" if total["delta_pct"] >= 0 else "下降"
        lines.append(f"与上一等长周期相比，{intent.metric_label}{direction} **{abs(total['delta_pct']):.1f}%**。")
        evidence.append(f"环比：{total['delta_pct']:+.1f}%")
    return "\n\n".join(lines), evidence


def int(value) -> str:
    try:
        return f"{float(value):,.0f}"
    except (TypeError, ValueError):
        return "—"
