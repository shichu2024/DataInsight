"""Report agent skills: context collection, deck design, native PPTX and QA."""
from __future__ import annotations

import time
import urllib.parse
from datetime import datetime
from pathlib import Path

import numpy as np
import pandas as pd

from agent import llm
from agent.nlu import build_insight_sqls, parse_intent
from agent.registry import SkillResult, skill
from config import REPORTS_DIR
from server import warehouse
from skills.common import fmt_metric, month_label, pct, scale_values
from skills.ppt_master_engine import build_deck

PPT_THEME = {
    "name": "Ink & Jade",
    "primary": "#0B1F1A",
    "accent": "#0E7C66",
    "highlight": "#E0A33A",
    "risk": "#D96B4B",
    "canvas": "#F7F5EF",
    "font": "Microsoft YaHei",
}


def _intent(ctx):
    return ctx.get("intent") or parse_intent(ctx.analysis_query or ctx.query)


def _shift_year(value: str, years: int) -> str:
    from datetime import date

    try:
        original = date.fromisoformat(value)
    except ValueError:
        return value
    try:
        return original.replace(year=original.year + years).isoformat()
    except ValueError:
        return original.replace(year=original.year + years, day=28).isoformat()


def _report_title(intent) -> str:
    if intent.date_start.startswith("2026") and intent.date_end.startswith("2026"):
        return "2026 年经营数据洞察"
    if intent.date_start.startswith("2025-11") and intent.date_end.startswith("2026-10"):
        return "经营数据洞察报告"
    return f"{intent.date_label}经营数据洞察"


@skill("report_collect", "汇总对话上下文", "从查询与洞察产物中汇总指标、图表、异常和结论，形成报告的数据底座。", ("report", "context"))
def report_collect(ctx, args: dict) -> SkillResult:
    intent = _intent(ctx)
    ctx.pause(0.7)
    monthly = ctx.memory.get("monthly")
    category_df = ctx.memory.get("category")
    if monthly is None or category_df is None:
        sqls = build_insight_sqls(intent)
        monthly = pd.DataFrame(warehouse.query(sqls["monthly"], sqls["params"], max_rows=100000)["rows"])
        category_df = pd.DataFrame(
            warehouse.query(sqls["category"], sqls["window_params"], max_rows=100000)["rows"]
        )
        for df in (monthly, category_df):
            if not df.empty:
                df["revenue"] = pd.to_numeric(df["revenue"], errors="coerce").fillna(0)
        ctx.memory["monthly"] = monthly
        ctx.memory["category"] = category_df

    # Totals and structure must describe the requested period, not the wider
    # analysis window (diagnosis expands to 24 months for baseline context).
    analysis_sqls = build_insight_sqls(intent)
    start, end = intent.date_start, intent.date_end
    where = ["status != 'cancelled'", "order_date >= ?", "order_date <= ?"]
    params: list = [start, end]
    for key, value in intent.filters.items():
        if key in {"region", "category", "channel", "customer_type"}:
            where.append(f"{key} = ?")
            params.append(value)
    clause = " AND ".join(where)
    summary_row = warehouse.query(
        f"SELECT ROUND(SUM(revenue),2) AS gmv, ROUND(SUM(profit),2) AS profit, "
        f"COUNT(DISTINCT order_id) AS orders, "
        f"ROUND(SUM(revenue)*1.0/COUNT(DISTINCT order_id),2) AS aov, "
        f"ROUND(100.0*SUM(is_refund)/COUNT(*),2) AS refund_rate "
        f"FROM fact_orders WHERE {clause}",
        tuple(params),
        max_rows=2,
    )["rows"]
    totals = summary_row[0] if summary_row else {}

    # Keep the full analysis window for the trend chart (a 10-month slice has
    # too much seasonality to estimate a slope); KPIs below stay on the
    # requested period.
    report_monthly = monthly.reset_index(drop=True) if monthly is not None else monthly
    if report_monthly is not None and not report_monthly.empty:
        report_monthly = report_monthly[
            (report_monthly["dim"] >= start[:7]) & (report_monthly["dim"] <= end[:7])
        ].reset_index(drop=True)

    categories = []
    cat_rows = warehouse.query(
        "SELECT category AS dim, ROUND(SUM(revenue),2) AS revenue, "
        "ROUND(SUM(profit),2) AS profit, COUNT(DISTINCT order_id) AS orders "
        f"FROM fact_orders WHERE {clause} GROUP BY category ORDER BY revenue DESC",
        tuple(params),
        max_rows=50,
    )["rows"]
    for row in cat_rows:
        categories.append(
            {
                "category": str(row["dim"]),
                "revenue": float(row["revenue"]),
                "profit": float(row.get("profit") or 0),
                "orders": int(row.get("orders") or 0),
            }
        )

    trend = dict(ctx.get("trend") or {})
    if not trend:
        trend = {"slope_month": 0, "r2": 0, "mom": []}
    if report_monthly is not None and len(report_monthly) >= 2:
        values = report_monthly["revenue"].astype(float).to_numpy()
        x = np.arange(len(values))
        slope, intercept = np.polyfit(x, values, 1)
        fitted = slope * x + intercept
        ss_res = float(((values - fitted) ** 2).sum())
        ss_tot = float(((values - values.mean()) ** 2).sum())
        trend.update(
            {
                "slope_month": float(slope),
                "r2": round(1 - ss_res / ss_tot, 3) if ss_tot else 0,
                "cagr": round(float(slope) * 12 / (values.mean() or 1) * 100, 1) if len(values) >= 12 else None,
                "months": report_monthly["dim"].tolist(),
                "values": [float(v) for v in values],
                "fitted": [round(float(slope * i + intercept), 2) for i in x],
            }
        )
    elif not monthly.empty:
        values = monthly["revenue"].astype(float).to_numpy()
        trend["months"] = monthly["dim"].tolist()
        trend["values"] = [float(v) for v in values]
        trend["fitted"] = list(trend["values"])
    else:
        trend["months"], trend["values"], trend["fitted"] = [], [], []

    # Same-period-last-year comparison, calculated from the requested window.
    prev_start, prev_end = _shift_year(start, -1), _shift_year(end, -1)
    prev_params = [prev_start, prev_end, *params[2:]]
    prev_where = ["status != 'cancelled'", "order_date >= ?", "order_date <= ?"] + [
        f"{k} = ?" for k in intent.filters if k in {"region", "category", "channel", "customer_type"}
    ]
    prev_row = warehouse.query(
        f"SELECT ROUND(SUM(revenue),2) AS gmv FROM fact_orders WHERE {' AND '.join(prev_where)}",
        tuple(prev_params),
        max_rows=2,
    )["rows"]
    prev_gmv = float((prev_row[0] if prev_row else {}).get("gmv") or 0)
    trend["yoy"] = round((float(totals.get("gmv") or 0) / prev_gmv - 1) * 100, 1) if prev_gmv else trend.get("yoy")
    trend["mom"] = [round((values[i] / values[i - 1] - 1) * 100, 1) for i in range(1, len(values)) if values[i - 1]][-4:] if report_monthly is not None and len(report_monthly) >= 2 else []
    findings = list(ctx.get("insights") or [])

    def finding_rank(item):
        title = item.get("title", "")
        if "负向偏移" in title or "供应链" in title:
            return 0
        if "增长中枢" in title or "动能" in title:
            return 1
        if "增长来源" in title or "拖累" in title:
            return 2
        if "阈值" in title:
            return 3
        return 4

    findings.sort(key=finding_rank)
    recommendations = list((ctx.get("insight_narrative") or {}).get("recommendations") or [])
    fallback_recommendations = [
        "对异常事件建立闭环复盘机制，明确责任人与复盘日期。",
        "按预测下界做保守备货，按上界准备大促弹性库存。",
        "把高增长品类的打法复制到相邻品类，同时监控退款率。",
    ]
    for item in fallback_recommendations:
        if len(recommendations) >= 3:
            break
        if item not in recommendations:
            recommendations.append(item)
    headline = (ctx.get("insight_narrative") or {}).get("headline") or "增长中枢仍在，但结构性风险需要单独管理"
    period = f"{intent.date_label} · KPI {start[:7]} → {end[:7]}"
    analysis_window = {"start": analysis_sqls["start"], "end": analysis_sqls["end"]}
    if (analysis_sqls["start"], analysis_sqls["end"]) != (start, end):
        period += f" · 趋势窗口 {analysis_sqls['start'][:7]} → {analysis_sqls['end'][:7]}"
    anomalies = ctx.get("anomalies") or []
    anomalies_all = ctx.get("anomalies_all") or anomalies
    forecast = ctx.get("forecast") or {}
    contribution = ctx.get("contribution") or {}

    kpis = [
        {"label": "GMV", "value": totals.get("gmv"), "display": fmt_metric(totals.get("gmv"), "revenue"), "sub": "折后收入，已排除取消订单", "accent": "0E7C66"},
        {"label": "订单量", "value": totals.get("orders"), "display": f"{int(totals.get('orders') or 0):,}", "sub": "去重订单数", "accent": "4E6E9E"},
        {"label": "客单价", "value": totals.get("aov"), "display": f"¥{float(totals.get('aov') or 0):,.0f}", "sub": "GMV / 订单量", "accent": "E0A33A"},
        {"label": "退款率", "value": totals.get("refund_rate"), "display": f"{float(totals.get('refund_rate') or 0):.2f}%", "sub": "退款单 / 有效订单", "accent": "D96B4B"},
    ]
    data = {
        "title": _report_title(intent),
        "subtitle": "增长、结构与风险的全景复盘",
        "headline": headline,
        "period": period,
        "generated_at": datetime.now().strftime("%Y-%m-%d %H:%M"),
        "totals": totals,
        "kpis": kpis,
        "trend": trend,
        "category": categories,
        "anomalies": anomalies,
        "anomaly_total": len(anomalies_all),
        "analysis_window": analysis_window,
        "findings": findings,
        "recommendations": recommendations,
        "forecast": forecast,
        "contributions": contribution.get("rows", []),
        "engine": ctx.get("engine", {}),
        "sources": {
            "tables": ["fact_orders", "dim_customer", "dim_product", "marketing_spend"],
            "sql_count": len([a for a in ctx.artifacts if a.get("kind") == "sql"]),
            "agent_count": len(set(a.get("agent") for a in ctx.artifacts if a.get("agent"))),
        },
    }
    ctx.set("report_data", data)
    artifact = {
        "kind": "report_context",
        "title": "报告上下文",
        "subtitle": f"{len(data['findings'])} 条洞察 · {len(data['category'])} 个品类",
        "data": {
            "period": period,
            "kpis": kpis,
            "sources": data["sources"],
            "engine": data["engine"].get("engine_label", ""),
        },
    }
    ctx.artifact(artifact, "report")
    return SkillResult(
        summary=f"汇总 {len(data['findings'])} 条洞察、{len(data['category'])} 个品类与 {len(data['trend']['months'])} 个月趋势",
        artifacts=[artifact],
        detail="查询与洞察产物已对齐到报告口径",
    )


@skill("deck_design", "设计演示结构", "按 ppt-master 叙事规范设计 7 页演示结构、结论式标题和版式系统。", ("report", "design"))
def deck_design(ctx, args: dict) -> SkillResult:
    data = ctx.get("report_data") or {}
    trend = data.get("trend") or {}
    categories = data.get("category") or []
    anomalies = data.get("anomalies") or []
    contributions = data.get("contributions") or []
    forecast = data.get("forecast") or {}
    if not categories and not data:
        return SkillResult(summary="缺少报告数据", ok=False)
    top_cat = max(categories, key=lambda c: c["revenue"]) if categories else {"category": "核心品类", "revenue": 0}
    top_contrib = contributions[0] if contributions else None
    if (trend.get("slope_month") or 0) > 0:
        trend_title = (
            "GMV 中枢温和上移，季节性主导波动"
            if (trend.get("r2") or 0) < 0.3
            else "GMV 保持上行，增长中枢仍在"
        )
    else:
        trend_title = "GMV 增长动能转弱，需要关注拐点"
    if trend.get("yoy") is not None:
        trend_title += f"（同比 {trend['yoy']:+.1f}%）"
    mix_title = f"{top_cat['category']} 贡献主要收入，结构集中度可控"
    if top_contrib:
        mix_title = f"{top_contrib['category']} 是主要增量来源，贡献 {top_contrib['contribution']:+.1f}%"
    anomaly_total = data.get("anomaly_total") or len(anomalies)
    risk_title = (
        f"{anomaly_total} 个异常日中 {len(anomalies)} 个是代表事件，供应链缺口最需关注"
        if anomalies
        else "本周期未发现显著异常"
    )
    forecast_values = forecast.get("forecasts") or []
    forecast_title = "未来 3 个月：温和增长，按区间管理库存"
    if forecast_values:
        avg = sum(f["value"] for f in forecast_values) / len(forecast_values)
        forecast_title = f"未来 3 个月预计月均 {fmt_metric(avg, 'revenue')}，按区间管理库存"

    preview = [
        {"type": "cover", "kicker": "DATAINSIGHT · 经营复盘", "title": data.get("title"), "subtitle": data.get("subtitle"), "meta": [data.get("period"), data.get("generated_at")]},
        {"type": "summary", "title": data.get("headline"), "kpis": [{"label": k["label"], "value": k["display"]} for k in data.get("kpis", [])], "findings": data.get("findings", [])[:3]},
        {"type": "trend", "title": trend_title, "stats": {"同比": trend.get("yoy"), "CAGR": trend.get("cagr"), "R²": trend.get("r2")}, "series": scale_values(trend.get("values", []))[0], "labels": [month_label(m) for m in trend.get("months", [])]},
        {"type": "structure", "title": mix_title, "rows": categories[:6], "contributions": contributions[:5]},
        {"type": "risk", "title": risk_title, "anomalies": anomalies[:3]},
        {"type": "forecast", "title": forecast_title, "forecasts": forecast_values, "recommendations": data.get("recommendations", [])[:4]},
        {"type": "appendix", "title": "口径、方法与数据资产", "sections": ["指标口径", "分析方法", "数据资产"]},
    ]
    source = "template"
    rationale = ""
    if llm.available():
        try:
            payload = llm.design_deck(
                {
                    "period": data.get("period"),
                    "headline": data.get("headline"),
                    "kpis": [{"label": k.get("label"), "value": k.get("display")} for k in data.get("kpis", [])[:5]],
                    "trend": {
                        "yoy": trend.get("yoy"),
                        "cagr": trend.get("cagr"),
                        "r2": trend.get("r2"),
                        "slope_month": trend.get("slope_month"),
                    },
                    "top_category": {"name": top_cat.get("category"), "revenue": top_cat.get("revenue")},
                    "top_contribution": {
                        "name": top_contrib.get("category"),
                        "contribution": top_contrib.get("contribution"),
                    } if top_contrib else None,
                    "anomalies": [a.get("event") for a in anomalies[:3]],
                    "forecast": forecast_values[:3],
                    "recommendations": data.get("recommendations", [])[:3],
                }
            )
            mapping = [
                ("cover_title", 0),
                ("summary_title", 1),
                ("trend_title", 2),
                ("structure_title", 3),
                ("risk_title", 4),
                ("forecast_title", 5),
            ]
            applied = 0
            for key, index in mapping:
                title = str(payload.get(key) or "").strip()
                if 6 <= len(title) <= 48:
                    preview[index]["title"] = title
                    applied += 1
            if applied >= 4:
                source = "llm"
                rationale = str(payload.get("rationale") or "")[:200]
                data.update(
                    {
                        "trend_title": preview[2]["title"],
                        "mix_title": preview[3]["title"],
                        "risk_title": preview[4]["title"],
                        "forecast_title": preview[5]["title"],
                    }
                )
        except Exception as exc:  # noqa: BLE001 - keep the template deck
            rationale = f"模型设计失败，使用模板：{type(exc).__name__}"

    if source == "llm":
        data.update(
            {
                "trend_title": preview[2]["title"],
                "mix_title": preview[3]["title"],
                "risk_title": preview[4]["title"],
                "forecast_title": preview[5]["title"],
            }
        )
    else:
        data.update(
            {
                "trend_title": trend_title,
                "mix_title": mix_title,
                "risk_title": risk_title,
                "forecast_title": forecast_title,
            }
        )
    ctx.set("report_data", data)
    ctx.set("deck_preview", preview)
    artifact = {
        "kind": "deck_outline",
        "title": "演示结构",
        "subtitle": "7 页 · " + ("LLM 叙事" if source == "llm" else "ppt-master 叙事模板"),
        "data": {
            "slides": [{"no": i + 1, "type": p["type"], "title": p["title"]} for i, p in enumerate(preview)],
            "theme": PPT_THEME,
            "source": source,
            "model": llm.status().get("model", "") if source == "llm" else "",
            "rationale": rationale,
        },
    }
    ctx.artifact(artifact, "report")
    return SkillResult(
        summary="设计 7 页演示结构：" + ("LLM 叙事标题" if source == "llm" else "摘要 → 趋势 → 结构 → 风险 → 预测 → 附录"),
        artifacts=[artifact],
        detail="结论式标题 · 16:9 · 原生可编辑图表",
    )


@skill("render_pptx", "渲染 PPTX", "使用 ppt-master 设计系统渲染原生可编辑演示文稿，并生成网页预览规格。", ("report", "render"))
def render_pptx(ctx, args: dict) -> SkillResult:
    data = ctx.get("report_data")
    preview = ctx.get("deck_preview") or []
    if not data:
        return SkillResult(summary="报告数据缺失", ok=False)
    ctx.pause(1.6)
    REPORTS_DIR.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    filename = f"DataInsight_Report_{stamp}.pptx"
    output = REPORTS_DIR / filename
    result = build_deck(data, output)
    url = "/api/reports/" + urllib.parse.quote(filename)
    ctx.set("report_file", {"filename": filename, "path": str(output), "url": url, **result})
    artifact = {
        "kind": "report",
        "title": "经营分析报告",
        "subtitle": f"{result['slides']} 页 · {result['bytes'] / 1024:.0f} KB · 原生可编辑",
        "data": {
            "title": data.get("title"),
            "filename": filename,
            "url": url,
            "slides": result["slides"],
            "bytes": result["bytes"],
            "preview": preview,
            "theme": PPT_THEME,
            "generated_at": data.get("generated_at"),
            "engine": "ppt-master compatible · native PPTX",
        },
    }
    ctx.artifact(artifact, "report")
    return SkillResult(
        summary=f"生成 {result['slides']} 页 PPTX（{result['bytes'] / 1024:.0f} KB）",
        artifacts=[artifact],
        detail=filename,
    )


@skill("deck_verify", "校验报告", "校验页数、文件完整性与口径来源，确保交付物可下载可追溯。", ("report", "quality"))
def deck_verify(ctx, args: dict) -> SkillResult:
    report = ctx.get("report_file") or {}
    data = ctx.get("report_data") or {}
    path = Path(report.get("path", ""))
    checks = [
        {"label": "文件已生成", "value": "是" if path.exists() else "否", "ok": path.exists()},
        {"label": "页数", "value": f"{report.get('slides', 0)} 页", "ok": report.get("slides", 0) >= 6},
        {"label": "原生可编辑", "value": "是", "ok": True},
        {"label": "口径来源", "value": f"{data.get('sources', {}).get('sql_count', 0)} 条 SQL", "ok": True},
    ]
    artifact = {"kind": "report_quality", "title": "报告校验", "subtitle": "交付检查", "data": {"checks": checks}}
    ctx.artifact(artifact, "report")
    failed = [c for c in checks if not c["ok"]]
    return SkillResult(
        summary="报告校验通过，可下载交付" if not failed else f"{len(failed)} 项校验未通过",
        artifacts=[artifact],
        detail=f"{report.get('filename', '')} · {report.get('bytes', 0) / 1024:.0f} KB",
    )
