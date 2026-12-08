"""智能见解的分析技能。

计算全部由逻辑 DAG 引擎完成（见 skills/dag_flow.py）。这里的质量检查、异常、趋势、阈值、贡献、预测
六个技能只读取引擎的输出，整理成结论、图表和卡片；最后一个技能把各项结论综合成经营洞察。
"""
from __future__ import annotations

from agent import llm
from agent.registry import SkillResult, skill
from skills.common import PALETTE, fmt_metric, month_label, safe_round, scale_values
from skills.dag_flow import _dag_output
from server.logging_setup import get_logger


def _skipped(key: str, label: str, result: dict | None) -> SkillResult | None:
    """某个算子没有输出（计划里没有它，或 DAG 没有执行成功）或样本不足时，这个技能不做展示。"""
    if result is None:
        return SkillResult(summary=f"DAG 没有产出{label}结果，跳过{label}", ok=False)
    if result.get("skipped"):
        return SkillResult(summary=str(result["skipped"]), ok=False)
    return None


@skill("quality_check", "数据质量检查", "检查日期是否连续，有无空值、重复与负收入，避免在脏数据上得出结论。", ("insight", "quality"))
def quality_check(ctx, args: dict) -> SkillResult:
    result = _dag_output(ctx, "quality")
    skipped = _skipped("quality", "质量检查", result)
    if skipped:
        return skipped
    checks, missing = result["checks"], result.get("missing") or []
    ctx.set("quality", {"checks": checks, "missing": missing})
    artifact = {"kind": "quality", "title": "数据质量检查", "subtitle": f"{len(checks)} 项校验",
                "data": {"checks": checks, "missing": missing, "days": result.get("days")}}
    ctx.artifact(artifact, "insight")
    failed = [c for c in checks if not c["ok"]]
    return SkillResult(
        summary=f"{len(checks)} 项质量校验通过" if not failed else f"{len(failed)} 项需关注",
        artifacts=[artifact],
        detail="日期连续、无重复、无负值" if not failed else "、".join(c["label"] for c in failed),
    )


@skill("anomaly_detect", "异常检测", "展示 DAG 引擎的异常检测结果：稳健 Z-score 与 IQR 交叉验证，标注已知业务事件。", ("insight", "statistics"))
def anomaly_detect(ctx, args: dict) -> SkillResult:
    result = _dag_output(ctx, "anomaly")
    skipped = _skipped("anomaly", "异常检测", result)
    if skipped:
        return skipped
    ctx.pause(0.6)
    labels, values = result["labels"], result["values"]
    all_anomalies = result["anomalies"]
    negative = [a for a in all_anomalies if a["direction"] == "down"]
    positive = [a for a in all_anomalies if a["direction"] == "up"]
    featured = negative[:4] + positive[:4]
    ctx.set("anomalies_all", all_anomalies)
    ctx.set("anomalies", featured)
    ctx.set("anomaly_method", {"threshold": result["threshold"], "mad": safe_round(result["mad"], 2),
                               "iqr": [safe_round(v, 2) for v in result["iqr"]]})

    index_by_date = {str(v): i for i, v in enumerate(labels)}
    chart = {
        "type": "anomaly",
        "title": "日 GMV 异常检测",
        "labels": [str(v) for v in labels],
        "series": [
            {
                "name": "日 GMV",
                "values": scale_values(values)[0],
                "raw_values": [round(float(v), 2) for v in values],
                "color": PALETTE[0],
            }
        ],
        "anomalies": [
            {
                "index": index_by_date[a["date"]],
                "date": a["date"],
                "direction": a["direction"],
                "severity": a["severity"],
                "value_label": fmt_metric(a["value"], "revenue"),
                "z": a["z"],
            }
            for a in all_anomalies
            if a["date"] in index_by_date
        ],
        "value_scale": 10000,
        "value_suffix": "万",
        "format": "currency_wan",
    }
    window = ctx.get("analysis_window") or {}
    artifact = {
        "kind": "anomaly",
        "title": "异常检测",
        "subtitle": f"稳健 Z-score · {result['total']} 个异常日",
        "data": {
            "method": result["method"],
            "anomalies": featured[:8],
            "total": result["total"],
            "negative_count": result["negative_count"],
            "positive_count": result["positive_count"],
            "chart": chart,
            "method_stats": ctx.get("anomaly_method"),
            "scope": {"start": result.get("start") or window.get("start"), "end": window.get("end", ""), "label": window.get("label", "")},
            "baseline_days": result.get("baseline_days", 0),
        },
    }
    ctx.artifact(artifact, "insight")
    worst = min(negative, key=lambda a: a["deviation_pct"]) if negative else (all_anomalies[0] if all_anomalies else None)
    summary = f"检测到 {result['total']} 个异常日，其中 {len(negative)} 个负向"
    if negative and worst:
        summary += f"，最大负向偏离 {worst['deviation_pct']:+.1f}%"
    return SkillResult(
        summary=summary,
        artifacts=[artifact],
        detail=(
            f"{worst['date']} · {worst['event']} · 连续 {worst.get('duration_days', 1)} 天"
            if worst
            else "未发现超过阈值的异常"
        ),
    )


@skill("trend_analyze", "趋势分析", "展示 DAG 引擎的趋势分析：月度 GMV 的线性拟合、同比/CAGR、动量与季节性。", ("insight", "statistics"))
def trend_analyze(ctx, args: dict) -> SkillResult:
    result = _dag_output(ctx, "trend")
    skipped = _skipped("trend", "趋势分析", result)
    if skipped:
        return skipped
    ctx.pause(0.5)
    labels, values, fitted = result["labels"], result["values"], result["fitted"]
    slope, r2, yoy = result["slope_month"], result["r2"], result["yoy"]
    trend_result = {
        "slope_month": round(float(slope), 2),
        "r2": round(float(r2), 3),
        "yoy": yoy,
        "cagr": result["cagr"],
        "total_change": result["total_change"],
        "mom": result["mom"][-6:],
        "negative_runs": result["negative_runs"],
        "seasonality": result["seasonality"],
        "latest": result["latest"],
        "first": result["first"],
        "samples": result["samples"],
        "scope": ctx.get("analysis_window") or {},
    }
    ctx.set("trend", trend_result)
    chart = {
        "type": "trend",
        "title": "月度 GMV 趋势与拟合",
        "labels": [month_label(m) for m in labels],
        "series": [
            {"name": "实际 GMV", "values": scale_values(values)[0], "raw_values": [round(v, 2) for v in values], "color": PALETTE[0]},
            {"name": "线性趋势", "values": scale_values(fitted)[0], "raw_values": [round(float(v), 2) for v in fitted], "color": PALETTE[2], "dashed": True},
        ],
        "value_scale": 10000,
        "value_suffix": "万",
        "format": "currency_wan",
    }
    artifact = {
        "kind": "trend",
        "title": "趋势分析",
        "subtitle": f"线性拟合 R² = {r2:.2f}",
        "data": {**trend_result, "chart": chart, "method": result["method"]},
    }
    ctx.artifact(artifact, "insight")
    direction = "上行" if slope > 0 else "下行"
    return SkillResult(
        summary=f"趋势{direction}，斜率 {slope / 10000:+.1f} 万/月，R² {r2:.2f}"
        + (f"，同比 {yoy:+.1f}%" if yoy is not None else ""),
        artifacts=[artifact],
        detail=f"最近 3 个月环比：{', '.join(f'{v:+.1f}%' for v in trend_result['mom'][-3:])}",
    )


@skill("threshold_detect", "动态阈值检测", "展示 DAG 引擎的动态阈值检测：28 天滚动均值 ± 2.2σ，识别连续越界。", ("insight", "statistics"))
def threshold_detect(ctx, args: dict) -> SkillResult:
    result = _dag_output(ctx, "threshold")
    skipped = _skipped("threshold", "动态阈值检测", result)
    if skipped:
        return skipped
    ctx.pause(0.5)
    breaches, runs, persistent = result["breaches"], result["runs"], result["persistent"]
    window = ctx.get("analysis_window") or {}
    window_start = result.get("start") or window.get("start") or ""
    ctx.set("threshold", {"breaches": breaches, "runs": runs, "persistent": persistent,
                          "window": result["window"], "k": result["k"], "scope": window})
    index_by_date = {str(v): i for i, v in enumerate(result["labels"])}

    # 基线还不足 28 天的位置没有上下界，图上按 0 画。
    def bound(seq):
        return scale_values([0 if v is None else v for v in seq])[0]

    chart = {
        "type": "threshold",
        "title": "28 天动态阈值",
        "labels": [str(v) for v in result["labels"]],
        "series": [
            {"name": "日 GMV", "values": scale_values(result["values"])[0], "color": PALETTE[0]},
            {"name": "动态上界", "values": bound(result["upper"]), "color": PALETTE[1], "dashed": True, "fill": False},
            {"name": "动态下界", "values": bound(result["lower"]), "color": PALETTE[3], "dashed": True, "fill": False},
        ],
        "breaches": [
            {"index": index_by_date[b["date"]], "date": b["date"], "kind": b["kind"]}
            for b in breaches
            if b["date"] in index_by_date
        ],
        "value_scale": 10000,
        "value_suffix": "万",
        "format": "currency_wan",
    }
    artifact = {
        "kind": "threshold",
        "title": "动态阈值检测",
        "subtitle": f"{result['window']} 天窗口 · {len(breaches)} 次越界",
        "data": {
            "window": result["window"],
            "k": result["k"],
            "breaches": breaches[:10],
            "runs": runs,
            "persistent": persistent,
            "chart": chart,
            "scope": {"start": window_start, "end": window.get("end", ""), "label": window.get("label", "")},
            "baseline_days": result.get("baseline_days", 0),
            "method": result["method"],
        },
    }
    ctx.artifact(artifact, "insight")
    return SkillResult(
        summary=f"{len(breaches)} 次越界，{len(persistent)} 段持续异常",
        artifacts=[artifact],
        detail="连续越界：" + ("、".join(f"{r['start']}~{r['end']}" for r in persistent[:3]) or "无"),
    )


@skill("contribution_analyze", "贡献度分析", "展示 DAG 引擎的贡献度分析：窗口前后两段的品类增量，定位增长来源与拖累项。", ("insight", "statistics"))
def contribution_analyze(ctx, args: dict) -> SkillResult:
    result = _dag_output(ctx, "contribution")
    skipped = _skipped("contribution", "贡献度分析", result)
    if skipped:
        return skipped
    ctx.pause(0.5)
    contributions, total_delta = result["rows"], result["total_delta"]
    ctx.set("contribution", {"rows": contributions, "total_delta": total_delta, "mid": result["mid"]})
    chart = {
        "type": "contribution",
        "title": "品类增量贡献",
        "labels": [c["category"] for c in contributions],
        "series": [
            {
                "name": "增量贡献",
                "values": [round(c["delta"] / 10000, 1) for c in contributions],
                "raw_values": [c["delta"] for c in contributions],
                "color": PALETTE[0],
            }
        ],
        "value_scale": 10000,
        "value_suffix": "万",
        "format": "currency_wan",
    }
    artifact = {
        "kind": "contribution",
        "title": "贡献度分析",
        "subtitle": f"后半段 vs 前半段 · 净变化 {total_delta / 10000:+.1f} 万",
        "data": {"rows": contributions, "total_delta": total_delta, "split": result["split"], "chart": chart},
    }
    ctx.artifact(artifact, "insight")
    top = contributions[0] if contributions else None
    bottom = contributions[-1] if contributions else None
    summary = "增量结构平稳"
    if top:
        summary = f"{top['category']} 贡献 {top['contribution']:+.1f}%"
        if bottom and bottom["delta"] < 0:
            summary += f"，{bottom['category']} 拖累 {bottom['contribution']:+.1f}%"
    return SkillResult(summary=summary, artifacts=[artifact], detail=f"后半段起始 {result['mid']}")


@skill("forecast_analyze", "趋势预测", "展示 DAG 引擎的预测：线性趋势与月度季节因子预测未来若干个月 GMV，并给出区间。", ("insight", "statistics"))
def forecast_analyze(ctx, args: dict) -> SkillResult:
    result = _dag_output(ctx, "forecast")
    skipped = _skipped("forecast", "预测", result)
    if skipped:
        return skipped
    ctx.pause(0.5)
    values, forecasts = result["values"], result["forecasts"]
    residual_std = result["residual_std"]
    ctx.set("forecast", {"forecasts": forecasts, "residual_std": round(residual_std, 2)})
    labels = [month_label(m) for m in result["labels"]] + [month_label(f["month"]) for f in forecasts]
    actual = [round(float(v), 2) for v in values]
    all_values = actual + [f["value"] for f in forecasts] + [f["high"] for f in forecasts]
    factor = 10000 if max(all_values or [0]) >= 10000 else 1

    def scaled(seq):
        return [None if v is None else round(float(v) / factor, 2) for v in seq]

    # 把预测线和最后一个实际点连起来，虚线读起来是实际走势的延续。
    count = len(forecasts)
    joined = [None] * (len(values) - 1) + [round(actual[-1] / factor, 2)]
    chart = {
        "type": "forecast",
        "title": f"未来 {count} 个月 GMV 预测",
        "labels": labels,
        "series": [
            {"name": "实际 GMV", "values": scaled(actual) + [None] * count, "raw_values": actual, "color": PALETTE[0]},
            {"name": "预测", "values": joined + [round(f["value"] / factor, 2) for f in forecasts], "color": PALETTE[1], "dashed": True},
            {"name": "上界", "values": joined + [round(f["high"] / factor, 2) for f in forecasts], "color": PALETTE[1], "dashed": True, "fill": False},
            {"name": "下界", "values": joined + [round(f["low"] / factor, 2) for f in forecasts], "color": PALETTE[1], "dashed": True, "fill": False},
        ],
        "value_scale": factor,
        "value_suffix": "万" if factor == 10000 else "",
        "format": "currency_wan",
    }
    artifact = {
        "kind": "forecast",
        "title": "趋势预测",
        "subtitle": f"未来 {count} 个月 · 线性趋势 + 季节因子",
        "data": {
            "forecasts": forecasts,
            "chart": chart,
            "residual_std": round(residual_std, 2),
            "samples": result["samples"],
            "scope": ctx.get("analysis_window") or {},
            "note": result["note"],
            "method": result["method"],
        },
    }
    ctx.artifact(artifact, "insight")
    return SkillResult(
        summary="未来 3 个月预计 " + "、".join(f"{month_label(f['month'])} {fmt_metric(f['value'], 'revenue')}" for f in forecasts),
        artifacts=[artifact],
        detail="预测区间为 ±1.5σ，仅用于规划参考" + ("；样本偏少" if len(values) < 6 else ""),
    )


@skill("insight_synthesize", "洞察综合", "将异常、趋势、阈值、贡献与预测综合为可行动的经营洞察。", ("insight", "reasoning"))
def insight_synthesize(ctx, args: dict) -> SkillResult:
    ctx.pause(1.2)
    scope = ctx.get("analysis_window") or {}
    anomalies = ctx.get("anomalies") or []
    all_anomalies = ctx.get("anomalies_all") or anomalies
    trend = ctx.get("trend") or {}
    threshold = ctx.get("threshold") or {}
    contribution = ctx.get("contribution") or {}
    forecast = ctx.get("forecast") or {}
    findings = []
    recommendations = []
    negative_anomalies = [a for a in all_anomalies if a.get("direction") == "down"]
    level_shifts = [a for a in negative_anomalies if a.get("kind") == "level_shift"]

    if scope.get("start"):
        findings.append(
            {
                "severity": "info",
                "title": f"分析范围：{scope.get('label') or (scope['start'] + ' → ' + scope.get('end', ''))}",
                "summary": (
                    f"本次结论只基于 {scope['start']} 至 {scope.get('end', '')} 的真实数据"
                    + (f"；为计算滚动基线额外回看 {scope['lookback_days']} 天，但图表与结论不包含回看区间。" if scope.get("lookback_days") else "。")
                ),
                "evidence": [
                    f"窗口 {scope['start']} → {scope.get('end', '')}",
                    f"自然日 {scope.get('window_days', '—')} 天",
                    f"基线回看 {scope.get('lookback_days', 0)} 天",
                ],
                "recommendation": "",
            }
        )

    if all_anomalies:
        top_negative = min(negative_anomalies, key=lambda a: a["deviation_pct"]) if negative_anomalies else None
        top_positive = max(all_anomalies, key=lambda a: a["z"])
        featured = top_negative or top_positive
        if top_negative:
            title = f"{top_negative['date']} 起出现 {top_negative.get('duration_days', 1)} 天负向偏移，{top_negative['event']} 是主要扰动"
            summary = (
                f"{top_negative['date']} GMV 为 {fmt_metric(top_negative['value'], 'revenue')}，"
                f"较同星期基线 {top_negative['deviation_pct']:+.1f}%，稳健 Z-score {top_negative['z']:+.1f}。"
                f"本周期共识别 {len(all_anomalies)} 个异常日（{len(negative_anomalies)} 个负向），"
                f"最大正向脉冲发生在 {top_positive['date']}（{top_positive['deviation_pct']:+.1f}%）。"
            )
        else:
            title = f"检测到 {len(all_anomalies)} 个异常日，{featured['date']} 偏离最大"
            summary = (
                f"{featured['date']} GMV 为 {fmt_metric(featured['value'], 'revenue')}，"
                f"较基线 {featured['deviation_pct']:+.1f}%，稳健 Z-score {featured['z']:+.1f}。"
            )
        findings.append(
            {
                "severity": "critical" if top_negative else "positive",
                "title": title,
                "summary": summary,
                "evidence": [f"{a['date']} · {a['event']} · {a['deviation_pct']:+.1f}%" for a in (negative_anomalies[:3] + [top_positive])[:4]],
                "recommendation": "将供应链中断与大促纳入已知事件库，避免重复告警；对未登记异常建立工单闭环。",
            }
        )
        if top_negative:
            recommendations.append("复盘华东仓安全库存与补货提前期，建立缺货预警。")
    if trend:
        yoy = trend.get("yoy")
        findings.append(
            {
                "severity": "positive" if (trend.get("slope_month") or 0) > 0 else "warning",
                "title": "增长中枢仍在上移" if (trend.get("slope_month") or 0) > 0 else "增长动能转弱",
                "summary": f"月度趋势斜率 {trend.get('slope_month', 0) / 10000:+.1f} 万/月，R² {trend.get('r2', 0):.2f}"
                + (f"，近 12 个月同比 {yoy:+.1f}%" if yoy is not None else "")
                + f"；最近 3 个月环比 {', '.join(f'{v:+.1f}%' for v in (trend.get('mom') or [])[-3:])}。",
                "evidence": [
                    f"CAGR {trend.get('cagr'):+.1f}%" if trend.get("cagr") is not None else "CAGR 样本不足（<12 个月）",
                    f"窗口累计变化 {trend.get('total_change', 0):+.1f}%",
                    f"负增长连续月数：{trend.get('negative_runs', 0)}",
                    f"季节性峰值月份：{max(trend.get('seasonality') or [{'month': 0, 'index': 0}], key=lambda s: s['index'])['month']} 月",
                ],
                "recommendation": "在双 11 前锁定高毛利品类库存，同时用周度节奏监控增长动能。",
            }
        )
        if trend.get("negative_runs", 0) >= 2:
            recommendations.append("连续负增长已出现，周会升级为增长专项。")
    if threshold:
        persistent = threshold.get("persistent") or []
        persistent_down = [r for r in persistent if r.get("kind") == "below"]
        persistent_up = [r for r in persistent if r.get("kind") == "above"]
        if persistent_down:
            summary = "；".join(f"{r['start']}~{r['end']} 连续 {r['days']} 天低于下界" for r in persistent_down[:2])
        elif persistent_up:
            summary = "大促期间 " + "、".join(f"{r['start']}~{r['end']}" for r in persistent_up[:2]) + " 连续高于上界，属于已知活动"
        else:
            summary = "未出现连续 3 天以上的持续越界，短期波动在可控范围。"
        findings.append(
            {
                "severity": "warning" if persistent_down else "info",
                "title": f"动态阈值 {len(threshold.get('breaches') or [])} 次越界，{len(persistent_down)} 段向下持续异常",
                "summary": summary,
                "evidence": [
                    "前 28 天滚动基线 · 2.2σ",
                    f"向下持续段：{len(persistent_down)}",
                    f"向上持续段：{len(persistent_up)}",
                    f"越界总次数：{len(threshold.get('breaches') or [])}",
                ],
                "recommendation": "向下持续段进入异常复盘；大促向上越界标记为已知事件，避免告警疲劳。",
            }
        )
    if contribution and contribution.get("rows"):
        rows = contribution["rows"]
        top = rows[0]
        bottom = min(rows, key=lambda r: r["delta"])
        is_drag = bottom["delta"] < 0
        top_is_growth = top["delta"] >= 0
        if top_is_growth and is_drag:
            title = f"{top['category']} 是主要增长来源，{bottom['category']} 形成拖累"
        elif top_is_growth:
            title = f"{top['category']} 是主要增长来源，{bottom['category']} 增长最慢"
        elif is_drag:
            title = f"全部品类均在下滑，{top['category']} 跌幅最小，{bottom['category']} 拖累最大"
        else:
            title = "品类结构变化有限"
        net = contribution.get("total_delta") or 0
        findings.append(
            {
                "severity": "info" if top_is_growth else "warning",
                "title": title,
                "summary": f"{top['category']} 增量 {top['delta'] / 10000:+.1f} 万（贡献 {top['contribution']:+.1f}%）；"
                f"{bottom['category']} 变化 {bottom['delta'] / 10000:+.1f} 万（贡献 {bottom['contribution']:+.1f}%）；"
                f"窗口净变化 {net / 10000:+.1f} 万，贡献按净变化绝对值计算。",
                "evidence": [f"{r['category']}：{r['delta'] / 10000:+.1f} 万 / {r['contribution']:+.1f}%" for r in rows[:4]],
                "recommendation": (
                    f"把 {top['category']} 的增长打法复制到相邻品类；对 {bottom['category']} 做价格带与流量复盘。"
                    if is_drag
                    else f"把 {top['category']} 的增长打法复制到相邻品类；评估 {bottom['category']} 的增长瓶颈。"
                ),
            }
        )
    if forecast:
        fs = forecast.get("forecasts") or []
        if fs:
            total = sum(f["value"] for f in fs)
            findings.append(
                {
                    "severity": "info",
                    "title": "未来 3 个月预计保持温和增长",
                    "summary": f"预测合计 GMV {fmt_metric(total, 'revenue')}，"
                    f"区间 {fmt_metric(sum(f['low'] for f in fs), 'revenue')} – {fmt_metric(sum(f['high'] for f in fs), 'revenue')}。",
                    "evidence": [f"{month_label(f['month'])}：{fmt_metric(f['value'], 'revenue')}" for f in fs],
                    "recommendation": "将预测区间用于库存与投放预算的上下限管理，不作为单一承诺目标。",
                }
            )
            recommendations.append("按预测下界做保守备货，按上界准备大促弹性库存。")

    headline = "增长中枢仍在，但结构性风险需要单独管理"
    if trend.get("negative_runs", 0) >= 2:
        headline = "增长动能减弱，需同时处理供应链缺口与退款波峰"
    elif level_shifts:
        shift = level_shifts[0]
        headline = f"增长趋势未破，但 {shift['date'][:7]} 供应链缺口造成 {abs(shift['deviation_pct']):.0f}% 的负向异常"
    elif negative_anomalies:
        headline = "整体增长趋势未破，负向异常事件是主要扰动源"
    elif anomalies:
        headline = "整体增长趋势未破，局部异常事件是主要扰动源"

    # Optional model reflection. Numeric findings stay deterministic; the model
    # is used only to sharpen the executive headline and add recommendations.
    model_reflection = None
    if llm.status()["available"]:
        try:
            model_reflection = llm.synthesize_insights(
                {
                    "headline_hint": headline,
                    "trend": trend,
                    "anomalies": all_anomalies[:8],
                    "threshold_persistent": (threshold.get("persistent") or [])[:4],
                    "contribution": (contribution.get("rows") or [])[:6],
                    "forecast": forecast,
                    "findings": findings,
                }
            )
            if model_reflection.get("headline"):
                headline = str(model_reflection["headline"])[:120]
            for rec in model_reflection.get("recommendations") or []:
                text = str(rec).strip()
                if text and text not in recommendations and len(recommendations) < 4:
                    recommendations.append(text)
            ctx.set("llm_used", True)
        except Exception as exc:
            get_logger("insight").warning("model reflection failed: %s", str(exc)[:200])
            model_reflection = None
    if not recommendations:
        recommendations = ["保持周度经营监控，关注退款率与品类结构变化。"]
    if len(recommendations) < 2:
        recommendations.append("把异常事件纳入周度经营例会，明确责任人与复盘日期。")
    ctx.set("insights", findings)
    board = {
        "kind": "insight_board",
        "title": "深度洞察",
        "subtitle": f"{len(findings)} 条结论 · 可行动建议 {len(recommendations)} 条",
        "data": {
            "headline": headline,
            "findings": findings,
            "recommendations": recommendations[:4],
            "scope": scope,
            "model_reflection": bool(model_reflection),
            "model": llm.status().get("model", "") if model_reflection else "",
        },
    }
    ctx.artifact(board, "insight")
    for finding in findings:
        ctx.artifact({"kind": "insight", "title": finding["title"], "data": finding}, "insight")
    scope_line = ""
    if scope.get("start"):
        scope_line = f"> 分析窗口：{scope['start']} → {scope.get('end', '')}（{scope.get('label', '')}）\n\n"
    lines = [f"## {headline}", "", scope_line] if scope_line else [f"## {headline}", ""]
    for finding in findings:
        lines.append(f"### {finding['title']}")
        lines.append(finding["summary"])
        lines.append("")
    lines.append("**建议动作**")
    for rec in recommendations[:4]:
        lines.append(f"- {rec}")
    narrative = "\n".join(lines)
    ctx.set(
        "insight_narrative",
        {
            "headline": headline,
            "markdown": narrative,
            "findings": findings,
            "recommendations": recommendations[:4],
            "scope": scope,
        },
    )
    return SkillResult(summary=f"输出 {len(findings)} 条洞察与 {len(recommendations)} 条建议", artifacts=[board], detail=headline)
