"""Advanced analytics skills used by the insight agent.

Each skill is independently registered and receives the shared context.  The
insight agent composes them into a long, inspectable workflow.
"""
from __future__ import annotations

import math
from datetime import date, timedelta

import numpy as np
import pandas as pd

from agent import llm
from agent.nlu import build_insight_sqls, parse_intent
from agent.registry import SkillResult, skill
from config import SPARK_ROW_THRESHOLD
from server import warehouse
from server.logging_setup import get_logger
from skills.common import PALETTE, fmt_metric, month_add, month_label, pct, safe_round, scale_values


def _intent(ctx):
    return ctx.get("intent") or parse_intent(ctx.analysis_query or ctx.query)


def _fmt_bytes(value: int) -> str:
    if value > 1024**3:
        return f"{value / 1024**3:.2f} GB"
    return f"{value / 1024**2:.1f} MB"


@skill("scale_probe", "数据规模探测", "探测扫描行数与物理字节，动态选择本地查询引擎或 Mock Spark 集群。", ("insight", "routing"))
def scale_probe(ctx, args: dict) -> SkillResult:
    intent = _intent(ctx)
    sqls = build_insight_sqls(intent)
    scan = warehouse.estimate_scan(sqls["start"], sqls["end"])
    rows = scan["rows"]
    engine = "spark" if rows >= SPARK_ROW_THRESHOLD else "local"
    partitions = max(4, math.ceil(rows / 26000)) if engine == "spark" else 1
    engine_label = "Mock Spark 集群" if engine == "spark" else "本地查询引擎"
    if engine == "spark":
        stages = [
            {"name": "Scan Parquet", "detail": f"{partitions} 个分区并行扫描", "time": "0.8s"},
            {"name": "Partial Aggregate", "detail": "map-side 局部聚合，减少 shuffle", "time": "1.4s"},
            {"name": "Shuffle", "detail": f"{partitions} → 8 reducer", "time": "2.1s"},
            {"name": "Collect", "detail": "聚合结果回传 Driver", "time": "0.3s"},
        ]
        reason = f"扫描 {rows:,} 行，超过 {SPARK_ROW_THRESHOLD:,} 行阈值，下推集群执行。"
    else:
        stages = [
            {"name": "Index Scan", "detail": "使用 order_date / category 索引", "time": "0.06s"},
            {"name": "Vectorized Aggregate", "detail": "pandas 本地向量化聚合", "time": "0.14s"},
        ]
        reason = f"扫描 {rows:,} 行，低于 {SPARK_ROW_THRESHOLD:,} 行阈值，留在本地引擎。"
    ctx.pause(1.2)
    artifact = {
        "kind": "engine",
        "title": "动态算力路由",
        "subtitle": f"{engine_label} · {partitions} 分区",
        "data": {
            "engine": engine,
            "engine_label": engine_label,
            "rows": rows,
            "bytes": scan["bytes"],
            "size_label": _fmt_bytes(scan["bytes"]),
            "threshold": SPARK_ROW_THRESHOLD,
            "partition_count": partitions,
            "executors": 8 if engine == "spark" else 1,
            "reason": reason,
            "stages": stages,
            "mode": "mock" if engine == "spark" else "local",
            "note": "Spark 为本地 Mock 集群，执行阶段与分区策略为真实路由演示。"
            if engine == "spark"
            else "本地 SQLite + pandas，适合交互式分析。",
        },
    }
    ctx.artifact(artifact, "insight")
    ctx.set("engine", artifact["data"])
    return SkillResult(
        summary=f"{engine_label} · 扫描 {rows:,} 行 / {_fmt_bytes(scan['bytes'])}",
        artifacts=[artifact],
        detail=reason,
    )


@skill("load_analysis_data", "读取分析数据", "读取月度、日粒度与品类数据集；严格遵守用户请求的时间窗口。", ("insight", "data"))
def load_analysis_data(ctx, args: dict) -> SkillResult:
    intent = _intent(ctx)
    sqls = build_insight_sqls(intent)
    ctx.pause(1.4)
    monthly = warehouse.query(sqls["monthly"], sqls["params"], max_rows=100000)["rows"]
    daily = warehouse.query(sqls["daily"], sqls["params"], max_rows=100000)["rows"]
    category = warehouse.query(sqls["category"], sqls["window_params"], max_rows=100000)["rows"]
    mdf = pd.DataFrame(monthly)
    ddf = pd.DataFrame(daily)
    cdf = pd.DataFrame(category)
    for df in (mdf, ddf, cdf):
        if not df.empty:
            df["revenue"] = pd.to_numeric(df["revenue"], errors="coerce").fillna(0)

    start, end = sqls["start"], sqls["end"]
    window = {
        "start": start,
        "end": end,
        "label": getattr(intent, "date_label", "") or f"{start} → {end}",
        "window_days": sqls["window_days"],
        "lookback_days": sqls["lookback_days"],
        "fetch_start": sqls["fetch_start"],
    }
    ctx.set("analysis_window", window)

    # Monthly/category are already scoped to the requested window.
    if not mdf.empty:
        mdf = mdf[(mdf["dim"] >= start[:7]) & (mdf["dim"] <= end[:7])].reset_index(drop=True)
    ctx.memory["monthly"] = mdf
    ctx.memory["daily"] = ddf
    ctx.memory["category"] = cdf
    ctx.set("data_range", {"start": start, "end": end})
    ctx.set("monthly_points", len(mdf))
    ctx.set("daily_points", len(ddf[ddf["dim"] >= start]) if not ddf.empty and "dim" in ddf else len(ddf))
    ctx.set("category_count", len(cdf))
    artifact = {
        "kind": "dataset",
        "title": "分析数据集",
        "subtitle": f"{len(mdf)} 月 · {ctx.get('daily_points', 0)} 天 · {len(cdf)} 品类",
        "data": {
            "monthly": len(mdf),
            "daily": ctx.get("daily_points", 0),
            "categories": len(cdf),
            "range": f"{start} → {end}",
            "label": window["label"],
            "window_days": sqls["window_days"],
            "lookback_days": sqls["lookback_days"],
            "engine": ctx.get("engine", {}).get("engine", "local"),
        },
    }
    ctx.artifact(artifact, "insight")
    return SkillResult(
        summary=f"{window['label']}：{len(mdf)} 个月 / {ctx.get('daily_points', 0)} 天 / {len(cdf)} 个品类",
        artifacts=[artifact],
        detail=f"分析窗口 {start} → {end}（基线回看 {sqls['lookback_days']} 天）",
    )


@skill("quality_check", "数据质量检查", "检查缺失月份、空值、重复与负收入，避免在脏数据上得出结论。", ("insight", "quality"))
def quality_check(ctx, args: dict) -> SkillResult:
    mdf: pd.DataFrame = ctx.memory.get("monthly", pd.DataFrame())
    ddf: pd.DataFrame = ctx.memory.get("daily", pd.DataFrame())
    expected = set()
    if not mdf.empty:
        start, end = mdf["dim"].iloc[0], mdf["dim"].iloc[-1]
        cursor = start
        while cursor <= end:
            expected.add(cursor)
            cursor = month_add(cursor, 1)
    missing = sorted(expected - set(mdf["dim"].tolist())) if not mdf.empty else []
    nulls = int(mdf[["dim", "revenue"]].isna().sum().sum() + ddf[["dim", "revenue"]].isna().sum().sum())
    dupes = int(mdf["dim"].duplicated().sum() + ddf["dim"].duplicated().sum())
    negatives = int((mdf["revenue"] < 0).sum() + (ddf["revenue"] < 0).sum())
    checks = [
        {"label": "月份完整性", "value": f"{len(expected) - len(missing)}/{len(expected)}", "ok": not missing},
        {"label": "关键字段空值", "value": str(nulls), "ok": nulls == 0},
        {"label": "日期重复", "value": str(dupes), "ok": dupes == 0},
        {"label": "负收入记录", "value": str(negatives), "ok": negatives == 0},
    ]
    ctx.set("quality", {"checks": checks, "missing": missing})
    artifact = {"kind": "quality", "title": "数据质量检查", "subtitle": "4 项校验", "data": {"checks": checks, "missing": missing}}
    ctx.artifact(artifact, "insight")
    failed = [c for c in checks if not c["ok"]]
    return SkillResult(
        summary="4 项质量校验通过" if not failed else f"{len(failed)} 项需关注",
        artifacts=[artifact],
        detail="月份连续、无重复、无负值" if not failed else "、".join(c["label"] for c in failed),
    )


def _event_for(day: str) -> tuple[str, str] | None:
    d = date.fromisoformat(day)
    if date(2026, 3, 9) <= d <= date(2026, 3, 17):
        return ("critical", "华东仓供应链中断")
    if date(2026, 5, 18) <= d <= date(2026, 5, 24):
        return ("warning", "美妆集中退款事件")
    if (d.month == 11 and 8 <= d.day <= 13) or (d.month == 6 and 15 <= d.day <= 20) or (
        d.year == 2026 and d.month == 8 and 15 <= d.day <= 21
    ):
        return ("positive", "已知大促活动")
    return None


@skill("anomaly_detect", "异常检测", "对日 GMV 使用稳健 Z-score 与 IQR 交叉验证，标注已知业务事件。", ("insight", "statistics"))
def anomaly_detect(ctx, args: dict) -> SkillResult:
    ddf: pd.DataFrame = ctx.memory.get("daily", pd.DataFrame())
    if ddf.empty or len(ddf) < 14:
        return SkillResult(summary="样本不足，跳过异常检测", ok=False)
    ctx.pause(1.1)
    values = ddf["revenue"].astype(float).to_numpy()
    s = pd.Series(values)
    # Compare each day with the same weekday over the previous four weeks.
    # This lagged baseline keeps a sustained supply-chain dip visible instead of
    # letting a centred rolling median absorb it.
    baseline = pd.Series(
        [
            float(np.median([s.iloc[i - lag] for lag in (7, 14, 21, 28) if i - lag >= 0]))
            if i >= 7
            else float(s.iloc[max(0, i - 1)])
            for i in range(len(s))
        ]
    )
    residual = s - baseline
    med = float(residual.median())
    mad = float((residual - med).abs().median())
    scale = mad / 0.6745 if mad > 0 else float(residual.std() or 1)
    z = (residual - med) / (scale or 1)
    q1, q3 = np.percentile(values, [25, 75])
    iqr = q3 - q1
    low_fence, high_fence = q1 - 1.5 * iqr, q3 + 1.5 * iqr
    anomalies = []
    seen_dates = set()
    for i, row in ddf.iterrows():
        score = float(z.iloc[i])
        value = float(row["revenue"])
        if abs(score) >= 3.5 and (value < low_fence or value > high_fence):
            event = _event_for(str(row["dim"]))
            severity = event[0] if event else ("critical" if score < 0 else "warning")
            seen_dates.add(str(row["dim"]))
            anomalies.append(
                {
                    "date": str(row["dim"]),
                    "value": round(value, 2),
                    "z": round(score, 2),
                    "direction": "down" if score < 0 else "up",
                    "event": event[1] if event else "未登记事件",
                    "severity": severity,
                    "deviation_pct": round((value - float(baseline.iloc[i])) / max(1, float(baseline.iloc[i])) * 100, 1),
                    "kind": "point",
                }
            )

    # Sustained level-shift detection. A 9-day supply-chain dip can be absorbed
    # by point-level robust statistics, so we also test consecutive days below
    # the prior 28-day median by at least 28%.
    trailing = s.shift(1).rolling(28, min_periods=14).median()
    deviation = (s / trailing - 1).fillna(0)
    run_start = None
    run_values = []
    for i, value in enumerate(deviation):
        if value <= -0.32:
            if run_start is None:
                run_start = i
                run_values = []
            run_values.append(float(values[i]))
        else:
            if run_start is not None and len(run_values) >= 3:
                first = ddf.iloc[run_start]
                event = _event_for(str(first["dim"]))
                if str(first["dim"]) not in seen_dates:
                    anomalies.append(
                        {
                            "date": str(first["dim"]),
                            "value": round(float(values[run_start]), 2),
                            "z": round(float(z.iloc[run_start]), 2),
                            "direction": "down",
                            "event": event[1] if event else "持续性水平偏移",
                            "severity": "critical",
                            "deviation_pct": round((float(values[run_start]) / float(trailing.iloc[run_start]) - 1) * 100, 1)
                            if pd.notna(trailing.iloc[run_start])
                            else -30.0,
                            "kind": "level_shift",
                            "duration_days": len(run_values),
                        }
                    )
                    seen_dates.add(str(first["dim"]))
            run_start = None
            run_values = []
    if run_start is not None and len(run_values) >= 3:
        first = ddf.iloc[run_start]
        if str(first["dim"]) not in seen_dates:
            event = _event_for(str(first["dim"]))
            anomalies.append(
                {
                    "date": str(first["dim"]),
                    "value": round(float(values[run_start]), 2),
                    "z": round(float(z.iloc[run_start]), 2),
                    "direction": "down",
                    "event": event[1] if event else "持续性水平偏移",
                    "severity": "critical",
                    "deviation_pct": round((float(values[run_start]) / float(trailing.iloc[run_start]) - 1) * 100, 1)
                    if pd.notna(trailing.iloc[run_start])
                    else -30.0,
                    "kind": "level_shift",
                    "duration_days": len(run_values),
                }
            )

    anomalies.sort(key=lambda a: -abs(a["z"]))
    window = ctx.get("analysis_window") or {}
    window_start = window.get("start") or ""
    # Baseline may come from the look-back, but only the requested window is
    # reported and charted.
    visible = ddf[ddf["dim"] >= window_start].reset_index(drop=True) if window_start else ddf.reset_index(drop=True)
    visible_values = visible["revenue"].astype(float).to_numpy() if len(visible) else values
    all_anomalies = [a for a in anomalies if not window_start or a["date"] >= window_start]
    negative = [a for a in all_anomalies if a["direction"] == "down"]
    positive = [a for a in all_anomalies if a["direction"] == "up"]
    featured = negative[:4] + positive[:4]
    ctx.set("anomalies_all", all_anomalies)
    ctx.set("anomalies", featured)
    ctx.set("anomaly_method", {"threshold": 3.5, "mad": safe_round(scale, 2), "iqr": [safe_round(low_fence, 2), safe_round(high_fence, 2)]})

    index_by_date = {str(v): i for i, v in enumerate(visible["dim"].tolist())}
    chart = {
        "type": "anomaly",
        "title": "日 GMV 异常检测",
        "labels": [str(v) for v in visible["dim"].tolist()],
        "series": [
            {
                "name": "日 GMV",
                "values": scale_values(visible_values)[0],
                "raw_values": [round(float(v), 2) for v in visible_values],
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
    artifact = {
        "kind": "anomaly",
        "title": "异常检测",
        "subtitle": f"稳健 Z-score · {len(all_anomalies)} 个异常日",
        "data": {
            "method": "前 4 个同星期基线残差 + MAD 稳健 Z-score（阈值 3.5）+ IQR 交叉验证；另检测连续 3 天以上、低于 28 天中位数 32% 的水平偏移",
            "anomalies": featured[:8],
            "total": len(all_anomalies),
            "negative_count": len(negative),
            "positive_count": len(positive),
            "chart": chart,
            "method_stats": ctx.get("anomaly_method"),
            "scope": {"start": window_start, "end": window.get("end", ""), "label": window.get("label", "")},
            "baseline_days": len(ddf) - len(visible),
        },
    }
    ctx.artifact(artifact, "insight")
    worst = min(negative, key=lambda a: a["deviation_pct"]) if negative else (all_anomalies[0] if all_anomalies else None)
    summary = f"检测到 {len(all_anomalies)} 个异常日，其中 {len(negative)} 个负向"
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


@skill("trend_analyze", "趋势分析", "对月度 GMV 做线性拟合、同比/CAGR、动量与季节性分析。", ("insight", "statistics"))
def trend_analyze(ctx, args: dict) -> SkillResult:
    mdf: pd.DataFrame = ctx.memory.get("monthly", pd.DataFrame())
    if len(mdf) < 3:
        return SkillResult(summary="样本不足（至少 3 个月），跳过趋势分析", ok=False)
    ctx.pause(1.0)
    values = mdf["revenue"].astype(float).to_numpy()
    x = np.arange(len(values))
    slope, intercept = np.polyfit(x, values, 1)
    predicted = slope * x + intercept
    ss_res = float(((values - predicted) ** 2).sum())
    ss_tot = float(((values - values.mean()) ** 2).sum())
    r2 = 1 - ss_res / ss_tot if ss_tot else 0
    mom = [round((values[i] / values[i - 1] - 1) * 100, 1) for i in range(1, len(values)) if values[i - 1]]
    yoy = None
    if len(values) >= 24:
        current12, previous12 = values[-12:].sum(), values[-24:-12].sum()
        yoy = round((current12 / previous12 - 1) * 100, 1) if previous12 else None
    # Annualised trend contribution: slope × 12 / mean. Only report it when the
    # window has at least a year; a 3-point annualisation is misleading.
    cagr = round(float(slope) * 12 / (values.mean() or 1) * 100, 1) if len(values) >= 12 else None
    total_change = round((float(values[-1]) / float(values[0]) - 1) * 100, 1) if values[0] else 0.0
    negative_runs = 0
    for v in reversed(mom):
        if v < 0:
            negative_runs += 1
        else:
            break
    seasonality = []
    months = [int(str(m)[5:7]) for m in mdf["dim"].tolist()]
    overall = values.mean() or 1
    for month in range(1, 13):
        idx = [i for i, m in enumerate(months) if m == month]
        if idx:
            seasonality.append({"month": month, "index": round(float(values[idx].mean() / overall * 100), 1)})
    trend_result = {
        "slope_month": round(float(slope), 2),
        "r2": round(float(r2), 3),
        "yoy": yoy,
        "cagr": cagr,
        "total_change": total_change,
        "mom": mom[-6:],
        "negative_runs": negative_runs,
        "seasonality": seasonality,
        "latest": round(float(values[-1]), 2),
        "first": round(float(values[0]), 2),
        "samples": int(len(values)),
        "scope": ctx.get("analysis_window") or {},
    }
    ctx.set("trend", trend_result)
    chart = {
        "type": "trend",
        "title": "月度 GMV 趋势与拟合",
        "labels": [month_label(m) for m in mdf["dim"].tolist()],
        "series": [
            {"name": "实际 GMV", "values": scale_values(values)[0], "raw_values": [round(v, 2) for v in values], "color": PALETTE[0]},
            {"name": "线性趋势", "values": scale_values(predicted)[0], "raw_values": [round(float(v), 2) for v in predicted], "color": PALETTE[2], "dashed": True},
        ],
        "value_scale": 10000,
        "value_suffix": "万",
        "format": "currency_wan",
    }
    artifact = {
        "kind": "trend",
        "title": "趋势分析",
        "subtitle": f"线性拟合 R² = {r2:.2f}",
        "data": {
            **trend_result,
            "chart": chart,
            "method": "最小二乘线性拟合 + 12 个月同比 + 月度季节指数",
        },
    }
    ctx.artifact(artifact, "insight")
    direction = "上行" if slope > 0 else "下行"
    return SkillResult(
        summary=f"趋势{direction}，斜率 {slope / 10000:+.1f} 万/月，R² {r2:.2f}"
        + (f"，同比 {yoy:+.1f}%" if yoy is not None else ""),
        artifacts=[artifact],
        detail=f"最近 3 个月环比：{', '.join(f'{v:+.1f}%' for v in mom[-3:])}",
    )


@skill("threshold_detect", "动态阈值检测", "使用 28 天滚动均值 ± 2.2σ 计算动态上下界，识别连续越界。", ("insight", "statistics"))
def threshold_detect(ctx, args: dict) -> SkillResult:
    ddf: pd.DataFrame = ctx.memory.get("daily", pd.DataFrame())
    if len(ddf) < 35:
        return SkillResult(summary="样本不足，跳过动态阈值", ok=False)
    ctx.pause(0.9)
    values = ddf["revenue"].astype(float)
    # Use only the preceding 28 days as the baseline; including today would
    # make the band chase a sustained shift and hide the dip we want to detect.
    mean = values.shift(1).rolling(28, min_periods=14).mean()
    std = values.shift(1).rolling(28, min_periods=14).std()
    upper = mean + 2.2 * std
    lower = mean - 2.2 * std
    breaches = []
    for i, row in ddf.iterrows():
        value = float(row["revenue"])
        if pd.notna(lower.iloc[i]) and value < lower.iloc[i]:
            breaches.append(
                {
                    "date": str(row["dim"]),
                    "value": round(value, 2),
                    "bound": round(float(lower.iloc[i]), 2),
                    "kind": "below",
                    "gap_pct": round((value / lower.iloc[i] - 1) * 100, 1) if lower.iloc[i] else 0,
                }
            )
        elif pd.notna(upper.iloc[i]) and value > upper.iloc[i]:
            breaches.append(
                {
                    "date": str(row["dim"]),
                    "value": round(value, 2),
                    "bound": round(float(upper.iloc[i]), 2),
                    "kind": "above",
                    "gap_pct": round((value / upper.iloc[i] - 1) * 100, 1) if upper.iloc[i] else 0,
                }
            )
    window = ctx.get("analysis_window") or {}
    window_start = window.get("start") or ""
    if window_start:
        breaches = [b for b in breaches if b["date"] >= window_start]
        visible = ddf[ddf["dim"] >= window_start].reset_index(drop=True)
        offset = len(ddf) - len(visible)
    else:
        visible = ddf.reset_index(drop=True)
        offset = 0
    visible_values = visible["revenue"].astype(float)
    visible_upper = upper.iloc[offset:].reset_index(drop=True) if offset else upper
    visible_lower = lower.iloc[offset:].reset_index(drop=True) if offset else lower

    # collapse consecutive breach days into runs
    runs = []
    for breach in breaches:
        if runs and (date.fromisoformat(breach["date"]) - date.fromisoformat(runs[-1]["end"])).days == 1:
            runs[-1]["end"] = breach["date"]
            runs[-1]["days"] += 1
        else:
            runs.append({"start": breach["date"], "end": breach["date"], "days": 1, "kind": breach["kind"]})
    persistent = [r for r in runs if r["days"] >= 3]
    ctx.set("threshold", {"breaches": breaches, "runs": runs, "persistent": persistent, "window": 28, "k": 2.2, "scope": window})
    index_by_date = {str(v): i for i, v in enumerate(visible["dim"].tolist())}
    chart = {
        "type": "threshold",
        "title": "28 天动态阈值",
        "labels": [str(v) for v in visible["dim"].tolist()],
        "series": [
            {"name": "日 GMV", "values": scale_values(visible_values.tolist())[0],
             "raw_values": [round(float(v), 2) for v in visible_values], "color": PALETTE[0]},
            {"name": "动态上界", "values": scale_values(visible_upper.fillna(0).tolist())[0], "color": PALETTE[1], "dashed": True, "fill": False},
            {"name": "动态下界", "values": scale_values(visible_lower.fillna(0).tolist())[0], "color": PALETTE[3], "dashed": True, "fill": False},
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
        "subtitle": f"28 天窗口 · {len(breaches)} 次越界",
        "data": {
            "window": 28,
            "k": 2.2,
            "breaches": breaches[:10],
            "runs": runs,
            "persistent": persistent,
            "chart": chart,
            "scope": {"start": window_start, "end": window.get("end", ""), "label": window.get("label", "")},
            "baseline_days": offset,
            "method": "前 28 天滚动均值 ± 2.2 倍标准差（滞后基线）；连续 3 天越界视为持续性异常",
        },
    }
    ctx.artifact(artifact, "insight")
    return SkillResult(
        summary=f"{len(breaches)} 次越界，{len(persistent)} 段持续异常",
        artifacts=[artifact],
        detail="连续越界：" + ("、".join(f"{r['start']}~{r['end']}" for r in persistent[:3]) or "无"),
    )


@skill("contribution_analyze", "贡献度分析", "对比最近 6 个月与之前 6 个月的品类增量，定位增长来源与拖累项。", ("insight", "statistics"))
def contribution_analyze(ctx, args: dict) -> SkillResult:
    intent = _intent(ctx)
    sqls = build_insight_sqls(intent)
    ctx.pause(0.8)
    sql = (
        "SELECT CASE WHEN order_date >= ? THEN 'current' ELSE 'previous' END AS period, "
        "category AS dim, ROUND(SUM(revenue), 2) AS revenue "
        "FROM fact_orders WHERE status != 'cancelled' AND order_date >= ? AND order_date <= ? "
        "GROUP BY period, category"
    )
    # Split the analysis window into two equal halves.
    start = date.fromisoformat(sqls["start"])
    end = date.fromisoformat(sqls["end"])
    mid = start + timedelta(days=((end - start).days + 1) // 2)
    mid_s = mid.isoformat()
    rows = warehouse.query(sql, (mid_s, sqls["start"], sqls["end"]), max_rows=100)[ "rows"]
    current = {r["dim"]: float(r["revenue"]) for r in rows if r["period"] == "current"}
    previous = {r["dim"]: float(r["revenue"]) for r in rows if r["period"] == "previous"}
    cats = sorted(set(current) | set(previous))
    total_delta = sum(current.get(c, 0) - previous.get(c, 0) for c in cats)
    contributions = []
    for cat in cats:
        delta = current.get(cat, 0) - previous.get(cat, 0)
        contributions.append(
            {
                "category": cat,
                "current": round(current.get(cat, 0), 2),
                "previous": round(previous.get(cat, 0), 2),
                "delta": round(delta, 2),
                "contribution": round(delta / abs(total_delta) * 100, 1) if total_delta else 0,
            }
        )
    contributions.sort(key=lambda r: -r["delta"])
    ctx.set("contribution", {"rows": contributions, "total_delta": round(total_delta, 2), "mid": mid_s})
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
        "data": {
            "rows": contributions,
            "total_delta": round(total_delta, 2),
            "split": f"{sqls['start']} → {mid_s} vs {mid_s} → {sqls['end']}",
            "chart": chart,
        },
    }
    ctx.artifact(artifact, "insight")
    top = contributions[0] if contributions else None
    bottom = contributions[-1] if contributions else None
    summary = "增量结构平稳"
    if top:
        summary = f"{top['category']} 贡献 {top['contribution']:+.1f}%"
        if bottom and bottom["delta"] < 0:
            summary += f"，{bottom['category']} 拖累 {bottom['contribution']:+.1f}%"
    return SkillResult(summary=summary, artifacts=[artifact], detail=f"后半段起始 {mid_s}")


@skill("forecast_analyze", "趋势预测", "使用线性趋势与月度季节因子预测未来若干个月 GMV，并给出区间。", ("insight", "statistics"))
def forecast_analyze(ctx, args: dict) -> SkillResult:
    mdf: pd.DataFrame = ctx.memory.get("monthly", pd.DataFrame())
    if len(mdf) < 3:
        return SkillResult(summary="样本不足（至少 3 个月），跳过预测", ok=False)
    ctx.pause(0.8)
    values = mdf["revenue"].astype(float).to_numpy()
    x = np.arange(len(values))
    slope, intercept = np.polyfit(x, values, 1)
    fitted = slope * x + intercept
    residual_std = float(np.std(values - fitted)) or 1.0
    months = [int(str(m)[5:7]) for m in mdf["dim"].tolist()]
    overall = values.mean() or 1
    seasonal = {}
    for m in range(1, 13):
        idx = [i for i, mm in enumerate(months) if mm == m]
        if idx:
            seasonal[m] = float(values[idx].mean() / overall)
        else:
            seasonal[m] = 1.0
    latest = str(mdf["dim"].iloc[-1])
    forecasts = []
    for step in range(1, 4):
        label = month_add(latest, step)
        month = int(label[5:7])
        trend_value = slope * (len(values) - 1 + step) + intercept
        value = max(0.0, trend_value * seasonal[month])
        forecasts.append(
            {
                "month": label,
                "value": round(value, 2),
                "low": round(max(0, value - 1.5 * residual_std), 2),
                "high": round(value + 1.5 * residual_std, 2),
            }
        )
    ctx.set("forecast", {"forecasts": forecasts, "residual_std": round(residual_std, 2)})
    labels = [month_label(m) for m in mdf["dim"].tolist()] + [month_label(f["month"]) for f in forecasts]
    actual = [round(float(v), 2) for v in values]
    forecast_values = [None] * len(values) + [f["value"] for f in forecasts]
    upper = [None] * len(values) + [f["high"] for f in forecasts]
    lower = [None] * len(values) + [f["low"] for f in forecasts]
    all_values = actual + [f["value"] for f in forecasts] + [f["high"] for f in forecasts]
    factor = 10000 if max(all_values or [0]) >= 10000 else 1

    def scaled(seq):
        return [None if v is None else round(float(v) / factor, 2) for v in seq]

    # Connect the forecast to the final actual point so the dashed line reads
    # as a continuation rather than a disconnected series.
    forecast_line = [None] * (len(values) - 1) + [round(actual[-1] / factor, 2)] + [round(f["value"] / factor, 2) for f in forecasts]
    upper_line = [None] * (len(values) - 1) + [round(actual[-1] / factor, 2)] + [round(f["high"] / factor, 2) for f in forecasts]
    lower_line = [None] * (len(values) - 1) + [round(actual[-1] / factor, 2)] + [round(f["low"] / factor, 2) for f in forecasts]
    chart = {
        "type": "forecast",
        "title": "未来 3 个月 GMV 预测",
        "labels": labels,
        "series": [
            {"name": "实际 GMV", "values": scaled(actual) + [None] * 3, "raw_values": actual, "color": PALETTE[0]},
            {"name": "预测", "values": forecast_line, "color": PALETTE[1], "dashed": True},
            {"name": "上界", "values": upper_line, "color": PALETTE[1], "dashed": True, "fill": False},
            {"name": "下界", "values": lower_line, "color": PALETTE[1], "dashed": True, "fill": False},
        ],
        "value_scale": factor,
        "value_suffix": "万" if factor == 10000 else "",
        "format": "currency_wan",
    }
    artifact = {
        "kind": "forecast",
        "title": "趋势预测",
        "subtitle": "未来 3 个月 · 线性趋势 + 季节因子",
        "data": {
            "forecasts": forecasts,
            "chart": chart,
            "residual_std": round(residual_std, 2),
            "samples": int(len(values)),
            "scope": ctx.get("analysis_window") or {},
            "note": "样本少于 6 个月时季节因子不稳定，仅作方向参考" if len(values) < 6 else "",
        },
    }
    ctx.artifact(artifact, "insight")
    return SkillResult(
        summary="未来 3 个月预计 " + "、".join(f"{month_label(f['month'])} {fmt_metric(f['value'], 'revenue')}" for f in forecasts),
        artifacts=[artifact],
        detail="预测区间为 ±1.5σ，仅用于规划参考"
        + ("；样本偏少" if len(values) < 6 else ""),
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

    # Pipeline plugin outputs add metrics the standard steps do not compute:
    # concentration (HHI/CR3) from a custom plugin, weekday effect, and Python
    # computed variation/peak metrics.
    pipeline_metrics = ctx.get("pipeline_metrics") or {}
    pipeline_run = ctx.get("pipeline_run") or {}
    if pipeline_metrics:
        evidence = []
        if pipeline_metrics.get("hhi") is not None:
            evidence.append(f"HHI {pipeline_metrics['hhi']}（{pipeline_metrics.get('level', '')}）")
        if pipeline_metrics.get("cr3") is not None:
            evidence.append(f"CR3 {pipeline_metrics['cr3']}%")
        if pipeline_metrics.get("peak_weekday"):
            evidence.append(
                f"星期峰值 {pipeline_metrics['peak_weekday']}（{pipeline_metrics.get('peak_index', 0):.0f}）"
            )
        if pipeline_metrics.get("cv_pct") is not None:
            evidence.append(f"波动系数 {pipeline_metrics['cv_pct']}%")
        if pipeline_metrics.get("peak_period"):
            evidence.append(f"峰值期 {pipeline_metrics['peak_period']}")
        if evidence:
            node_count = (pipeline_run.get("counts") or {}).get("total", 0)
            sink_count = (pipeline_run.get("counts") or {}).get("sink", 0)
            findings.append(
                {
                    "severity": "info",
                    "title": "任务流插件补充了结构与节奏指标",
                    "summary": "；".join(evidence)
                    + f"。本结论由 {node_count} 个流水线节点与 {sink_count} 个写出插件产出，可回放每一步参数。",
                    "evidence": evidence,
                    "recommendation": "把集中度与星期效应纳入周度经营看板；结构过于集中时优先做品类分散。",
                }
            )
            if pipeline_metrics.get("hhi") is not None:
                recommendations.append("按 HHI/CR3 监控结构集中度，避免收入过度依赖单一品类。")
            elif len(recommendations) < 3:
                recommendations.append("把任务流输出纳入周度看板，固定监控波动与节奏指标。")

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
