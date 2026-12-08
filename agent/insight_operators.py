"""智能见解的分析算子：登记到逻辑 DAG 引擎的算子注册表，由引擎在 DAG 中执行。

应用把自己领域内的分析方法（按天、按月汇总，质量检查，异常、阈值、趋势、预测、贡献度）
写成算子交给引擎（依赖方向是应用 → 引擎，D2）。引擎不认识这些算子的业务含义，
只按注册表中的声明做参数与列名的校验，并决定节点能不能被其他节点引用。

每个分析算子都是总结型：输出是一个结论对象，只有一个键（quality、anomaly……），只能被 sink 引用。
结论对象中的数值都是 Python 的原生类型，可以直接写成 JSON。
"""

from __future__ import annotations

import math
from datetime import date as _date
from datetime import timedelta
from typing import Any

import numpy as np
import pandas as pd

from dag_engine.runtime.registry import SUMMARY, TABLE, OperatorRegistry, OperatorSpec
from skills.common import month_add

ANOMALY_Z = 3.5
THRESHOLD_WINDOW = 28
THRESHOLD_K = 2.2
FORECAST_HORIZON = 3


# ---------------------------------------------------------------- 小工具

def _dates(frame: pd.DataFrame, column: str) -> pd.Series:
    """把一列日期或时间统一成 YYYY-MM-DD 的文本。"""
    return pd.to_datetime(frame[column], errors="coerce").dt.strftime("%Y-%m-%d")


def _amounts(frame: pd.DataFrame, column: str) -> pd.Series:
    return pd.to_numeric(frame[column], errors="coerce").fillna(0).astype(float)


def _plain(value: Any) -> Any:
    """把数值、容器中的 numpy 类型和缺失值换成 JSON 能表示的原生类型。"""
    if isinstance(value, dict):
        return {str(key): _plain(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_plain(item) for item in value]
    if value is None or isinstance(value, (bool, str)):
        return value
    if isinstance(value, (int, np.integer)):
        return int(value)
    if isinstance(value, (float, np.floating)):
        number = float(value)
        return None if math.isnan(number) or math.isinf(number) else number
    if hasattr(value, "item"):
        return _plain(value.item())
    return str(value)


def _rounded(value: Any, digits: int = 2) -> float | None:
    return None if value is None or pd.isna(value) else round(float(value), digits)


def _known_events(day: str) -> tuple[str, str] | None:
    """已知业务事件日历：这些日期的波动不是未知异常。"""
    day = _date.fromisoformat(str(day)[:10])
    if _date(2026, 3, 9) <= day <= _date(2026, 3, 17):
        return ("critical", "华东仓供应链中断")
    if _date(2026, 5, 18) <= day <= _date(2026, 5, 24):
        return ("warning", "美妆集中退款事件")
    if (day.month == 11 and 8 <= day.day <= 13) or (day.month == 6 and 15 <= day.day <= 20) or (
        day.year == 2026 and day.month == 8 and 15 <= day.day <= 21
    ):
        return ("positive", "已知大促活动")
    return None


# ---------------------------------------------------------------- 表型算子：汇总订单

def daily_summary(df: pd.DataFrame, *, date: str = "order_date", value: str = "revenue", order: str = "order_id") -> pd.DataFrame:
    """把订单按天汇总：日期、收入、订单数。"""
    work = pd.DataFrame({"dim": _dates(df, date), "revenue": _amounts(df, value), "order": df[order].to_numpy()})
    return work.groupby("dim", sort=True).agg(revenue=("revenue", "sum"), orders=("order", "nunique")).round(2).reset_index()


def monthly_summary(df: pd.DataFrame, *, start: str | None = None, date: str = "order_date", value: str = "revenue",
                    order: str = "order_id", profit: str = "profit", refund: str = "is_refund") -> pd.DataFrame:
    """把订单按月汇总：月份、收入、订单数、利润、退款率（百分比）。start 之前的月份不计入。

    为了计算基线，取数时可能多取了一段时间；start 用来把结果收回到分析窗口之内。
    """
    data = {"dim": _dates(df, date).str[:7], "revenue": _amounts(df, value), "order": df[order].to_numpy()}
    if profit in df.columns:
        data["profit"] = _amounts(df, profit)
    if refund in df.columns:
        data["refund"] = _amounts(df, refund)
    work = pd.DataFrame(data)
    grouped = work.groupby("dim", sort=True)
    result = grouped.agg(revenue=("revenue", "sum"), orders=("order", "nunique"), rows=("order", "size"))
    if "profit" in work.columns:
        result["profit"] = grouped["profit"].sum()
    if "refund" in work.columns:
        result["refund_rate"] = 100 * grouped["refund"].sum() / result["rows"]
    result = result.drop(columns="rows")
    if start:
        result = result[result.index >= str(start)[:7]]
    return result.round(2).reset_index()


# ---------------------------------------------------------------- 总结型算子：分析

def quality_check(df: pd.DataFrame, *, date: str = "dim") -> dict:
    """数据质量：日期是否连续，关键字段有没有空值、重复的日期和负收入。"""
    days = [str(day)[:10] for day in df[date]]
    present = set(days)
    missing: list[str] = []
    if days:
        cursor, last = _date.fromisoformat(days[0]), _date.fromisoformat(days[-1])
        while cursor <= last:
            if cursor.isoformat() not in present:
                missing.append(cursor.isoformat())
            cursor += timedelta(days=1)
    revenue = pd.to_numeric(df["revenue"], errors="coerce")
    nulls = int(df[[date, "revenue"]].isna().sum().sum())
    dupes = int(df[date].duplicated().sum())
    negatives = int((revenue < 0).sum())
    checks = [
        {"label": "日期完整性", "value": f"{len(days) - dupes}/{len(days) - dupes + len(missing)}", "ok": not missing},
        {"label": "关键字段空值", "value": str(nulls), "ok": nulls == 0},
        {"label": "日期重复", "value": str(dupes), "ok": dupes == 0},
        {"label": "负收入记录", "value": str(negatives), "ok": negatives == 0},
    ]
    return {"quality": _plain({"checks": checks, "missing": missing, "days": len(days)})}


def anomaly_detect(df: pd.DataFrame, *, start: str | None = None) -> dict:
    """日收入的异常检测：与之前 4 个同星期的中位数比较，用 MAD 稳健 Z-score（阈值 3.5）并要求同时越过 IQR 围栏；
    另外检测连续 3 天以上明显低于之前 28 天中位数的水平偏移。只报告 start 之后的异常。"""
    labels = [str(day)[:10] for day in df["dim"]]
    values = _amounts(df, "revenue").to_numpy()
    window_start = str(start)[:10] if start else ""
    visible = [index for index, label in enumerate(labels) if label >= window_start] or list(range(len(labels)))
    shown = {"labels": [labels[i] for i in visible], "values": [float(values[i]) for i in visible],
             "baseline_days": len(labels) - len(visible)}
    if len(values) < 14:
        return {"anomaly": _plain({"skipped": f"样本不足（{len(values)} 天，至少需要 14 天），未做异常检测",
                                   "anomalies": [], "total": 0, **shown})}

    series = pd.Series(values)
    # 用之前 4 个同星期的中位数做基线：持续的下跌不会被滚动中位数吸收掉。
    baseline = pd.Series(
        [
            float(np.median([series.iloc[i - lag] for lag in (7, 14, 21, 28) if i - lag >= 0]))
            if i >= 7
            else float(series.iloc[max(0, i - 1)])
            for i in range(len(series))
        ]
    )
    residual = series - baseline
    middle = float(residual.median())
    mad = float((residual - middle).abs().median())
    scale = mad / 0.6745 if mad > 0 else float(residual.std() or 1)
    scores = (residual - middle) / (scale or 1)
    q1, q3 = np.percentile(values, [25, 75])
    low_fence, high_fence = q1 - 1.5 * (q3 - q1), q3 + 1.5 * (q3 - q1)

    anomalies: list[dict] = []
    seen: set[str] = set()

    def add(index: int, kind: str, severity: str, event: str, deviation: float, duration: int = 1) -> None:
        score, value = float(scores.iloc[index]), float(values[index])
        if labels[index] in seen:
            return
        seen.add(labels[index])
        anomalies.append({
            "date": labels[index], "value": round(value, 2), "z": round(score, 2),
            "direction": "down" if score < 0 else "up", "event": event, "severity": severity,
            "deviation_pct": round(deviation, 1), "kind": kind, "duration_days": duration,
        })

    for index in range(len(values)):
        score, value = float(scores.iloc[index]), float(values[index])
        if abs(score) >= ANOMALY_Z and (value < low_fence or value > high_fence):
            event = _known_events(labels[index])
            add(index, "point", event[0] if event else ("critical" if score < 0 else "warning"),
                event[1] if event else "未登记事件", (value - float(baseline.iloc[index])) / max(1, float(baseline.iloc[index])) * 100)

    # 水平偏移：连续多天比之前 28 天的中位数低 32% 以上。
    trailing = series.shift(1).rolling(28, min_periods=14).median()
    deviation = (series / trailing - 1).fillna(0)
    run_start, run_length = None, 0
    for index in range(len(values) + 1):
        if index < len(values) and deviation.iloc[index] <= -0.32:
            run_start = index if run_start is None else run_start
            run_length += 1
            continue
        if run_start is not None and run_length >= 3:
            event = _known_events(labels[run_start])
            level = _rounded(deviation.iloc[run_start] * 100, 1)
            # 持续的偏移比第一天单点的尖峰更能说明问题：同一天已经按单点报过时，改报水平偏移。
            anomalies[:] = [item for item in anomalies if item["date"] != labels[run_start]]
            seen.discard(labels[run_start])
            add(run_start, "level_shift", "critical", event[1] if event else "持续性水平偏移",
                -30.0 if level is None else level, run_length)
        run_start, run_length = None, 0

    anomalies.sort(key=lambda item: -abs(item["z"]))
    reported = [item for item in anomalies if item["date"] >= window_start]
    return {"anomaly": _plain({
        "anomalies": reported, "total": len(reported),
        "negative_count": sum(item["direction"] == "down" for item in reported),
        "positive_count": sum(item["direction"] == "up" for item in reported),
        "method": f"前 4 个同星期基线残差 + MAD 稳健 Z-score（阈值 {ANOMALY_Z}）+ IQR 交叉验证；"
                  "另检测连续 3 天以上、低于前 28 天中位数 32% 的水平偏移",
        "threshold": ANOMALY_Z, "mad": scale, "iqr": [low_fence, high_fence],
        "skipped": None, "start": window_start, **shown,
    })}


def threshold_detect(df: pd.DataFrame, *, start: str | None = None) -> dict:
    """动态阈值：用之前 28 天的均值 ± 2.2 倍标准差作为上下界，找出越界的日期和连续 3 天以上的持续越界。"""
    labels = [str(day)[:10] for day in df["dim"]]
    values = _amounts(df, "revenue")
    window_start = str(start)[:10] if start else ""
    visible = [index for index, label in enumerate(labels) if label >= window_start] or list(range(len(labels)))
    shown = {"labels": [labels[i] for i in visible], "baseline_days": len(labels) - len(visible),
             "start": window_start, "window": THRESHOLD_WINDOW, "k": THRESHOLD_K}
    if len(values) < 35:
        return {"threshold": _plain({"skipped": f"样本不足（{len(values)} 天，至少需要 35 天），未做动态阈值检测",
                                     "breaches": [], "runs": [], "persistent": [], **shown})}
    # 基线只用前面的数据：把当天算进去，带宽会跟着持续的偏移一起移动。
    mean = values.shift(1).rolling(THRESHOLD_WINDOW, min_periods=14).mean()
    std = values.shift(1).rolling(THRESHOLD_WINDOW, min_periods=14).std()
    upper, lower = mean + THRESHOLD_K * std, mean - THRESHOLD_K * std
    breaches = []
    for index in visible:
        value = float(values.iloc[index])
        if pd.notna(lower.iloc[index]) and value < lower.iloc[index]:
            breaches.append({"date": labels[index], "value": round(value, 2), "bound": _rounded(lower.iloc[index]),
                             "kind": "below", "gap_pct": _rounded((value / lower.iloc[index] - 1) * 100, 1)})
        elif pd.notna(upper.iloc[index]) and value > upper.iloc[index]:
            breaches.append({"date": labels[index], "value": round(value, 2), "bound": _rounded(upper.iloc[index]),
                             "kind": "above", "gap_pct": _rounded((value / upper.iloc[index] - 1) * 100, 1)})
    runs: list[dict] = []
    for breach in breaches:
        previous = runs[-1] if runs else None
        if previous and previous["kind"] == breach["kind"] and (
            _date.fromisoformat(breach["date"]) - _date.fromisoformat(previous["end"])
        ).days == 1:
            previous["end"], previous["days"] = breach["date"], previous["days"] + 1
        else:
            runs.append({"start": breach["date"], "end": breach["date"], "days": 1, "kind": breach["kind"]})
    persistent = [run for run in runs if run["days"] >= 3]
    return {"threshold": _plain({
        "skipped": None, "breaches": breaches, "runs": runs, "persistent": persistent,
        "values": [float(values.iloc[i]) for i in visible],
        "upper": [_rounded(upper.iloc[i]) for i in visible], "lower": [_rounded(lower.iloc[i]) for i in visible],
        "method": f"前 {THRESHOLD_WINDOW} 天滚动均值 ± {THRESHOLD_K} 倍标准差（滞后基线）；连续 3 天越界视为持续性异常",
        **shown,
    })}


def trend_analyze(df: pd.DataFrame) -> dict:
    """月收入的趋势：最小二乘线性拟合、近 12 个月同比、年化增速、环比动量和季节指数。"""
    labels = [str(month)[:7] for month in df["dim"]]
    values = _amounts(df, "revenue").to_numpy()
    if len(values) < 3:
        return {"trend": _plain({"skipped": f"样本不足（{len(values)} 个月，至少需要 3 个月），未做趋势分析", "samples": len(values)})}
    x = np.arange(len(values))
    slope, intercept = np.polyfit(x, values, 1)
    fitted = slope * x + intercept
    residual = float(((values - fitted) ** 2).sum())
    total = float(((values - values.mean()) ** 2).sum())
    r2 = 1 - residual / total if total else 0
    mom = [round((values[i] / values[i - 1] - 1) * 100, 1) for i in range(1, len(values)) if values[i - 1]]
    yoy = None
    if len(values) >= 24:
        previous = float(values[-24:-12].sum())
        yoy = _rounded((values[-12:].sum() / previous - 1) * 100, 1) if previous else None
    # 年化增速只在窗口满一年时才有意义。
    cagr = _rounded(slope * 12 / (values.mean() or 1) * 100, 1) if len(values) >= 12 else None
    negative_runs = 0
    for change in reversed(mom):
        if change >= 0:
            break
        negative_runs += 1
    months = [int(label[5:7]) for label in labels]
    overall = values.mean() or 1
    seasonality = [
        {"month": month, "index": round(float(values[[i for i, m in enumerate(months) if m == month]].mean() / overall * 100), 1)}
        for month in range(1, 13) if month in months
    ]
    return {"trend": _plain({
        "skipped": None, "slope_month": slope, "r2": r2, "yoy": yoy, "cagr": cagr,
        "total_change": (values[-1] / values[0] - 1) * 100 if values[0] else 0.0, "mom": mom[-6:],
        "negative_runs": negative_runs, "seasonality": seasonality, "latest": values[-1], "first": values[0],
        "samples": int(len(values)), "labels": labels, "values": values.tolist(), "fitted": fitted.tolist(),
        "method": "最小二乘线性拟合 + 12 个月同比 + 月度季节指数",
    })}


def forecast_analyze(df: pd.DataFrame, *, horizon: int = FORECAST_HORIZON) -> dict:
    """未来若干个月的预测：线性趋势乘以当月的季节因子，区间为 ±1.5 倍残差标准差。"""
    labels = [str(month)[:7] for month in df["dim"]]
    values = _amounts(df, "revenue").to_numpy()
    if len(values) < 3:
        return {"forecast": _plain({"skipped": f"样本不足（{len(values)} 个月，至少需要 3 个月），未做预测", "samples": len(values)})}
    horizon = max(1, min(int(horizon), 12))
    x = np.arange(len(values))
    slope, intercept = np.polyfit(x, values, 1)
    residual_std = float(np.std(values - (slope * x + intercept))) or 1.0
    months = [int(label[5:7]) for label in labels]
    overall = values.mean() or 1
    forecasts = []
    for step in range(1, horizon + 1):
        month = int(month_add(labels[-1], step)[5:7])
        same_month = [values[i] for i, m in enumerate(months) if m == month]
        factor = float(np.mean(same_month) / overall) if same_month else 1.0
        value = max(0.0, (slope * (len(values) - 1 + step) + intercept) * factor)
        forecasts.append({"month": month_add(labels[-1], step), "value": round(value, 2),
                          "low": round(max(0, value - 1.5 * residual_std), 2), "high": round(value + 1.5 * residual_std, 2)})
    return {"forecast": _plain({
        "skipped": None, "forecasts": forecasts, "residual_std": residual_std, "samples": int(len(values)),
        "labels": labels, "values": values.tolist(),
        "method": "线性趋势 × 月度季节因子，区间 ±1.5σ",
        "note": "样本少于 6 个月时季节因子不稳定，仅作方向参考" if len(values) < 6 else "",
    })}


def contribution_analyze(df: pd.DataFrame, *, start: str, end: str, date: str = "order_date",
                         dimension: str = "category", value: str = "revenue") -> dict:
    """贡献度：把分析窗口分成前后两半，比较各维度的收入变化，看净变化来自哪里。"""
    start, end = str(start)[:10], str(end)[:10]
    days = _dates(df, date)
    in_window = (days >= start) & (days <= end)
    work = pd.DataFrame({"day": days[in_window].to_numpy(), "dim": df.loc[in_window, dimension].to_numpy(),
                         "revenue": _amounts(df[in_window], value).to_numpy()})
    first, last = _date.fromisoformat(start), _date.fromisoformat(end)
    mid = (first + timedelta(days=((last - first).days + 1) // 2)).isoformat()
    current = work[work["day"] >= mid].groupby("dim")["revenue"].sum()
    previous = work[work["day"] < mid].groupby("dim")["revenue"].sum()
    total_delta = float(current.sum() - previous.sum())
    rows = []
    for name in sorted(set(current.index) | set(previous.index)):
        before, after = float(previous.get(name, 0)), float(current.get(name, 0))
        delta = after - before
        rows.append({"category": str(name), "current": round(after, 2), "previous": round(before, 2), "delta": round(delta, 2),
                     "contribution": round(delta / abs(total_delta) * 100, 1) if total_delta else 0})
    rows.sort(key=lambda row: -row["delta"])
    return {"contribution": _plain({"skipped": None, "rows": rows, "total_delta": round(total_delta, 2), "mid": mid,
                                    "split": f"{start} → {mid} vs {mid} → {end}", "start": start, "end": end,
                                    "dimension": dimension})}


# ---------------------------------------------------------------- 登记

SPECS: tuple[OperatorSpec, ...] = (
    OperatorSpec("daily_summary", TABLE, (), ("date", "value", "order"), columns_at=(("date",), ("value",), ("order",)),
                 description="把订单按天汇总：日期、收入、订单数", run=daily_summary),
    OperatorSpec("monthly_summary", TABLE, (), ("start", "date", "value", "order", "profit", "refund"),
                 columns_at=(("date",), ("value",), ("order",), ("profit",), ("refund",)),
                 description="把订单按月汇总：月份、收入、订单数、利润、退款率；start 之前的月份不计入", run=monthly_summary),
    OperatorSpec("quality_check", SUMMARY, (), ("date",), output_keys=("quality",), columns_at=(("date",),),
                 description="数据质量：日期是否连续，有无空值、重复日期和负收入", run=quality_check),
    OperatorSpec("anomaly_detect", SUMMARY, (), ("start",), output_keys=("anomaly",),
                 description="日收入异常检测：同星期基线 + 稳健 Z-score + 水平偏移；只报告 start 之后的异常", run=anomaly_detect),
    OperatorSpec("threshold_detect", SUMMARY, (), ("start",), output_keys=("threshold",),
                 description="动态阈值：前 28 天均值 ± 2.2σ，找出越界和持续越界", run=threshold_detect),
    OperatorSpec("trend_analyze", SUMMARY, (), (), output_keys=("trend",),
                 description="月收入趋势：线性拟合、同比、年化增速、环比与季节指数", run=trend_analyze),
    OperatorSpec("forecast_analyze", SUMMARY, (), ("horizon",), output_keys=("forecast",),
                 description="未来若干月的预测：线性趋势 × 季节因子，带区间", run=forecast_analyze),
    OperatorSpec("contribution_analyze", SUMMARY, ("start", "end"), ("date", "dimension", "value"),
                 output_keys=("contribution",), columns_at=(("date",), ("dimension",), ("value",)),
                 description="贡献度：窗口前后两段各维度的收入变化", run=contribution_analyze),
)


def register(registry: OperatorRegistry) -> OperatorRegistry:
    """把这些算子登记到一个注册表中（通常是引擎自带的注册表）。"""
    for spec in SPECS:
        registry.register(spec)
    return registry


__all__ = ["SPECS", "register", "daily_summary", "monthly_summary", "quality_check", "anomaly_detect", "threshold_detect",
           "trend_analyze", "forecast_analyze", "contribution_analyze"]
