"""Shared formatting helpers for skill artifacts."""
from __future__ import annotations

import math
from datetime import date

PALETTE = ["#0E7C66", "#E0A33A", "#4E6E9E", "#D96B4B", "#7A6FB5", "#4C9A9A", "#B08D57", "#9AA46B"]
SEVERITY = {
    "critical": {"label": "高风险", "color": "#D96B4B"},
    "warning": {"label": "关注", "color": "#E0A33A"},
    "positive": {"label": "正向", "color": "#0E7C66"},
    "info": {"label": "洞察", "color": "#4E6E9E"},
}


def fmt_num(value, digits: int = 1) -> str:
    if value is None:
        return "—"
    try:
        value = float(value)
    except (TypeError, ValueError):
        return str(value)
    if abs(value) >= 1e8:
        return f"{value / 1e8:.{digits}f} 亿"
    if abs(value) >= 1e4:
        return f"{value / 1e4:.{digits}f} 万"
    if abs(value) >= 1000:
        return f"{value:,.0f}"
    if abs(value) >= 10:
        return f"{value:,.1f}" if value % 1 else f"{value:,.0f}"
    return f"{value:,.2f}"


def fmt_metric(value, metric: str) -> str:
    if value is None:
        return "—"
    if metric in {"refund_rate", "margin"}:
        return f"{float(value):.2f}%"
    if metric == "aov":
        return f"¥{float(value):,.0f}"
    if metric in {"orders", "customers", "quantity"}:
        return f"{float(value):,.0f}"
    return f"¥{fmt_num(value)}"


def delta_pct(current, previous) -> float | None:
    try:
        current, previous = float(current), float(previous)
        if previous == 0:
            return None
        return round((current - previous) / abs(previous) * 100, 1)
    except (TypeError, ValueError):
        return None


def month_label(value: str) -> str:
    if not value:
        return ""
    return value[2:].replace("-", "/") if len(value) == 7 else value


def month_add(month: str, offset: int) -> str:
    year, mon = map(int, month.split("-"))
    idx = year * 12 + mon - 1 + offset
    return f"{idx // 12:04d}-{idx % 12 + 1:02d}"


def scale_values(values: list[float], threshold: float = 10000) -> tuple[list[float], float, str]:
    maximum = max([abs(float(v or 0)) for v in values] or [0])
    if maximum >= threshold:
        return [round(float(v or 0) / 10000, 2) for v in values], 10000, "万"
    return [round(float(v or 0), 2) for v in values], 1, ""


def spark_points(values: list[float]) -> list[float]:
    if not values:
        return []
    mx, mn = max(values), min(values)
    span = (mx - mn) or 1
    return [round(18 - (float(v) - mn) / span * 14, 1) for v in values]


def pct(part, total) -> float:
    try:
        return round(float(part) / float(total) * 100, 1)
    except (TypeError, ValueError, ZeroDivisionError):
        return 0.0


def safe_round(value, digits=2):
    try:
        if value is None or (isinstance(value, float) and math.isnan(value)):
            return None
        return round(float(value), digits)
    except (TypeError, ValueError):
        return value


def today_label() -> str:
    return date.today().strftime("%Y-%m-%d")
