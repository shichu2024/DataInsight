"""Logical operators shared by OneQuery and the compute engine.

Everything here works on pandas DataFrames and is deliberately small: the demo
needs correct, inspectable results, not a full SQL engine.
"""
from __future__ import annotations

import sqlite3
from typing import Any

import numpy as np
import pandas as pd

METRIC_SPECS: dict[str, dict[str, Any]] = {
    "gmv": {"label": "GMV", "kind": "sum", "column": "revenue"},
    "revenue": {"label": "收入", "kind": "sum", "column": "revenue"},
    "orders": {"label": "订单量", "kind": "nunique", "column": "order_id"},
    "customers": {"label": "客户数", "kind": "nunique", "column": "customer_id"},
    "profit": {"label": "利润", "kind": "sum", "column": "profit"},
    "quantity": {"label": "销量", "kind": "sum", "column": "quantity"},
    "refunds": {"label": "退款单数", "kind": "sum", "column": "is_refund"},
    "refund_rate": {"label": "退款率", "kind": "ratio", "numerator": "is_refund", "denominator": None},
    "aov": {"label": "客单价", "kind": "ratio", "numerator": "revenue", "denominator": "order_id"},
    "margin": {"label": "利润率", "kind": "ratio", "numerator": "profit", "denominator": "revenue"},
}

AGGREGATE_METRICS = list(METRIC_SPECS)


def aggregate(df: pd.DataFrame, params: dict) -> pd.DataFrame:
    group_by = [str(c) for c in (params.get("group_by") or []) if str(c) in df.columns]
    metrics = params.get("metrics") or [{"metric": "gmv", "as": "gmv"}]
    if not isinstance(metrics, list):
        metrics = [metrics]
    if not group_by:
        grouped = [("", df)]
    else:
        grouped = list(df.groupby(group_by, dropna=False, sort=False))

    rows = []
    for key, part in grouped:
        row: dict[str, Any] = {}
        if group_by:
            values = key if isinstance(key, tuple) else (key,)
            for col, value in zip(group_by, values):
                row[col] = value
        for item in metrics:
            if isinstance(item, str):
                name, alias = item, item
            else:
                name = str(item.get("metric") or item.get("name") or "gmv")
                alias = str(item.get("as") or name)
            row[alias] = _metric_value(part, name)
        rows.append(row)
    out = pd.DataFrame(rows)
    order = [c for c in group_by if c in out.columns]
    metrics_cols = [c for c in out.columns if c not in order]
    if order and metrics_cols:
        out = out.sort_values(metrics_cols[0], ascending=False, kind="stable").reset_index(drop=True)
    return out


def _metric_value(df: pd.DataFrame, name: str) -> float:
    spec = METRIC_SPECS.get(name)
    if spec is None:
        # Unknown metric: sum if numeric, otherwise count.
        if name in df.columns and pd.api.types.is_numeric_dtype(df[name]):
            return float(df[name].sum())
        return float(df[name].count()) if name in df.columns else 0.0
    kind = spec["kind"]
    column = spec.get("column")
    if kind == "sum":
        if column not in df.columns:
            return 0.0
        return float(pd.to_numeric(df[column], errors="coerce").fillna(0).sum())
    if kind == "nunique":
        if column not in df.columns:
            return 0.0
        return float(df[column].nunique(dropna=True))
    if name == "refund_rate":
        if "is_refund" not in df.columns:
            return 0.0
        total = len(df)
        return round(float(pd.to_numeric(df["is_refund"], errors="coerce").fillna(0).sum()) / total * 100, 2) if total else 0.0
    if name == "aov":
        if "revenue" not in df.columns or "order_id" not in df.columns:
            return 0.0
        orders = df["order_id"].nunique(dropna=True)
        return round(float(pd.to_numeric(df["revenue"], errors="coerce").fillna(0).sum()) / orders, 2) if orders else 0.0
    if name == "margin":
        if "profit" not in df.columns or "revenue" not in df.columns:
            return 0.0
        revenue = float(pd.to_numeric(df["revenue"], errors="coerce").fillna(0).sum())
        return round(float(pd.to_numeric(df["profit"], errors="coerce").fillna(0).sum()) / revenue * 100, 2) if revenue else 0.0
    return 0.0


def apply_filter(df: pd.DataFrame, params: dict) -> pd.DataFrame:
    expr = str(params.get("expr") or params.get("filter") or "").strip()
    if not expr:
        return df
    try:
        return df.query(expr).reset_index(drop=True)
    except Exception:
        try:
            return sql_query({"df": df}, f"SELECT * FROM df WHERE {expr}")
        except Exception:
            return df.iloc[0:0].copy()


def apply_project(df: pd.DataFrame, params: dict) -> pd.DataFrame:
    columns = [str(c) for c in (params.get("columns") or []) if str(c) in df.columns]
    return df[columns].copy() if columns else df


def apply_limit(df: pd.DataFrame, params: dict) -> pd.DataFrame:
    try:
        count = int(params.get("count") or params.get("limit") or 1000)
    except (TypeError, ValueError):
        count = 1000
    return df.head(max(1, count)).copy()


def _numeric(series: pd.Series) -> pd.Series:
    return pd.to_numeric(series, errors="coerce").fillna(0.0)


def analyze(df: pd.DataFrame, plugin: str, params: dict) -> pd.DataFrame:
    """Run a small AI/statistical operator on a DataFrame."""
    if df.empty:
        return df
    value_col = str(params.get("value_column") or params.get("column") or _default_value_col(df))
    time_col = str(params.get("time_column") or _default_time_col(df))
    if value_col not in df.columns:
        return df

    if plugin in {"anomaly_detect", "anomaly"}:
        return _anomaly(df, value_col, time_col, params)
    if plugin in {"trend_analyze", "trend"}:
        return _trend(df, value_col, time_col)
    if plugin in {"threshold_detect", "threshold"}:
        return _threshold(df, value_col, time_col, params)
    if plugin in {"contribution_split", "contribution"}:
        return _contribution(df, value_col, params)
    if plugin in {"forecast", "forecast_linear"}:
        return _forecast(df, value_col, time_col, params)
    if plugin in {"quality_check", "quality"}:
        return _quality(df)
    if plugin in {"period_compare", "period"}:
        return _period_compare(df, value_col, time_col, params)
    if plugin in {"correlation", "correlate"}:
        return _correlation(df, params)
    if plugin in {"record_extremes", "extremes"}:
        return _record_extremes(df, value_col, params)
    if plugin in {"proactive_scan", "scan"}:
        return _proactive_scan(df, time_col, params)
    if plugin in {"drilldown", "drill_down"}:
        return _drilldown(df, value_col, params)
    if plugin in {"factor_attribution", "metric_tree"}:
        return _factor_attribution(df, value_col, params)
    # Unknown AI operator: pass through with a marker.
    out = df.copy()
    out["operator_note"] = f"unsupported:{plugin}"
    return out


def _default_value_col(df: pd.DataFrame) -> str:
    for name in ("metric", "gmv", "revenue", "value"):
        if name in df.columns:
            return name
    numeric = [c for c in df.columns if pd.api.types.is_numeric_dtype(df[c])]
    return numeric[0] if numeric else df.columns[-1]


def _default_time_col(df: pd.DataFrame) -> str:
    for name in ("time", "ts", "day", "month", "order_date", "order_month"):
        if name in df.columns:
            return name
    return df.columns[0]


def _time_series(df: pd.DataFrame, time_col: str) -> pd.DataFrame:
    out = df.copy()
    if time_col in out.columns:
        out["_order"] = pd.to_datetime(out[time_col].astype(str), errors="coerce")
        out = out.sort_values("_order", kind="stable").reset_index(drop=True)
    return out


def _anomaly(df: pd.DataFrame, value_col: str, time_col: str, params: dict) -> pd.DataFrame:
    out = _time_series(df, time_col)
    values = _numeric(out[value_col])
    window = int(params.get("window") or 7)
    baseline = values.shift(1).rolling(window, min_periods=max(2, min(window, 4))).median()
    residual = values - baseline
    mad = float((residual - residual.median()).abs().median() or 0.0)
    scale = mad / 0.6745 if mad > 0 else float(residual.std() or 1.0)
    z = (residual - float(residual.median())) / (scale or 1.0)
    threshold = float(params.get("threshold") or 3.5)
    out["z_score"] = z.round(2)
    out["is_anomaly"] = z.abs() >= threshold
    out["deviation_pct"] = ((values / baseline.replace(0, np.nan) - 1) * 100).round(1).fillna(0.0)
    return out


def _trend(df: pd.DataFrame, value_col: str, time_col: str) -> pd.DataFrame:
    out = _time_series(df, time_col)
    values = _numeric(out[value_col]).to_numpy()
    if len(values) < 2:
        return pd.DataFrame([{"metric": "samples", "value": len(values)}])
    x = np.arange(len(values))
    slope, intercept = np.polyfit(x, values, 1)
    predicted = slope * x + intercept
    ss_res = float(((values - predicted) ** 2).sum())
    ss_tot = float(((values - values.mean()) ** 2).sum())
    r2 = 1 - ss_res / ss_tot if ss_tot else 0.0
    return pd.DataFrame(
        [
            {"metric": "slope", "value": round(float(slope), 4)},
            {"metric": "r2", "value": round(float(r2), 4)},
            {"metric": "samples", "value": len(values)},
            {"metric": "first", "value": round(float(values[0]), 2)},
            {"metric": "last", "value": round(float(values[-1]), 2)},
        ]
    )


def _threshold(df: pd.DataFrame, value_col: str, time_col: str, params: dict) -> pd.DataFrame:
    out = _time_series(df, time_col)
    values = _numeric(out[value_col])
    window = int(params.get("window") or 28)
    k = float(params.get("k") or 2.2)
    mean = values.shift(1).rolling(window, min_periods=max(2, min(window, 7))).mean()
    std = values.shift(1).rolling(window, min_periods=max(2, min(window, 7))).std()
    out["upper"] = (mean + k * std).round(2)
    out["lower"] = (mean - k * std).round(2)
    out["breach"] = np.where(values > out["upper"], "above", np.where(values < out["lower"], "below", ""))
    return out


def _contribution(df: pd.DataFrame, value_col: str, params: dict) -> pd.DataFrame:
    dimension = str(params.get("dimension") or params.get("by") or "")
    if dimension not in df.columns:
        return df
    mid = len(df) // 2
    first = df.iloc[:mid] if mid else df
    second = df.iloc[mid:] if mid else df
    current = second.groupby(dimension, dropna=False)[value_col].apply(lambda s: _numeric(s).sum())
    previous = first.groupby(dimension, dropna=False)[value_col].apply(lambda s: _numeric(s).sum())
    table = pd.concat([current.rename("current"), previous.rename("previous")], axis=1).fillna(0.0).reset_index()
    table["delta"] = (table["current"] - table["previous"]).round(2)
    total_delta = float(table["delta"].sum())
    table["contribution"] = (table["delta"] / abs(total_delta) * 100).round(1) if total_delta else 0.0
    return table.sort_values("delta", ascending=False).reset_index(drop=True)


def _forecast(df: pd.DataFrame, value_col: str, time_col: str, params: dict) -> pd.DataFrame:
    out = _time_series(df, time_col)
    values = _numeric(out[value_col]).to_numpy()
    if len(values) < 2:
        return pd.DataFrame(columns=["period", "forecast"])
    x = np.arange(len(values))
    slope, intercept = np.polyfit(x, values, 1)
    residual = values - (slope * x + intercept)
    sigma = float(np.std(residual) or 0.0)
    horizon = int(params.get("horizon") or 3)
    rows = []
    for step in range(1, horizon + 1):
        value = slope * (len(values) - 1 + step) + intercept
        rows.append(
            {
                "period": f"T+{step}",
                "forecast": round(float(value), 2),
                "lower": round(float(value - 1.5 * sigma), 2),
                "upper": round(float(value + 1.5 * sigma), 2),
            }
        )
    return pd.DataFrame(rows)


def _quality(df: pd.DataFrame) -> pd.DataFrame:
    rows = [
        {"metric": "rows", "value": int(len(df))},
        {"metric": "columns", "value": int(len(df.columns))},
        {"metric": "null_cells", "value": int(df.isna().sum().sum())},
        {"metric": "duplicate_rows", "value": int(df.duplicated().sum())},
    ]
    return pd.DataFrame(rows)


def _period_compare(df: pd.DataFrame, value_col: str, time_col: str, params: dict) -> pd.DataFrame:
    out = _time_series(df, time_col)
    values = _numeric(out[value_col])
    try:
        period_days = int(params.get("period_days") or params.get("days") or 7)
    except (TypeError, ValueError):
        period_days = 7
    current = values.iloc[-period_days:]
    previous = values.iloc[-2 * period_days : -period_days]
    if len(previous) == 0:
        mid = len(values) // 2
        current, previous = values.iloc[mid:], values.iloc[:mid]
    current_value = float(current.sum())
    previous_value = float(previous.sum())
    delta = current_value - previous_value
    pct = delta / abs(previous_value) * 100 if previous_value else 0.0
    return pd.DataFrame(
        [
            {"period": "current", "value": round(current_value, 2)},
            {"period": "previous", "value": round(previous_value, 2)},
            {"period": "delta", "value": round(delta, 2)},
            {"period": "delta_pct", "value": round(pct, 1)},
        ]
    )


def _correlation(df: pd.DataFrame, params: dict) -> pd.DataFrame:
    columns = [str(c) for c in (params.get("columns") or params.get("metrics") or []) if str(c) in df.columns]
    if not columns:
        columns = [c for c in df.columns if pd.api.types.is_numeric_dtype(df[c])][:12]
    if len(columns) < 2:
        return pd.DataFrame(columns=["metric_a", "metric_b", "correlation", "samples"])
    matrix = df[columns].apply(pd.to_numeric, errors="coerce").corr()
    rows = []
    for i, a in enumerate(columns):
        for b in columns[i + 1 :]:
            value = matrix.loc[a, b]
            if pd.isna(value):
                continue
            rows.append({"metric_a": a, "metric_b": b, "correlation": round(float(value), 3), "samples": int(len(df))})
    rows.sort(key=lambda r: -abs(r["correlation"]))
    return pd.DataFrame(rows[:20])


def _record_extremes(df: pd.DataFrame, value_col: str, params: dict) -> pd.DataFrame:
    try:
        n = int(params.get("n") or params.get("limit") or 10)
    except (TypeError, ValueError):
        n = 10
    mode = str(params.get("mode") or "top")
    ordered = df.assign(_value=_numeric(df[value_col])).sort_values("_value", ascending=(mode == "bottom"))
    out = ordered.head(max(1, n)).copy()
    out["rank"] = range(1, len(out) + 1)
    return out.drop(columns=["_value"], errors="ignore")


def _proactive_scan(df: pd.DataFrame, time_col: str, params: dict) -> pd.DataFrame:
    out = _time_series(df, time_col) if time_col in df.columns else df.copy()
    try:
        threshold = float(params.get("threshold") or 3.0)
    except (TypeError, ValueError):
        threshold = 3.0
    window = int(params.get("window") or 7)
    candidates = []
    for column in out.columns:
        if column in {time_col, "_order"} or not pd.api.types.is_numeric_dtype(out[column]):
            continue
        series = _numeric(out[column])
        if len(series) < max(10, window * 2):
            continue
        baseline = series.shift(1).rolling(window, min_periods=max(3, window // 2)).median()
        residual = series - baseline
        mad = float((residual - residual.median()).abs().median() or 0.0)
        scale = mad / 0.6745 if mad > 0 else float(residual.std() or 1.0)
        z = (residual - float(residual.median())) / (scale or 1.0)
        for idx in zip(*np.where(np.abs(z.to_numpy()) >= threshold)):
            pos = int(idx[0])
            candidates.append(
                {
                    "metric": column,
                    "time": str(out.iloc[pos][time_col]) if time_col in out.columns else str(pos),
                    "value": round(float(series.iloc[pos]), 2),
                    "baseline": round(float(baseline.iloc[pos]), 2) if pd.notna(baseline.iloc[pos]) else None,
                    "z_score": round(float(z.iloc[pos]), 2),
                    "severity": "critical" if abs(float(z.iloc[pos])) >= threshold * 1.5 else "warning",
                }
            )
    candidates.sort(key=lambda r: -abs(r["z_score"]))
    return pd.DataFrame(candidates[:100])


def _drilldown(df: pd.DataFrame, value_col: str, params: dict) -> pd.DataFrame:
    dimension = str(params.get("dimension") or params.get("by") or "")
    if dimension not in df.columns:
        return df
    try:
        top_n = int(params.get("top_n") or 10)
    except (TypeError, ValueError):
        top_n = 10
    table = df.assign(_value=_numeric(df[value_col])).groupby(dimension, dropna=False)["_value"].sum().reset_index()
    table = table.rename(columns={"_value": "value"}).sort_values("value", ascending=False)
    total = float(table["value"].sum()) or 1.0
    table["share_pct"] = (table["value"] / total * 100).round(1)
    table["cumulative_pct"] = table["share_pct"].cumsum().round(1)
    return table.head(max(1, top_n))


def _factor_attribution(df: pd.DataFrame, value_col: str, params: dict) -> pd.DataFrame:
    dimension = str(params.get("dimension") or params.get("by") or "")
    if dimension not in df.columns:
        return _period_compare(df, value_col, _default_time_col(df), params)
    mid = len(df) // 2
    first, second = df.iloc[:mid], df.iloc[mid:]
    current = second.groupby(dimension, dropna=False)[value_col].apply(lambda s: _numeric(s).sum())
    previous = first.groupby(dimension, dropna=False)[value_col].apply(lambda s: _numeric(s).sum())
    table = pd.concat([current.rename("current"), previous.rename("previous")], axis=1).fillna(0.0).reset_index()
    table["delta"] = (table["current"] - table["previous"]).round(2)
    total = float(table["delta"].sum())
    table["contribution_pct"] = (table["delta"] / abs(total) * 100).round(1) if total else 0.0
    return table.sort_values("delta", ascending=False).reset_index(drop=True)


def window_op(df: pd.DataFrame, params: dict) -> pd.DataFrame:
    """Basic window operator: rolling mean/sum or lag/lead within partitions."""
    out = df.copy()
    column = str(params.get("column") or _default_value_col(df))
    if column not in out.columns:
        return out
    function = str(params.get("function") or "mean")
    window = int(params.get("window") or 3)
    partition = [str(c) for c in (params.get("partition_by") or []) if str(c) in out.columns]
    order = [str(c) for c in (params.get("order_by") or []) if str(c) in out.columns]
    name = str(params.get("name") or f"{column}_{function}_{window}")
    values = _numeric(out[column])
    if partition:
        grouped = values.groupby([out[c] for c in partition], dropna=False)
        if function in {"lag", "lead"}:
            shifted = grouped.shift(1 if function == "lag" else -1)
        else:
            shifted = grouped.transform(lambda s: getattr(s.rolling(window, min_periods=1), function)())
    else:
        if function in {"lag", "lead"}:
            shifted = values.shift(1 if function == "lag" else -1)
        else:
            shifted = getattr(values.rolling(window, min_periods=1), function)()
    out[name] = shifted
    if order:
        out = out.sort_values(order, kind="stable").reset_index(drop=True)
    return out


def sql_query(inputs: dict[str, pd.DataFrame], sql: str) -> pd.DataFrame:
    """Execute a SQL query against input DataFrames using in-memory SQLite."""
    con = sqlite3.connect(":memory:")
    try:
        for name, frame in inputs.items():
            safe = _safe_table(name)
            frame.to_sql(safe, con, index=False, if_exists="replace")
        return pd.read_sql_query(sql, con)
    finally:
        con.close()


def _safe_table(name: str) -> str:
    value = "".join(ch for ch in str(name) if ch.isalnum() or ch == "_")
    return value or "t"


# Mapping used by services to report the operator surface.
OPERATOR_SCOPE = {
    "sql": ["filter", "project", "join", "aggregate", "window", "union", "sort", "limit"],
    "ai": [
        "anomaly_detect",
        "trend_analyze",
        "threshold_detect",
        "contribution_split",
        "forecast",
        "quality_check",
        "period_compare",
        "correlation",
        "record_extremes",
        "proactive_scan",
        "drilldown",
        "factor_attribution",
        "metric_tree",
    ],
}
