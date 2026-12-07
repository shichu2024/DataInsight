"""Standard analysis operators.

Operators follow a uniform contract: one or more input frames in, one frame plus
metrics out.  Each operator declares a stable name and a typed parameter schema,
so the designer can compose them and the UI can render their parameters.
"""
from __future__ import annotations

import json
import math

import numpy as np
import pandas as pd

from pipeline.model import ParamSpec
from pipeline.registry import PluginOutput, plugin


# --------------------------------------------------------------------- utils
def _input(inputs: list[PluginOutput], index: int = 0) -> pd.DataFrame | PluginOutput:
    if len(inputs) <= index or inputs[index].frame is None:
        return PluginOutput(error=f"缺少第 {index + 1} 个输入数据集")
    if inputs[index].error:
        return PluginOutput(error=f"上游失败：{inputs[index].error}")
    return inputs[index].frame.copy()


def _numeric(frame: pd.DataFrame, column: str) -> pd.Series:
    if column not in frame.columns:
        raise KeyError(f"列 {column} 不存在，可用列：{', '.join(map(str, frame.columns[:12]))}")
    return pd.to_numeric(frame[column], errors="coerce")


def _parse_metrics(raw) -> list[dict]:
    if isinstance(raw, list):
        items = raw
    elif isinstance(raw, str) and raw.strip():
        try:
            parsed = json.loads(raw)
            items = parsed if isinstance(parsed, list) else []
        except json.JSONDecodeError:
            items = []
            for part in raw.replace("，", ",").split(","):
                part = part.strip()
                if not part:
                    continue
                bits = [b.strip() for b in part.split(":")]
                if len(bits) == 1:
                    items.append({"column": bits[0], "agg": "sum", "alias": bits[0]})
                else:
                    items.append(
                        {
                            "column": bits[0],
                            "agg": bits[1] if len(bits) > 1 else "sum",
                            "alias": bits[2] if len(bits) > 2 else f"{bits[0]}_{bits[1]}",
                        }
                    )
    else:
        items = []
    return [i for i in items if isinstance(i, dict) and i.get("column")]


def _round(value, digits):
    try:
        if value is None or (isinstance(value, float) and math.isnan(value)):
            return None
        return round(float(value), int(digits))
    except (TypeError, ValueError):
        return value


def _safe_metric(value):
    if isinstance(value, (np.integer,)):
        return int(value)
    if isinstance(value, (np.floating,)):
        return None if math.isnan(float(value)) else round(float(value), 4)
    if isinstance(value, float):
        return None if math.isnan(value) else round(value, 4)
    return value


# ----------------------------------------------------------------- operators
@plugin(
    "filter_rows",
    "条件过滤",
    "operator",
    "按列条件过滤行，支持比较、包含、区间与集合匹配。",
    params=[
        ParamSpec("column", "过滤列", "column", required=True),
        ParamSpec("op", "操作符", "enum", default="gt",
                  options=["eq", "ne", "gt", "gte", "lt", "lte", "in", "not_in", "contains", "between"]),
        ParamSpec("value", "值", "string", required=True),
        ParamSpec("value2", "区间上界", "string", default="", description="op=between 时使用"),
    ],
    tags=["transform", "filter"],
    category="transform",
)
def filter_rows(node, inputs, ctx):
    frame = _input(inputs)
    if isinstance(frame, PluginOutput):
        return frame
    column = str(node.params.get("column") or "")
    op = str(node.params.get("op") or "gt")
    raw = node.params.get("value")
    if column not in frame.columns:
        return PluginOutput(error=f"列 {column} 不存在")
    series = frame[column]
    before = len(frame)
    try:
        if op in {"eq", "ne"}:
            numeric = pd.to_numeric(series, errors="coerce")
            target_num = pd.to_numeric(pd.Series([raw]), errors="coerce").iloc[0]
            if pd.notna(target_num) and numeric.notna().any():
                mask = numeric == target_num
            else:
                mask = series.astype(str) == str(raw)
            if op == "ne":
                mask = ~mask
        elif op in {"gt", "gte", "lt", "lte"}:
            numeric = pd.to_numeric(series, errors="coerce")
            target = float(raw)
            mask = {"gt": numeric > target, "gte": numeric >= target, "lt": numeric < target, "lte": numeric <= target}[op]
            mask = mask.fillna(False)
        elif op in {"in", "not_in"}:
            items = [v.strip() for v in str(raw).replace("，", ",").split(",") if v.strip()]
            mask = series.astype(str).isin(items)
            if op == "not_in":
                mask = ~mask
        elif op == "contains":
            mask = series.astype(str).str.contains(str(raw), na=False, regex=False)
        else:  # between
            numeric = pd.to_numeric(series, errors="coerce")
            low, high = float(raw), float(node.params.get("value2") or raw)
            mask = numeric.between(low, high).fillna(False)
    except (TypeError, ValueError) as exc:
        return PluginOutput(error=f"过滤参数无效：{exc}")
    result = frame[mask].reset_index(drop=True)
    return PluginOutput(
        frame=result,
        metrics={"rows_in": before, "rows_out": len(result), "removed": before - len(result),
                 "filter": f"{column} {op} {raw}"},
        note=f"{before} → {len(result)} 行",
    )


@plugin(
    "select_columns",
    "字段选择",
    "operator",
    "选择、重排输出字段。",
    params=[
        ParamSpec("columns", "字段列表", "columns", required=True, description="逗号分隔，按顺序输出"),
    ],
    tags=["transform", "project"],
    category="transform",
)
def select_columns(node, inputs, ctx):
    frame = _input(inputs)
    if isinstance(frame, PluginOutput):
        return frame
    columns = node.params.get("columns") or []
    if isinstance(columns, str):
        columns = [c.strip() for c in columns.replace("，", ",").split(",") if c.strip()]
    missing = [c for c in columns if c not in frame.columns]
    if missing:
        return PluginOutput(error=f"字段不存在：{', '.join(missing)}")
    result = frame[columns].copy()
    return PluginOutput(frame=result, metrics={"columns": columns, "rows": len(result)},
                        note=f"保留 {len(columns)} 个字段")


@plugin(
    "rename_columns",
    "字段重命名",
    "operator",
    "按映射重命名字段，便于统一口径命名。",
    params=[
        ParamSpec("mapping", "映射", "json", required=True, description='例如 {"revenue":"gmv"}'),
    ],
    tags=["transform", "rename"],
    category="transform",
)
def rename_columns(node, inputs, ctx):
    frame = _input(inputs)
    if isinstance(frame, PluginOutput):
        return frame
    mapping = node.params.get("mapping")
    if isinstance(mapping, str):
        try:
            mapping = json.loads(mapping)
        except json.JSONDecodeError:
            return PluginOutput(error="mapping 不是合法 JSON")
    if not isinstance(mapping, dict):
        return PluginOutput(error="mapping 需要是对象")
    result = frame.rename(columns={str(k): str(v) for k, v in mapping.items()})
    return PluginOutput(frame=result, metrics={"renamed": len(mapping), "columns": list(result.columns)[:24]},
                        note=f"重命名 {len(mapping)} 个字段")


@plugin(
    "sort_limit",
    "排序与截断",
    "operator",
    "按字段排序并截断，用于 TopN 与极值定位。",
    params=[
        ParamSpec("by", "排序字段", "column", required=True),
        ParamSpec("ascending", "升序", "boolean", default=False),
        ParamSpec("limit", "保留行数", "integer", default=10, min=1, max=10000),
    ],
    tags=["transform", "sort"],
    category="transform",
)
def sort_limit(node, inputs, ctx):
    frame = _input(inputs)
    if isinstance(frame, PluginOutput):
        return frame
    by = str(node.params.get("by") or "")
    if by not in frame.columns:
        return PluginOutput(error=f"列 {by} 不存在")
    ascending = bool(node.params.get("ascending", False))
    limit = int(node.params.get("limit") or 10)
    result = frame.sort_values(by=by, ascending=ascending, kind="mergesort").head(limit).reset_index(drop=True)
    return PluginOutput(frame=result, metrics={"rows_out": len(result), "sorted_by": by, "ascending": ascending},
                        note=f"按 {by} {'升序' if ascending else '降序'} 取 {len(result)} 行")


@plugin(
    "dedupe",
    "去重",
    "operator",
    "按指定字段去重，保留首条或末条。",
    params=[
        ParamSpec("subset", "去重字段", "columns", default="", description="留空按全部字段"),
        ParamSpec("keep", "保留", "enum", default="first", options=["first", "last"]),
    ],
    tags=["quality", "dedupe"],
    category="quality",
)
def dedupe(node, inputs, ctx):
    frame = _input(inputs)
    if isinstance(frame, PluginOutput):
        return frame
    subset = node.params.get("subset") or []
    if isinstance(subset, str):
        subset = [c.strip() for c in subset.replace("，", ",").split(",") if c.strip()]
    before = len(frame)
    result = frame.drop_duplicates(subset=subset or None, keep=str(node.params.get("keep") or "first"))
    result = result.reset_index(drop=True)
    return PluginOutput(frame=result, metrics={"rows_in": before, "rows_out": len(result), "removed": before - len(result)},
                        note=f"去重移除 {before - len(result)} 行")


@plugin(
    "fill_missing",
    "缺失值填充",
    "operator",
    "按零值、均值、中位数或前向填充处理缺失值。",
    params=[
        ParamSpec("column", "字段", "column", required=True),
        ParamSpec("method", "方式", "enum", default="zero", options=["zero", "mean", "median", "ffill", "value"]),
        ParamSpec("value", "自定义值", "string", default="0"),
    ],
    tags=["quality", "fill"],
    category="quality",
)
def fill_missing(node, inputs, ctx):
    frame = _input(inputs)
    if isinstance(frame, PluginOutput):
        return frame
    column = str(node.params.get("column") or "")
    if column not in frame.columns:
        return PluginOutput(error=f"列 {column} 不存在")
    method = str(node.params.get("method") or "zero")
    before = int(frame[column].isna().sum())
    numeric = pd.to_numeric(frame[column], errors="coerce")
    if method == "zero":
        frame[column] = numeric.fillna(0)
    elif method == "mean":
        frame[column] = numeric.fillna(numeric.mean())
    elif method == "median":
        frame[column] = numeric.fillna(numeric.median())
    elif method == "ffill":
        frame[column] = frame[column].ffill().bfill()
    else:
        raw = node.params.get("value")
        try:
            value = float(raw)
        except (TypeError, ValueError):
            value = raw
        frame[column] = frame[column].fillna(value)
    return PluginOutput(frame=frame, metrics={"filled": before, "method": method, "column": column},
                        note=f"填充 {before} 个缺失值")


@plugin(
    "derive_metric",
    "派生指标",
    "operator",
    "用安全表达式基于现有字段计算新指标，例如 revenue - cost。",
    params=[
        ParamSpec("name", "新字段名", "string", required=True),
        ParamSpec("expr", "表达式", "string", required=True, description="仅支持算术与比较，如 (revenue-cost)/revenue"),
        ParamSpec("round", "小数位", "integer", default=2, min=0, max=8),
    ],
    tags=["transform", "metric"],
    category="transform",
)
def derive_metric(node, inputs, ctx):
    frame = _input(inputs)
    if isinstance(frame, PluginOutput):
        return frame
    name = str(node.params.get("name") or "")
    expr = str(node.params.get("expr") or "")
    forbidden = ("__", "@", "import", "lambda", "eval", "exec", "open(", "os.", "sys.", ".apply")
    if not name or not expr:
        return PluginOutput(error="name 与 expr 不能为空")
    if any(token in expr for token in forbidden):
        return PluginOutput(error="表达式包含不允许的语法")
    try:
        values = frame.eval(expr, engine="python")
    except Exception as exc:
        return PluginOutput(error=f"表达式计算失败：{exc}")
    frame[name] = pd.to_numeric(values, errors="coerce").round(int(node.params.get("round") or 2))
    return PluginOutput(frame=frame, metrics={"created": name, "expr": expr, "rows": len(frame)},
                        note=f"新增指标 {name}")


@plugin(
    "ratio_metric",
    "比率指标",
    "operator",
    "计算两个字段的比率，可选择乘以 100 转为百分比。",
    params=[
        ParamSpec("numerator", "分子", "column", required=True),
        ParamSpec("denominator", "分母", "column", required=True),
        ParamSpec("name", "新字段名", "string", required=True),
        ParamSpec("scale", "倍数", "number", default=1, description="百分比填 100"),
        ParamSpec("round", "小数位", "integer", default=2, min=0, max=8),
    ],
    tags=["transform", "metric"],
    category="transform",
)
def ratio_metric(node, inputs, ctx):
    frame = _input(inputs)
    if isinstance(frame, PluginOutput):
        return frame
    num = str(node.params.get("numerator") or "")
    den = str(node.params.get("denominator") or "")
    name = str(node.params.get("name") or "")
    if num not in frame.columns or den not in frame.columns:
        return PluginOutput(error="分子或分母字段不存在")
    scale = float(node.params.get("scale") or 1)
    denominator = pd.to_numeric(frame[den], errors="coerce").replace(0, np.nan)
    frame[name] = (pd.to_numeric(frame[num], errors="coerce") / denominator * scale).round(
        int(node.params.get("round") or 2)
    )
    return PluginOutput(frame=frame, metrics={"created": name, "scale": scale}, note=f"新增比率 {name}")


@plugin(
    "groupby_agg",
    "分组聚合",
    "operator",
    "按维度分组并计算多个聚合指标。",
    params=[
        ParamSpec("by", "分组维度", "columns", required=True, description="逗号分隔"),
        ParamSpec("metrics", "聚合指标", "string", required=True,
                  description="格式 column:agg[:alias]，逗号分隔；agg 支持 sum/mean/median/min/max/count/nunique"),
        ParamSpec("sort_by", "排序字段", "string", default="", description="留空保持分组顺序"),
        ParamSpec("ascending", "升序", "boolean", default=False),
    ],
    tags=["transform", "aggregate"],
    category="transform",
)
def groupby_agg(node, inputs, ctx):
    frame = _input(inputs)
    if isinstance(frame, PluginOutput):
        return frame
    by = node.params.get("by") or []
    if isinstance(by, str):
        by = [c.strip() for c in by.replace("，", ",").split(",") if c.strip()]
    missing = [c for c in by if c not in frame.columns]
    if missing:
        return PluginOutput(error=f"分组字段不存在：{', '.join(missing)}")
    metrics = _parse_metrics(node.params.get("metrics"))
    if not metrics:
        return PluginOutput(error="至少需要一个聚合指标")
    agg_map = {}
    for item in metrics:
        column = str(item.get("column"))
        agg = str(item.get("agg") or "sum")
        if column not in frame.columns:
            return PluginOutput(error=f"聚合字段不存在：{column}")
        target = f"{column}__{agg}"
        agg_map[target] = (column, agg)
    grouped = frame.groupby(by, dropna=False).agg(**{k: (v[0], v[1]) for k, v in agg_map.items()}).reset_index()
    rename = {}
    for key, (column, agg) in agg_map.items():
        alias = next((m.get("alias") for m in metrics if str(m.get("column")) == column and str(m.get("agg") or "sum") == agg), None)
        rename[key] = alias or f"{column}_{agg}"
    grouped = grouped.rename(columns=rename)
    sort_by = str(node.params.get("sort_by") or "").strip()
    if sort_by and sort_by in grouped.columns:
        grouped = grouped.sort_values(by=sort_by, ascending=bool(node.params.get("ascending", False)), kind="mergesort")
    grouped = grouped.reset_index(drop=True)
    return PluginOutput(
        frame=grouped,
        metrics={"rows_in": len(frame), "rows_out": len(grouped), "by": by, "metrics": list(rename.values())},
        note=f"{len(frame)} 行 → {len(grouped)} 组",
    )


@plugin(
    "rolling_stats",
    "滚动统计",
    "operator",
    "计算移动平均、移动标准差等滚动指标，用于平滑与动量观察。",
    params=[
        ParamSpec("column", "字段", "column", required=True),
        ParamSpec("window", "窗口", "integer", default=3, min=2, max=90),
        ParamSpec("agg", "统计量", "enum", default="mean", options=["mean", "median", "std", "sum", "min", "max"]),
        ParamSpec("name", "新字段名", "string", default="", description="留空自动命名"),
        ParamSpec("shift", "滞后", "integer", default=0, min=0, max=30, description="1 表示只使用历史值"),
    ],
    tags=["statistics", "rolling"],
    category="statistics",
)
def rolling_stats(node, inputs, ctx):
    frame = _input(inputs)
    if isinstance(frame, PluginOutput):
        return frame
    column = str(node.params.get("column") or "")
    if column not in frame.columns:
        return PluginOutput(error=f"列 {column} 不存在")
    window = int(node.params.get("window") or 3)
    agg = str(node.params.get("agg") or "mean")
    shift = int(node.params.get("shift") or 0)
    name = str(node.params.get("name") or "") or f"{column}_ma{window}"
    series = _numeric(frame, column).shift(shift)
    rolled = getattr(series.rolling(window, min_periods=max(2, window // 2)), agg)()
    frame[name] = rolled.round(4)
    return PluginOutput(frame=frame, metrics={"created": name, "window": window, "agg": agg, "shift": shift},
                        note=f"{column} 的 {window} 期{agg}")


@plugin(
    "zscore_anomaly",
    "稳健异常检测",
    "operator",
    "以滞后窗口基线计算稳健 Z-score 与 IQR 交叉验证，标记异常点。",
    params=[
        ParamSpec("column", "检测字段", "column", default="revenue"),
        ParamSpec("window", "基线窗口", "integer", default=7, min=3, max=90),
        ParamSpec("threshold", "Z 阈值", "number", default=3.5, min=1, max=10),
        ParamSpec("method", "方法", "enum", default="robust", options=["robust", "rolling"]),
        ParamSpec("iqr_k", "IQR 倍数", "number", default=1.5, min=0.5, max=5),
    ],
    tags=["statistics", "anomaly"],
    category="statistics",
)
def zscore_anomaly(node, inputs, ctx):
    frame = _input(inputs)
    if isinstance(frame, PluginOutput):
        return frame
    column = str(node.params.get("column") or "revenue")
    if column not in frame.columns:
        return PluginOutput(error=f"列 {column} 不存在")
    window = int(node.params.get("window") or 7)
    threshold = float(node.params.get("threshold") or 3.5)
    iqr_k = float(node.params.get("iqr_k") or 1.5)
    series = _numeric(frame, column)
    baseline = series.shift(1).rolling(window, min_periods=max(2, window // 2)).median()
    residual = series - baseline
    if str(node.params.get("method") or "robust") == "robust":
        median = float(residual.median())
        mad = float((residual - median).abs().median())
        scale = mad / 0.6745 if mad > 0 else float(residual.std() or 1)
    else:
        median = 0.0
        scale = float(residual.std() or 1)
    z = (residual - median) / (scale or 1)
    q1, q3 = np.nanpercentile(series.to_numpy(dtype=float), [25, 75])
    iqr = q3 - q1
    low, high = q1 - iqr_k * iqr, q3 + iqr_k * iqr
    outside = (series < low) | (series > high)
    is_anomaly = (z.abs() >= threshold) & outside.fillna(False)
    frame[f"{column}_baseline"] = baseline.round(2)
    frame[f"{column}_z"] = z.round(2)
    frame["is_anomaly"] = is_anomaly.fillna(False)
    frame["anomaly_dir"] = np.where(is_anomaly.fillna(False), np.where(z < 0, "down", "up"), "")
    anomalies = frame[frame["is_anomaly"]]
    peak = None
    if len(anomalies):
        idx = anomalies[f"{column}_z"].abs().idxmax()
        peak = {
            "label": str(frame.loc[idx, frame.columns[0]]),
            "value": _safe_metric(frame.loc[idx, column]),
            "z": _safe_metric(frame.loc[idx, f"{column}_z"]),
            "direction": "down" if frame.loc[idx, f"{column}_z"] < 0 else "up",
        }
    return PluginOutput(
        frame=frame,
        metrics={
            "column": column,
            "window": window,
            "threshold": threshold,
            "scale": _safe_metric(scale),
            "iqr_bounds": [_safe_metric(low), _safe_metric(high)],
            "anomaly_count": int(len(anomalies)),
            "peak": peak,
            "dates": [str(v) for v in anomalies[frame.columns[0]].head(8).tolist()],
        },
        note=f"检测到 {len(anomalies)} 个异常点",
    )


@plugin(
    "trend_fit",
    "趋势拟合",
    "operator",
    "对序列做最小二乘线性拟合，输出斜率、截距、R² 与拟合列。",
    params=[
        ParamSpec("column", "数值字段", "column", default="revenue"),
        ParamSpec("x", "X 轴字段", "string", default="", description="留空使用行序号"),
        ParamSpec("name", "拟合列名", "string", default="", description="留空为 <字段>_trend"),
    ],
    tags=["statistics", "trend"],
    category="statistics",
)
def trend_fit(node, inputs, ctx):
    frame = _input(inputs)
    if isinstance(frame, PluginOutput):
        return frame
    column = str(node.params.get("column") or "revenue")
    if column not in frame.columns:
        return PluginOutput(error=f"列 {column} 不存在")
    x_name = str(node.params.get("x") or "").strip()
    values = _numeric(frame, column).to_numpy(dtype=float)
    mask = ~np.isnan(values)
    if mask.sum() < 2:
        return PluginOutput(error="有效样本不足，无法拟合")
    x = np.arange(len(values))[mask] if not x_name or x_name not in frame.columns else _numeric(frame, x_name).to_numpy(dtype=float)[mask]
    slope, intercept = np.polyfit(x, values[mask], 1)
    fitted = slope * np.arange(len(values)) + intercept
    ss_res = float(np.nansum((values - fitted) ** 2))
    ss_tot = float(np.nansum((values - np.nanmean(values)) ** 2))
    r2 = 1 - ss_res / ss_tot if ss_tot else 0.0
    name = str(node.params.get("name") or "") or f"{column}_trend"
    frame[name] = np.round(fitted, 2)
    return PluginOutput(
        frame=frame,
        metrics={
            "column": column,
            "slope": _safe_metric(slope),
            "intercept": _safe_metric(intercept),
            "r2": _safe_metric(r2),
            "annualized_pct": _safe_metric(slope * 12 / (float(np.nanmean(values)) or 1) * 100),
            "direction": "up" if slope > 0 else "down",
        },
        note=f"斜率 {slope:+.2f} · R² {r2:.2f}",
    )


@plugin(
    "threshold_band",
    "动态阈值",
    "operator",
    "使用滞后滚动均值 ± k 倍标准差生成动态上下界并标记越界。",
    params=[
        ParamSpec("column", "数值字段", "column", default="revenue"),
        ParamSpec("window", "窗口", "integer", default=28, min=3, max=180),
        ParamSpec("k", "标准差倍数", "number", default=2.2, min=0.5, max=6),
        ParamSpec("min_periods", "最少样本", "integer", default=7, min=2, max=60),
    ],
    tags=["statistics", "threshold"],
    category="statistics",
)
def threshold_band(node, inputs, ctx):
    frame = _input(inputs)
    if isinstance(frame, PluginOutput):
        return frame
    column = str(node.params.get("column") or "revenue")
    if column not in frame.columns:
        return PluginOutput(error=f"列 {column} 不存在")
    window = int(node.params.get("window") or 28)
    k = float(node.params.get("k") or 2.2)
    min_periods = int(node.params.get("min_periods") or 7)
    series = _numeric(frame, column)
    shifted = series.shift(1)
    mean = shifted.rolling(window, min_periods=min_periods).mean()
    std = shifted.rolling(window, min_periods=min_periods).std()
    frame[f"{column}_upper"] = (mean + k * std).round(2)
    frame[f"{column}_lower"] = (mean - k * std).round(2)
    frame["breach"] = np.where(series > frame[f"{column}_upper"], "above",
                               np.where(series < frame[f"{column}_lower"], "below", ""))
    breaches = frame[frame["breach"] != ""]
    runs: list[dict] = []
    for _, row in breaches.iterrows():
        label = str(row[frame.columns[0]])
        kind = row["breach"]
        if runs and runs[-1]["kind"] == kind and len(runs[-1]["dates"]) < 30:
            runs[-1]["dates"].append(label)
        else:
            runs.append({"kind": kind, "dates": [label]})
    persistent = [r for r in runs if len(r["dates"]) >= 3]
    return PluginOutput(
        frame=frame,
        metrics={
            "column": column,
            "window": window,
            "k": k,
            "breach_count": int(len(breaches)),
            "persistent_runs": len(persistent),
            "runs": [{"kind": r["kind"], "days": len(r["dates"]), "start": r["dates"][0], "end": r["dates"][-1]} for r in runs[:8]],
        },
        note=f"{len(breaches)} 次越界，{len(persistent)} 段持续异常",
    )


@plugin(
    "contribution_split",
    "贡献度拆解",
    "operator",
    "把序列按前后两段对比，计算各维度的增量与贡献率。",
    params=[
        ParamSpec("dim", "维度字段", "column", default="category"),
        ParamSpec("value", "数值字段", "column", default="revenue"),
        ParamSpec("split", "拆分位置", "number", default=0.5, min=0.1, max=0.9),
        ParamSpec("top_n", "保留项数", "integer", default=8, min=2, max=30),
    ],
    tags=["statistics", "contribution"],
    category="statistics",
)
def contribution_split(node, inputs, ctx):
    frame = _input(inputs)
    if isinstance(frame, PluginOutput):
        return frame
    dim = str(node.params.get("dim") or "category")
    value = str(node.params.get("value") or "revenue")
    if dim not in frame.columns or value not in frame.columns:
        return PluginOutput(error="维度或数值字段不存在")
    split = float(node.params.get("split") or 0.5)
    pivot = max(1, min(len(frame) - 1, int(len(frame) * split)))
    first = frame.iloc[:pivot].groupby(dim)[value].sum()
    second = frame.iloc[pivot:].groupby(dim)[value].sum()
    table = pd.concat([first.rename("first"), second.rename("second")], axis=1).fillna(0).reset_index()
    table["delta"] = table["second"] - table["first"]
    total_delta = float(table["delta"].sum())
    table["contribution"] = np.where(total_delta != 0, table["delta"] / abs(total_delta) * 100, 0).round(1)
    table = table.sort_values("delta", ascending=False).head(int(node.params.get("top_n") or 8)).reset_index(drop=True)
    for column in ("first", "second", "delta"):
        table[column] = table[column].round(2)
    top = table.iloc[0].to_dict() if len(table) else None
    bottom = table.iloc[-1].to_dict() if len(table) else None
    return PluginOutput(
        frame=table,
        metrics={
            "total_delta": _safe_metric(total_delta),
            "top": {"dim": top[dim], "delta": _safe_metric(top["delta"]), "contribution": _safe_metric(top["contribution"])} if top else None,
            "bottom": {"dim": bottom[dim], "delta": _safe_metric(bottom["delta"]), "contribution": _safe_metric(bottom["contribution"])} if bottom else None,
            "split_at": pivot,
        },
        note=f"{dim} 增量拆解 · 净变化 {total_delta:+,.0f}",
    )


@plugin(
    "forecast_linear",
    "线性预测",
    "operator",
    "基于线性趋势与月度季节因子预测未来若干期，并给出区间。",
    params=[
        ParamSpec("column", "数值字段", "column", default="revenue"),
        ParamSpec("horizon", "预测期数", "integer", default=3, min=1, max=12),
        ParamSpec("seasonal", "季节因子", "boolean", default=True),
        ParamSpec("x", "时间字段", "string", default="", description="用于生成未来标签，如 month"),
        ParamSpec("band", "区间倍数", "number", default=1.5, min=0.5, max=4),
    ],
    tags=["statistics", "forecast"],
    category="statistics",
)
def forecast_linear(node, inputs, ctx):
    frame = _input(inputs)
    if isinstance(frame, PluginOutput):
        return frame
    column = str(node.params.get("column") or "revenue")
    if column not in frame.columns:
        return PluginOutput(error=f"列 {column} 不存在")
    values = _numeric(frame, column).to_numpy(dtype=float)
    if np.isnan(values).all() or len(values) < 4:
        return PluginOutput(error="样本不足，无法预测")
    x = np.arange(len(values))
    mask = ~np.isnan(values)
    slope, intercept = np.polyfit(x[mask], values[mask], 1)
    residual = values[mask] - (slope * x[mask] + intercept)
    sigma = float(np.nanstd(residual))
    horizon = int(node.params.get("horizon") or 3)
    band = float(node.params.get("band") or 1.5)

    x_name = str(node.params.get("x") or "").strip()
    labels = frame[x_name].astype(str).tolist() if x_name and x_name in frame.columns else [str(i + 1) for i in x]
    future_labels: list[str] = []
    last = labels[-1] if labels else ""
    if len(last) == 7 and last[4] == "-":
        year, month = int(last[:4]), int(last[5:])
        for step in range(1, horizon + 1):
            index = year * 12 + month - 1 + step
            future_labels.append(f"{index // 12:04d}-{index % 12 + 1:02d}")
    else:
        future_labels = [f"T+{step}" for step in range(1, horizon + 1)]

    seasonal = {}
    if bool(node.params.get("seasonal", True)) and len(last) == 7 and last[4] == "-":
        months = [int(str(v)[5:7]) for v in labels if len(str(v)) == 7 and str(v)[4] == "-"]
        overall = float(np.nanmean(values)) or 1
        for month_number in range(1, 13):
            idx = [i for i, m in enumerate(months) if m == month_number]
            seasonal[month_number] = float(np.nanmean(values[idx]) / overall) if idx else 1.0

    rows = []
    for step in range(1, horizon + 1):
        label = future_labels[step - 1]
        trend_value = slope * (len(values) - 1 + step) + intercept
        factor = 1.0
        if seasonal and len(label) == 7:
            factor = seasonal.get(int(label[5:7]), 1.0)
        value = max(0.0, trend_value * factor)
        rows.append(
            {
                "period": label,
                "forecast": round(value, 2),
                "low": round(max(0.0, value - band * sigma), 2),
                "high": round(value + band * sigma, 2),
            }
        )
    result = pd.DataFrame(rows)
    return PluginOutput(
        frame=result,
        metrics={
            "slope": _safe_metric(slope),
            "sigma": _safe_metric(sigma),
            "horizon": horizon,
            "seasonal": bool(seasonal),
            "total": _safe_metric(sum(r["forecast"] for r in rows)),
            "periods": [r["period"] for r in rows],
        },
        note=f"预测 {horizon} 期，合计 {sum(r['forecast'] for r in rows):,.0f}",
    )


@plugin(
    "describe_stats",
    "描述统计",
    "operator",
    "输出数值字段的计数、均值、标准差、分位数与缺失率。",
    params=[
        ParamSpec("columns", "字段列表", "columns", default="", description="留空自动选择数值字段"),
        ParamSpec("quantiles", "分位数", "string", default="0.25,0.5,0.75"),
    ],
    tags=["quality", "describe"],
    category="quality",
)
def describe_stats(node, inputs, ctx):
    frame = _input(inputs)
    if isinstance(frame, PluginOutput):
        return frame
    columns = node.params.get("columns") or []
    if isinstance(columns, str):
        columns = [c.strip() for c in columns.replace("，", ",").split(",") if c.strip()]
    if not columns:
        columns = [c for c in frame.columns if pd.api.types.is_numeric_dtype(frame[c])][:8]
    try:
        quantiles = [float(v) for v in str(node.params.get("quantiles") or "0.25,0.5,0.75").split(",") if v.strip()]
    except ValueError:
        quantiles = [0.25, 0.5, 0.75]
    rows = []
    for column in columns:
        if column not in frame.columns:
            continue
        series = pd.to_numeric(frame[column], errors="coerce")
        row = {
            "column": column,
            "count": int(series.notna().sum()),
            "missing": int(series.isna().sum()),
            "mean": _safe_metric(series.mean()),
            "std": _safe_metric(series.std()),
            "min": _safe_metric(series.min()),
            "max": _safe_metric(series.max()),
        }
        for q in quantiles:
            row[f"q{q}"] = _safe_metric(series.quantile(q))
        rows.append(row)
    result = pd.DataFrame(rows)
    return PluginOutput(frame=result, metrics={"columns": columns, "rows_out": len(result)},
                        note=f"描述 {len(result)} 个字段")


@plugin(
    "quality_check",
    "质量检查",
    "operator",
    "检查缺失、重复、负值与空结果，输出通过/失败清单。",
    params=[
        ParamSpec("keys", "业务主键", "columns", default="", description="用于重复检查，留空按全部字段"),
        ParamSpec("non_negative", "非负字段", "columns", default="", description="检查负值的数值字段"),
    ],
    tags=["quality", "check"],
    category="quality",
)
def quality_check(node, inputs, ctx):
    frame = _input(inputs)
    if isinstance(frame, PluginOutput):
        return frame
    keys = node.params.get("keys") or []
    if isinstance(keys, str):
        keys = [c.strip() for c in keys.replace("，", ",").split(",") if c.strip()]
    non_negative = node.params.get("non_negative") or []
    if isinstance(non_negative, str):
        non_negative = [c.strip() for c in non_negative.replace("，", ",").split(",") if c.strip()]
    duplicate = int(frame.duplicated(subset=keys or None).sum())
    negatives = {
        column: int((pd.to_numeric(frame[column], errors="coerce") < 0).sum())
        for column in non_negative
        if column in frame.columns
    }
    nulls = int(frame.isna().sum().sum())
    checks = [
        {"label": "空结果", "pass": len(frame) > 0, "value": f"{len(frame)} 行"},
        {"label": "字段缺失", "pass": nulls == 0, "value": str(nulls)},
        {"label": "重复行", "pass": duplicate == 0, "value": str(duplicate)},
        {"label": "非负校验", "pass": all(v == 0 for v in negatives.values()),
         "value": ", ".join(f"{k}:{v}" for k, v in negatives.items()) or "未指定"},
    ]
    result = pd.DataFrame([{"check": c["label"], "value": c["value"], "pass": c["pass"]} for c in checks])
    return PluginOutput(
        frame=result,
        metrics={"checks": checks, "rows": len(frame), "passed": all(c["pass"] for c in checks)},
        note=f"{sum(1 for c in checks if c['pass'])}/{len(checks)} 项通过",
    )


@plugin(
    "join_frames",
    "数据集关联",
    "operator",
    "按关联键合并两个数据集。",
    params=[
        ParamSpec("on", "关联键", "string", required=True),
        ParamSpec("how", "方式", "enum", default="inner", options=["inner", "left", "right", "outer"]),
        ParamSpec("suffix", "重名后缀", "string", default="_b"),
    ],
    tags=["transform", "join"],
    category="transform",
)
def join_frames(node, inputs, ctx):
    if len(inputs) < 2:
        return PluginOutput(error="join 需要两个输入")
    left = _input(inputs, 0)
    right = _input(inputs, 1)
    if isinstance(left, PluginOutput):
        return left
    if isinstance(right, PluginOutput):
        return right
    on = str(node.params.get("on") or "")
    if on not in left.columns or on not in right.columns:
        return PluginOutput(error=f"关联键 {on} 不在两个数据集中")
    result = left.merge(
        right,
        on=on,
        how=str(node.params.get("how") or "inner"),
        suffixes=("", str(node.params.get("suffix") or "_b")),
    )
    return PluginOutput(frame=result, metrics={"rows_out": len(result), "on": on, "how": node.params.get("how")},
                        note=f"关联后 {len(result)} 行")


@plugin(
    "rank_values",
    "排名",
    "operator",
    "按数值字段生成排序名次与占比。",
    params=[
        ParamSpec("by", "排序字段", "column", required=True),
        ParamSpec("ascending", "升序", "boolean", default=False),
        ParamSpec("rank_name", "名次字段", "string", default="rank"),
        ParamSpec("share_name", "占比字段", "string", default="share"),
    ],
    tags=["transform", "rank"],
    category="transform",
)
def rank_values(node, inputs, ctx):
    frame = _input(inputs)
    if isinstance(frame, PluginOutput):
        return frame
    by = str(node.params.get("by") or "")
    if by not in frame.columns:
        return PluginOutput(error=f"列 {by} 不存在")
    ascending = bool(node.params.get("ascending", False))
    rank_name = str(node.params.get("rank_name") or "rank")
    share_name = str(node.params.get("share_name") or "share")
    frame[rank_name] = frame[by].rank(ascending=ascending, method="min").astype(int)
    total = float(pd.to_numeric(frame[by], errors="coerce").sum()) or 1.0
    frame[share_name] = (pd.to_numeric(frame[by], errors="coerce") / total * 100).round(2)
    frame = frame.sort_values(rank_name).reset_index(drop=True)
    return PluginOutput(frame=frame, metrics={"ranked_by": by, "rows": len(frame)},
                        note=f"生成名次与占比（{by}）")


@plugin(
    "pivot_table",
    "透视",
    "operator",
    "按两个维度透视数值字段，用于交叉分析。",
    params=[
        ParamSpec("index", "行维度", "column", required=True),
        ParamSpec("columns", "列维度", "column", required=True),
        ParamSpec("values", "数值字段", "column", required=True),
        ParamSpec("aggfunc", "聚合", "enum", default="sum", options=["sum", "mean", "count", "max", "min"]),
    ],
    tags=["transform", "pivot"],
    category="transform",
)
def pivot_table(node, inputs, ctx):
    frame = _input(inputs)
    if isinstance(frame, PluginOutput):
        return frame
    index = str(node.params.get("index") or "")
    columns = str(node.params.get("columns") or "")
    values = str(node.params.get("values") or "")
    for column in (index, columns, values):
        if column not in frame.columns:
            return PluginOutput(error=f"列 {column} 不存在")
    result = pd.pivot_table(
        frame,
        index=index,
        columns=columns,
        values=values,
        aggfunc=str(node.params.get("aggfunc") or "sum"),
        fill_value=0,
    ).reset_index()
    result.columns = [str(c) for c in result.columns]
    return PluginOutput(frame=result.reset_index(drop=True),
                        metrics={"rows_out": len(result), "columns": list(result.columns)[:24]},
                        note=f"透视 {len(result)} 行")
