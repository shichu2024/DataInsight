"""Standard data-write sinks.

Sinks are the observability edge of a pipeline: they turn a frame into something
a human can inspect (table / chart), persist it as a downloadable file, or feed
the report agent.  Every file sink records a URL served by
``GET /api/pipeline/outputs/<file>``.
"""
from __future__ import annotations

import csv
import json
import re
from datetime import datetime
from pathlib import Path

import pandas as pd

from config import PIPELINE_OUTPUT_DIR, PIPELINE_SAMPLE_ROWS, ensure_dirs
from pipeline.model import ParamSpec, json_safe
from pipeline.registry import PluginOutput, plugin
from skills.common import PALETTE, scale_values


def _input(inputs: list[PluginOutput]) -> pd.DataFrame | PluginOutput:
    if not inputs:
        return PluginOutput(error="写出节点缺少输入")
    if inputs[0].error:
        return PluginOutput(error=f"上游失败：{inputs[0].error}")
    if inputs[0].frame is None:
        return PluginOutput(error="上游没有产生数据")
    return inputs[0].frame.copy()


def _slug(value: str) -> str:
    cleaned = re.sub(r"[^0-9a-zA-Z_\-\u4e00-\u9fff]+", "_", value or "sink")
    return cleaned.strip("_")[:48] or "sink"


def _series_columns(frame: pd.DataFrame, raw: str) -> list[str]:
    requested = [c.strip() for c in str(raw or "").replace("，", ",").split(",") if c.strip()]
    if requested:
        return [c for c in requested if c in frame.columns]
    numeric = [c for c in frame.columns if pd.api.types.is_numeric_dtype(frame[c])]
    return numeric[:2]


def _sample(frame: pd.DataFrame, limit: int | None = None) -> dict:
    limit = int(limit or PIPELINE_SAMPLE_ROWS)
    preview = frame.head(limit).copy()
    rows = []
    for record in preview.to_dict(orient="records"):
        rows.append({str(key): json_safe(value) for key, value in record.items()})
    return {
        "columns": [{"key": str(c), "label": str(c),
                     "type": "number" if pd.api.types.is_numeric_dtype(frame[c]) else "text"}
                    for c in preview.columns],
        "rows": rows,
        "row_count": int(len(frame)),
        "preview_count": len(rows),
    }


def _write_file(frame: pd.DataFrame, filename: str, kind: str) -> dict:
    ensure_dirs()
    path = PIPELINE_OUTPUT_DIR / filename
    if kind == "csv":
        frame.to_csv(path, index=False, encoding="utf-8-sig")
    else:
        payload = {
            "generated_at": datetime.now().astimezone().isoformat(timespec="seconds"),
            "row_count": int(len(frame)),
            "columns": [str(c) for c in frame.columns],
            "rows": json.loads(frame.head(5000).to_json(orient="records", force_ascii=False, date_format="iso")),
        }
        path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    return {
        "filename": filename,
        "path": str(path),
        "bytes": path.stat().st_size,
        "url": f"/api/pipeline/outputs/{filename}",
        "kind": kind,
    }


@plugin(
    "table_sink",
    "表格写出与查看",
    "sink",
    "把结果写成可查看的表格，保留预览行、列信息与行数。",
    params=[
        ParamSpec("title", "标题", "string", default="流水线结果"),
        ParamSpec("limit", "预览行数", "integer", default=12, min=1, max=200),
        ParamSpec("note", "备注", "string", default=""),
    ],
    tags=["sink", "table", "view"],
    output="table",
    category="sink",
)
def table_sink(node, inputs, ctx):
    frame = _input(inputs)
    if isinstance(frame, PluginOutput):
        return frame
    sample = _sample(frame, node.params.get("limit"))
    artifact = {
        "kind": "pipeline_sink",
        "title": str(node.params.get("title") or "流水线结果"),
        "subtitle": f"表格 · {len(frame)} 行",
        "data": {
            "sink": "table",
            "node_id": node.id,
            "table": sample,
            "note": str(node.params.get("note") or ""),
        },
    }
    return PluginOutput(
        frame=None,
        metrics={"sink": "table", "rows": int(len(frame)), "columns": [str(c) for c in frame.columns][:24]},
        artifacts=[artifact],
        note=f"表格写出 {len(frame)} 行",
    )


@plugin(
    "chart_sink",
    "图表写出与查看",
    "sink",
    "把结果写成可查看的图表，自动识别折线/柱状/排行/占比。",
    params=[
        ParamSpec("chart", "图表类型", "enum", default="auto",
                  options=["auto", "line", "bar", "hbar", "donut"]),
        ParamSpec("x", "X 轴字段", "column", default="", description="留空使用第一列"),
        ParamSpec("y", "数值字段", "columns", default="", description="逗号分隔，留空自动选择"),
        ParamSpec("title", "标题", "string", default=""),
    ],
    tags=["sink", "chart", "view"],
    output="chart",
    category="sink",
)
def chart_sink(node, inputs, ctx):
    frame = _input(inputs)
    if isinstance(frame, PluginOutput):
        return frame
    if frame.empty:
        return PluginOutput(error="没有数据可绘图")
    chart_type = str(node.params.get("chart") or "auto")
    x_column = str(node.params.get("x") or "").strip()
    if not x_column or x_column not in frame.columns:
        x_column = str(frame.columns[0])
    y_columns = _series_columns(frame, node.params.get("y") or "")
    if not y_columns:
        y_columns = [x_column] if x_column != str(frame.columns[0]) else [str(frame.columns[-1])]
    if chart_type == "auto":
        if len(frame) <= 1:
            chart_type = "kpi"
        elif x_column in {"month", "order_month", "day", "order_date", "period"} or "date" in x_column.lower():
            chart_type = "line"
        elif len(y_columns) == 1 and frame[y_columns[0]].sum() > 0 and len(frame) <= 6 and \
                pd.api.types.is_string_dtype(frame[x_column]):
            chart_type = "donut"
        elif len(frame) > 10:
            chart_type = "hbar"
        else:
            chart_type = "bar"

    labels = [str(v) for v in frame[x_column].tolist()]
    series = []
    all_values: list[float] = []
    for index, column in enumerate(y_columns):
        values = pd.to_numeric(frame[column], errors="coerce").fillna(0).astype(float).tolist()
        all_values.extend(values)
        series.append(
            {
                "name": column,
                "values": values,
                "raw_values": values,
                "color": PALETTE[index % len(PALETTE)],
            }
        )
    factor = 10000 if max([abs(v) for v in all_values] or [0]) >= 10000 else 1
    for item in series:
        item["values"] = [round(v / factor, 2) for v in item["values"]]
    title = str(node.params.get("title") or "") or f"{x_column} × {'/'.join(y_columns)}"
    spec = {
        "type": chart_type,
        "title": title,
        "labels": labels,
        "series": series,
        "value_scale": factor,
        "value_suffix": "万" if factor == 10000 else "",
        "format": "number",
    }
    artifact = {
        "kind": "pipeline_sink",
        "title": title,
        "subtitle": f"{chart_type} · {len(labels)} 个数据点",
        "data": {"sink": "chart", "node_id": node.id, "spec": spec},
    }
    return PluginOutput(
        frame=None,
        metrics={"sink": "chart", "chart": chart_type, "points": len(labels)},
        artifacts=[artifact],
        note=f"图表写出 · {chart_type}",
    )


@plugin(
    "json_sink",
    "JSON 文件写出",
    "sink",
    "把结果写成 JSON 文件，可在结果卡中查看并下载。",
    params=[
        ParamSpec("name", "文件名前缀", "string", default="result"),
        ParamSpec("limit", "写入行数", "integer", default=5000, min=1, max=100000),
    ],
    tags=["sink", "file", "json"],
    output="file",
    category="sink",
)
def json_sink(node, inputs, ctx):
    frame = _input(inputs)
    if isinstance(frame, PluginOutput):
        return frame
    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    filename = f"{_slug(str(node.params.get('name') or 'result'))}_{stamp}.json"
    info = _write_file(frame.head(int(node.params.get("limit") or 5000)), filename, "json")
    sample = _sample(frame)
    artifact = {
        "kind": "pipeline_sink",
        "title": f"JSON 写出 · {info['filename']}",
        "subtitle": f"{info['bytes'] / 1024:.1f} KB · 可下载",
        "data": {"sink": "file", "node_id": node.id, "file": info, "table": sample},
    }
    return PluginOutput(
        frame=None,
        metrics={"sink": "json", "rows": int(len(frame)), **info},
        artifacts=[artifact],
        files=[info],
        note=f"JSON 写出 {len(frame)} 行 / {info['bytes'] / 1024:.1f} KB",
    )


@plugin(
    "csv_sink",
    "CSV 文件写出",
    "sink",
    "把结果写成 CSV 文件，可在结果卡中查看并下载。",
    params=[
        ParamSpec("name", "文件名前缀", "string", default="result"),
        ParamSpec("limit", "写入行数", "integer", default=20000, min=1, max=200000),
    ],
    tags=["sink", "file", "csv"],
    output="file",
    category="sink",
)
def csv_sink(node, inputs, ctx):
    frame = _input(inputs)
    if isinstance(frame, PluginOutput):
        return frame
    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    filename = f"{_slug(str(node.params.get('name') or 'result'))}_{stamp}.csv"
    info = _write_file(frame.head(int(node.params.get("limit") or 20000)), filename, "csv")
    sample = _sample(frame)
    artifact = {
        "kind": "pipeline_sink",
        "title": f"CSV 写出 · {info['filename']}",
        "subtitle": f"{info['bytes'] / 1024:.1f} KB · 可下载",
        "data": {"sink": "file", "node_id": node.id, "file": info, "table": sample},
    }
    return PluginOutput(
        frame=None,
        metrics={"sink": "csv", "rows": int(len(frame)), **info},
        artifacts=[artifact],
        files=[info],
        note=f"CSV 写出 {len(frame)} 行 / {info['bytes'] / 1024:.1f} KB",
    )


@plugin(
    "report_sink",
    "报告数据供给",
    "sink",
    "把结果登记为报告 Agent 的数据源，后续可直接生成 PPT。",
    params=[
        ParamSpec("name", "数据集名称", "string", default="pipeline_result"),
        ParamSpec("description", "说明", "string", default=""),
    ],
    tags=["sink", "report"],
    output="table",
    category="sink",
)
def report_sink(node, inputs, ctx):
    frame = _input(inputs)
    if isinstance(frame, PluginOutput):
        return frame
    name = str(node.params.get("name") or "pipeline_result")
    feeds = ctx.get("pipeline_report_feeds") or {}
    feeds[name] = {"rows": int(len(frame)), "columns": [str(c) for c in frame.columns][:24],
                   "description": str(node.params.get("description") or "")}
    ctx.set("pipeline_report_feeds", feeds)
    ctx.memory[f"pipeline_feed_{name}"] = frame.copy()
    artifact = {
        "kind": "pipeline_sink",
        "title": f"报告数据源 · {name}",
        "subtitle": f"{len(frame)} 行已登记",
        "data": {"sink": "report", "node_id": node.id, "name": name, "table": _sample(frame)},
    }
    return PluginOutput(
        frame=None,
        metrics={"sink": "report", "rows": int(len(frame)), "name": name},
        artifacts=[artifact],
        note=f"已登记报告数据源 {name}",
    )
