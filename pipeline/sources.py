"""Standard data-read plugins (sources).

Every source returns a pandas DataFrame plus metrics describing where the data
came from: engine, row count, elapsed time, and for remote reads the pagination
metadata.
"""
from __future__ import annotations

import json
import time
import urllib.error
import urllib.parse
import urllib.request

import pandas as pd

from config import DATA_DIR
from pipeline.model import ParamSpec
from pipeline.registry import PluginOutput, plugin
from server import warehouse

PRESETS = {
    "monthly": {
        "label": "月度经营",
        "sql": (
            "SELECT order_month AS month, ROUND(SUM(revenue),2) AS revenue, "
            "COUNT(DISTINCT order_id) AS orders, ROUND(SUM(profit),2) AS profit, "
            "ROUND(100.0*SUM(is_refund)/COUNT(*),2) AS refund_rate "
            "FROM fact_orders WHERE status != 'cancelled' {where} GROUP BY order_month ORDER BY month"
        ),
        "chart": {"x": "month", "y": "revenue"},
    },
    "daily": {
        "label": "日粒度经营",
        "sql": (
            "SELECT order_date AS day, ROUND(SUM(revenue),2) AS revenue, "
            "COUNT(DISTINCT order_id) AS orders "
            "FROM fact_orders WHERE status != 'cancelled' {where} GROUP BY order_date ORDER BY day"
        ),
        "chart": {"x": "day", "y": "revenue"},
    },
    "category": {
        "label": "品类结构",
        "sql": (
            "SELECT category, ROUND(SUM(revenue),2) AS revenue, ROUND(SUM(profit),2) AS profit, "
            "COUNT(DISTINCT order_id) AS orders "
            "FROM fact_orders WHERE status != 'cancelled' {where} GROUP BY category ORDER BY revenue DESC"
        ),
        "chart": {"x": "category", "y": "revenue"},
    },
    "region": {
        "label": "大区结构",
        "sql": (
            "SELECT region, ROUND(SUM(revenue),2) AS revenue, COUNT(DISTINCT order_id) AS orders "
            "FROM fact_orders WHERE status != 'cancelled' {where} GROUP BY region ORDER BY revenue DESC"
        ),
        "chart": {"x": "region", "y": "revenue"},
    },
    "channel": {
        "label": "渠道结构",
        "sql": (
            "SELECT channel, ROUND(SUM(revenue),2) AS revenue, "
            "ROUND(100.0*SUM(is_refund)/COUNT(*),2) AS refund_rate, COUNT(DISTINCT order_id) AS orders "
            "FROM fact_orders WHERE status != 'cancelled' {where} GROUP BY channel ORDER BY revenue DESC"
        ),
        "chart": {"x": "channel", "y": "revenue"},
    },
    "segment": {
        "label": "客户分层",
        "sql": (
            "SELECT c.segment, ROUND(SUM(f.revenue),2) AS revenue, COUNT(DISTINCT f.order_id) AS orders "
            "FROM fact_orders f JOIN dim_customer c ON f.customer_id = c.customer_id "
            "WHERE f.status != 'cancelled' {where_f} GROUP BY c.segment ORDER BY revenue DESC"
        ),
        "chart": {"x": "segment", "y": "revenue"},
    },
    "product": {
        "label": "商品排行",
        "sql": (
            "SELECT product_name, category, ROUND(SUM(revenue),2) AS revenue, "
            "SUM(quantity) AS units FROM fact_orders WHERE status != 'cancelled' {where} "
            "GROUP BY product_name, category ORDER BY revenue DESC LIMIT 20"
        ),
        "chart": {"x": "product_name", "y": "revenue"},
    },
}


def _bounds(ctx) -> tuple[str, str]:
    intent = ctx.get("intent") if ctx is not None else None
    if intent is not None:
        start = getattr(intent, "date_start", None)
        end = getattr(intent, "date_end", None)
        if start and end:
            return start, end
    data_range = ctx.get("data_range") if ctx is not None else None
    if data_range:
        return data_range.get("start", "2024-11-01"), data_range.get("end", "2026-10-31")
    return "2024-11-01", "2026-10-31"


def _where(alias: str, start: str, end: str) -> str:
    prefix = f"{alias}." if alias else ""
    return f" AND {prefix}order_date >= '{start}' AND {prefix}order_date <= '{end}'"


@plugin(
    "warehouse_sql",
    "数仓 SQL 读取",
    "source",
    "从只读数仓读取标准数据集，支持预设数据集或自定义只读 SQL。",
    params=[
        ParamSpec("preset", "数据集", "enum", default="monthly", options=list(PRESETS.keys()),
                  description="标准数据集：月度/日粒度/品类/大区/渠道/人群/商品"),
        ParamSpec("sql", "自定义 SQL", "code", default="", description="可选，覆盖预设；仅允许单条只读 SELECT"),
        ParamSpec("start", "开始日期", "string", default="", description="YYYY-MM-DD，留空使用分析窗口"),
        ParamSpec("end", "结束日期", "string", default="", description="YYYY-MM-DD，留空使用分析窗口"),
        ParamSpec("limit", "行数上限", "integer", default=50000, min=1, max=200000),
    ],
    tags=["read", "sql", "warehouse"],
    output="table",
    category="source",
)
def warehouse_sql(node, inputs, ctx):
    started = time.perf_counter()
    start = str(node.params.get("start") or "").strip()
    end = str(node.params.get("end") or "").strip()
    if not start or not end:
        default_start, default_end = _bounds(ctx)
        start = start or default_start
        end = end or default_end
    preset_name = str(node.params.get("preset") or "monthly")
    sql = str(node.params.get("sql") or "").strip()
    preset = PRESETS.get(preset_name)
    if sql:
        from tools import sql_guard

        try:
            sql = sql_guard.validate(sql, max_rows=int(node.params.get("limit") or 5000))
        except sql_guard.SQLRejected as exc:
            return PluginOutput(error=f"SQL 校验失败：{exc}")
        label = "自定义 SQL"
    elif preset:
        sql = preset["sql"].format(
            where=_where("", start, end),
            where_f=_where("f", start, end),
        )
        label = preset["label"]
    else:
        return PluginOutput(error=f"未知数据集：{preset_name}")

    result = warehouse.query(sql, (), max_rows=int(node.params.get("limit") or 50000))
    frame = pd.DataFrame(result["rows"])
    elapsed = (time.perf_counter() - started) * 1000
    return PluginOutput(
        frame=frame,
        metrics={
            "source": "warehouse",
            "engine": "SQLite 只读镜像",
            "preset": preset_name,
            "label": label,
            "date_start": start,
            "date_end": end,
            "rows": int(len(frame)),
            "columns": list(frame.columns)[:24],
            "elapsed_ms": round(elapsed, 1),
            "sql": sql,
            "truncated": bool(result.get("truncated")),
        },
        note=f"{label} · {len(frame)} 行 · {start} → {end}",
    )


@plugin(
    "csv_source",
    "CSV 文件读取",
    "source",
    "读取 data/ 目录下的 CSV 文件作为流水线输入。",
    params=[
        ParamSpec("path", "文件路径", "string", required=True, description="相对 data/ 的路径，如 uploads/orders.csv"),
        ParamSpec("encoding", "编码", "enum", default="utf-8", options=["utf-8", "utf-8-sig", "gbk"]),
        ParamSpec("limit", "行数上限", "integer", default=50000, min=1, max=200000),
    ],
    tags=["read", "file", "csv"],
    output="table",
    category="source",
)
def csv_source(node, inputs, ctx):
    started = time.perf_counter()
    raw = str(node.params.get("path") or "").strip()
    if not raw:
        return PluginOutput(error="缺少文件路径")
    root = DATA_DIR.resolve()
    path = (root / raw).resolve()
    if root not in path.parents and path != root:
        return PluginOutput(error="路径越界：只允许读取 data/ 目录")
    if not path.is_file():
        return PluginOutput(error=f"文件不存在：{raw}")
    try:
        frame = pd.read_csv(
            path,
            encoding=str(node.params.get("encoding") or "utf-8"),
            nrows=int(node.params.get("limit") or 50000),
        )
    except Exception as exc:  # pragma: no cover - defensive
        return PluginOutput(error=f"CSV 解析失败：{exc}")
    elapsed = (time.perf_counter() - started) * 1000
    return PluginOutput(
        frame=frame,
        metrics={
            "source": "csv",
            "path": raw,
            "rows": int(len(frame)),
            "columns": list(frame.columns)[:24],
            "elapsed_ms": round(elapsed, 1),
        },
        note=f"CSV · {len(frame)} 行",
    )


@plugin(
    "inline_source",
    "内联数据",
    "source",
    "直接使用流水线内联的行数据，适合小样本验证与演示。",
    params=[
        ParamSpec("rows", "数据行", "json", required=True, description="对象数组，例如 [{\"x\":1,\"y\":2}]"),
    ],
    tags=["read", "inline"],
    output="table",
    category="source",
)
def inline_source(node, inputs, ctx):
    rows = node.params.get("rows")
    if isinstance(rows, str):
        try:
            rows = json.loads(rows)
        except json.JSONDecodeError:
            return PluginOutput(error="rows 不是合法 JSON")
    if not isinstance(rows, list) or not rows:
        return PluginOutput(error="rows 需要是非空数组")
    frame = pd.DataFrame(rows)
    return PluginOutput(
        frame=frame,
        metrics={"source": "inline", "rows": len(frame), "columns": list(frame.columns)[:24]},
        note=f"内联数据 · {len(frame)} 行",
    )


@plugin(
    "api_source",
    "远程 API 读取",
    "source",
    "通过 HTTP 读取远程数据接口，或使用内置 Mock 远程数据演示分页读取。",
    params=[
        ParamSpec("mode", "模式", "enum", default="mock", options=["mock", "http"],
                  description="mock 使用内置数据集模拟远程分页；http 发起真实 GET 请求"),
        ParamSpec("url", "接口地址", "string", default="", description="http 模式必填，返回对象数组或 {rows:[...]}"),
        ParamSpec("preset", "Mock 数据集", "enum", default="daily", options=list(PRESETS.keys())),
        ParamSpec("page_size", "每页行数", "integer", default=500, min=10, max=5000),
        ParamSpec("pages", "分页数", "integer", default=2, min=1, max=20),
        ParamSpec("timeout_ms", "超时(ms)", "integer", default=5000, min=200, max=30000),
    ],
    tags=["read", "http", "remote", "api"],
    output="table",
    category="source",
)
def api_source(node, inputs, ctx):
    started = time.perf_counter()
    mode = str(node.params.get("mode") or "mock")
    page_size = int(node.params.get("page_size") or 500)
    pages = int(node.params.get("pages") or 2)
    if mode == "http":
        url = str(node.params.get("url") or "").strip()
        parsed = urllib.parse.urlparse(url)
        if parsed.scheme not in {"http", "https"}:
            return PluginOutput(error="url 必须是 http(s) 地址")
        payloads: list[dict] = []
        for page in range(pages):
            separator = "&" if parsed.query else "?"
            page_url = f"{url}{separator}page={page + 1}&page_size={page_size}"
            request = urllib.request.Request(page_url, headers={"Accept": "application/json"})
            try:
                with urllib.request.urlopen(request, timeout=float(node.params.get("timeout_ms") or 5000) / 1000) as resp:
                    payloads.append(json.loads(resp.read().decode("utf-8")))
            except (urllib.error.URLError, json.JSONDecodeError, TimeoutError) as exc:
                return PluginOutput(error=f"远程读取失败：{exc}")
        rows: list = []
        for payload in payloads:
            if isinstance(payload, list):
                rows.extend(payload)
            elif isinstance(payload, dict):
                rows.extend(payload.get("rows") or payload.get("data") or [])
        frame = pd.DataFrame(rows[: page_size * pages])
        elapsed = (time.perf_counter() - started) * 1000
        return PluginOutput(
            frame=frame,
            metrics={
                "source": "http",
                "url": url,
                "pages": pages,
                "page_size": page_size,
                "rows": len(frame),
                "elapsed_ms": round(elapsed, 1),
            },
            note=f"远程 API · {pages} 页 · {len(frame)} 行",
        )

    preset_name = str(node.params.get("preset") or "daily")
    preset = PRESETS.get(preset_name)
    if not preset:
        return PluginOutput(error=f"未知 Mock 数据集：{preset_name}")
    start, end = _bounds(ctx)
    sql = preset["sql"].format(where=_where("", start, end), where_f=_where("f", start, end))
    result = warehouse.query(sql, (), max_rows=page_size * pages)
    frame = pd.DataFrame(result["rows"])
    elapsed = (time.perf_counter() - started) * 1000
    return PluginOutput(
        frame=frame,
        metrics={
            "source": "mock-remote",
            "endpoint": f"mock://retail/{preset_name}",
            "pages": pages,
            "page_size": page_size,
            "rows": len(frame),
            "elapsed_ms": round(elapsed, 1),
            "note": "Mock 远程读取：保留分页语义，数据来自本地只读镜像",
        },
        note=f"Mock 远程 · {pages} 页 · {len(frame)} 行",
    )


@plugin(
    "memory_source",
    "上下文数据复用",
    "source",
    "复用本次会话已加载的数据集，避免重复查询。",
    params=[
        ParamSpec("key", "数据集键", "enum", default="monthly",
                  options=["monthly", "daily", "category", "query_result"]),
    ],
    tags=["read", "cache"],
    output="table",
    category="source",
)
def memory_source(node, inputs, ctx):
    key = str(node.params.get("key") or "monthly")
    frame = ctx.memory.get(key) if ctx is not None else None
    if frame is None:
        query_result = ctx.get("query_result") if ctx is not None else None
        if key == "query_result" and query_result:
            frame = pd.DataFrame(query_result.get("rows") or [])
    if frame is None:
        return PluginOutput(error=f"上下文中没有数据集 {key}")
    frame = frame.copy()
    return PluginOutput(
        frame=frame,
        metrics={"source": "memory", "key": key, "rows": len(frame), "columns": list(frame.columns)[:24]},
        note=f"复用 {key} · {len(frame)} 行",
    )
