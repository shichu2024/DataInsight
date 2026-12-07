"""HTTP smoke test for the pipeline API.

Start the app first:
    python app.py --port 8765
then:
    python scripts/smoke_test_pipeline.py
"""
from __future__ import annotations

import json
import sys
import urllib.error
import urllib.request

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8765"
FAILURES = 0


def check(label: str, condition: bool, detail: str = "") -> None:
    global FAILURES
    if condition:
        print(f"  ✓ {label}")
    else:
        FAILURES += 1
        print(f"  ✗ {label} {detail}")


def request(method: str, path: str, payload: dict | None = None):
    data = None if payload is None else json.dumps(payload, ensure_ascii=False).encode("utf-8")
    req = urllib.request.Request(
        BASE + path,
        data=data,
        headers={"Content-Type": "application/json; charset=utf-8"},
        method=method,
    )
    try:
        with urllib.request.urlopen(req, timeout=180) as resp:
            body = resp.read()
            try:
                return resp.status, json.loads(body.decode("utf-8"))
            except json.JSONDecodeError:
                return resp.status, body
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8")
        try:
            return exc.code, json.loads(body)
        except json.JSONDecodeError:
            return exc.code, body


INLINE_PIPELINE = {
    "name": "inline_demo",
    "description": "内联数据 → 滚动平均 → Python → 表格",
    "nodes": [
        {
            "id": "src",
            "plugin": "inline_source",
            "params": {
                "rows": [
                    {"month": "2026-01", "revenue": 100},
                    {"month": "2026-02", "revenue": 140},
                    {"month": "2026-03", "revenue": 120},
                    {"month": "2026-04", "revenue": 180},
                ]
            },
            "inputs": [],
        },
        {
            "id": "ma",
            "plugin": "rolling_stats",
            "params": {"column": "revenue", "window": 2, "name": "ma2"},
            "inputs": ["src"],
        },
        {
            "id": "py",
            "plugin": "python_transform",
            "params": {
                "code": (
                    "df = df.copy()\n"
                    "total = float(df['revenue'].sum())\n"
                    "result = pd.DataFrame([{'metric': 'total', 'value': total}, {'metric': 'rows', 'value': int(len(df))}])\n"
                    "metrics = {'total': total, 'rows': int(len(df))}\n"
                ),
                "description": "汇总内联数据",
            },
            "inputs": ["ma"],
        },
        {
            "id": "sink",
            "plugin": "table_sink",
            "params": {"title": "内联结果"},
            "inputs": ["py"],
        },
    ],
}

CUSTOM_PLUGIN = {
    "name": "pct_change_demo",
    "title": "环比变化",
    "description": "计算数值字段的环比百分比，用于任务流验证。",
    "params": [{"name": "column", "label": "字段", "type": "column", "default": "revenue"}],
    "code": (
        "col = params.get('column') or 'revenue'\n"
        "df = df.copy()\n"
        "values = pd.to_numeric(df[col], errors='coerce')\n"
        "df['pct_change'] = (values.pct_change() * 100).round(2)\n"
        "result = df[['pct_change']].fillna(0)\n"
        "metrics = {'max_abs_pct': float(result['pct_change'].abs().max())}\n"
    ),
    "tags": ["custom", "change"],
}

CUSTOM_PIPELINE = {
    "name": "custom_plugin_demo",
    "nodes": [
        {
            "id": "src",
            "plugin": "inline_source",
            "params": {"rows": [{"month": "2026-01", "revenue": 100}, {"month": "2026-02", "revenue": 130},
                                {"month": "2026-03", "revenue": 110}]},
            "inputs": [],
        },
        {"id": "py", "plugin": "pct_change_demo", "params": {"column": "revenue"}, "inputs": ["src"]},
        {"id": "sink", "plugin": "json_sink", "params": {"name": "pct_demo"}, "inputs": ["py"]},
    ],
}


def main() -> int:
    print("[catalog]")
    status, payload = request("GET", "/api/pipeline/plugins")
    check("GET /api/pipeline/plugins", status == 200 and len(payload["plugins"]) >= 30, str(status))
    kinds = payload.get("by_kind", {})
    for kind in ("source", "operator", "python", "custom", "sink"):
        check(f"kind {kind} present", kind in kinds and len(kinds[kind]) > 0)

    print("\n[validate]")
    status, payload = request(
        "POST",
        "/api/pipeline/validate",
        {"question": "分析近 12 个月 GMV 的异常与趋势", "llm": False},
    )
    check("validate question", status == 200 and payload["ok"], str(status))
    check("validate returns nodes", payload["validation"]["node_count"] >= 10, str(payload["validation"]["node_count"]))

    status, payload = request("POST", "/api/pipeline/validate", {"pipeline": INLINE_PIPELINE})
    check("validate imported pipeline", status == 200 and payload["ok"], str(payload)[:200])

    bad = {"name": "bad", "nodes": [{"id": "x", "plugin": "does_not_exist", "params": {}, "inputs": []}]}
    status, payload = request("POST", "/api/pipeline/validate", {"pipeline": bad})
    check("validate detects unknown plugin", status == 200 and not payload["ok"])

    print("\n[run]")
    status, payload = request("POST", "/api/pipeline/run", {"pipeline": INLINE_PIPELINE})
    check("run inline pipeline", status == 200 and payload["ok"], str(payload)[:200])
    nodes = payload["run"]["nodes"]
    py_node = next((n for n in nodes if n["id"] == "py"), None)
    check("python node executed", bool(py_node) and py_node["status"] == "done", str(py_node))
    check("python metrics present", bool(py_node and py_node["metrics"].get("python_metrics", {}).get("total") == 540.0),
          str(py_node and py_node["metrics"]))
    check("sink artifact emitted", any(a["kind"] == "pipeline_sink" for a in payload["artifacts"]))

    status, payload = request(
        "POST",
        "/api/pipeline/run",
        {"question": "分析近 24 个月 GMV 的异常、趋势与动态阈值，输出结果", "llm": False},
    )
    check("run generated pipeline", status == 200 and payload["ok"], str(status))
    files = payload["run"]["files"]
    check("generated pipeline writes file", len(files) >= 1, str(files))
    if files:
        url = files[0]["url"]
        with urllib.request.urlopen(BASE + url, timeout=30) as resp:
            body = resp.read()
        check("file download works", resp.status == 200 and len(body) > 100, str(len(body)))

    print("\n[invalid run]")
    status, payload = request("POST", "/api/pipeline/run", {"pipeline": bad})
    check("invalid pipeline rejected with 400", status == 400, str(status))

    print("\n[custom plugin]")
    status, payload = request("POST", "/api/pipeline/custom", CUSTOM_PLUGIN)
    check("register custom plugin", status == 201 and payload["plugin"]["name"] == CUSTOM_PLUGIN["name"], str(status))
    status, payload = request("GET", "/api/pipeline/plugins")
    names = [p["name"] for p in payload["plugins"]]
    check("custom plugin in catalog", CUSTOM_PLUGIN["name"] in names)
    spec = next((p for p in payload["plugins"] if p["name"] == CUSTOM_PLUGIN["name"]), None)
    check("custom plugin exposes params", bool(spec) and spec["params"][0]["name"] == "column", str(spec))
    check("custom plugin kind", bool(spec) and spec["kind"] == "custom" and spec["origin"] == "custom")

    status, payload = request("POST", "/api/pipeline/run", {"pipeline": CUSTOM_PIPELINE})
    check("run pipeline with custom plugin", status == 200 and payload["ok"], str(payload)[:300])
    custom_node = next((n for n in payload["run"]["nodes"] if n["id"] == "py"), None)
    metrics = (custom_node or {}).get("metrics", {}).get("custom_metrics", {})
    check("custom plugin metrics", metrics.get("max_abs_pct") == 30.0, str(metrics))

    unsafe = dict(CUSTOM_PLUGIN)
    unsafe["name"] = "unsafe_demo"
    unsafe["code"] = "import os\ndf['x'] = os.listdir('.')\n"
    status, payload = request("POST", "/api/pipeline/custom", unsafe)
    check("unsafe custom plugin rejected", status == 400, str(status))

    status, payload = request("DELETE", f"/api/pipeline/custom/{CUSTOM_PLUGIN['name']}")
    check("delete custom plugin", status == 200 and payload["ok"], str(status))
    status, payload = request("GET", "/api/pipeline/plugins")
    names = [p["name"] for p in payload["plugins"]]
    check("custom plugin removed from catalog", CUSTOM_PLUGIN["name"] not in names)

    print("\n[csv roundtrip]")
    from pathlib import Path

    data_dir = Path(__file__).resolve().parents[1] / "data"
    inputs = data_dir / "pipeline_inputs"
    inputs.mkdir(parents=True, exist_ok=True)
    csv_path = inputs / "smoke_orders.csv"
    csv_path.write_text(
        "region,category,revenue\n华东,数码电子,1200\n华东,家用电器,800\n华南,数码电子,900\n华南,美妆个护,400\n",
        encoding="utf-8",
    )
    csv_pipeline = {
        "name": "csv_roundtrip",
        "nodes": [
            {"id": "src", "plugin": "csv_source", "params": {"path": "pipeline_inputs/smoke_orders.csv"}, "inputs": []},
            {
                "id": "agg",
                "plugin": "groupby_agg",
                "params": {"by": "region", "metrics": "revenue:sum:gmv"},
                "inputs": ["src"],
            },
            {"id": "sink", "plugin": "csv_sink", "params": {"name": "region_rollup"}, "inputs": ["agg"]},
        ],
    }
    status, payload = request("POST", "/api/pipeline/run", {"pipeline": csv_pipeline})
    check("csv pipeline runs", status == 200 and payload["ok"], str(payload)[:300])
    if status == 200 and payload.get("run", {}).get("files"):
        file_info = payload["run"]["files"][0]
        with urllib.request.urlopen(BASE + file_info["url"], timeout=30) as resp:
            csv_body = resp.read().decode("utf-8-sig")
        lines = [line for line in csv_body.splitlines() if line.strip()]
        check("csv sink content", len(lines) == 3 and "华东" in csv_body, csv_body[:120])
        check("csv sink sums", "2000" in csv_body, csv_body[:120])
    else:
        check("csv pipeline wrote file", False, "no files")

    print(f"\n{'PASSED' if FAILURES == 0 else f'FAILED ({FAILURES})'}")
    return 0 if FAILURES == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
