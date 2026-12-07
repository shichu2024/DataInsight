"""Smoke test for standard source/analysis/file-sink plugins and planning.

Run:
    python scripts/smoke_insight_sources.py
"""
from __future__ import annotations

import json
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from agent.insight_planner import plan_insight  # noqa: E402
from layered import pipeline as layer_pipeline  # noqa: E402
from server.netops_seed import ensure_netops_demo  # noqa: E402

FAILURES = 0
DEMO_CSV = ROOT / "data" / "demo" / "device_kpi_sample.csv"


def check(label: str, ok: bool, detail: str = "") -> None:
    global FAILURES
    if ok:
        print(f"  ✓ {label}")
    else:
        FAILURES += 1
        print(f"  ✗ {label} {detail}")


def make_csv() -> None:
    import sqlite3

    DEMO_CSV.parent.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(ROOT / "data" / "warehouse.db")
    rows = con.execute(
        "SELECT ts, device_id, metric, value FROM device_kpi WHERE metric='in_bps' ORDER BY ts LIMIT 500"
    ).fetchall()
    con.close()
    with DEMO_CSV.open("w", encoding="utf-8-sig", newline="") as handle:
        import csv

        writer = csv.writer(handle)
        writer.writerow(["ts", "device_id", "metric", "value"])
        writer.writerows(rows)


class ApiHandler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_GET(self):
        rows = []
        con = __import__("sqlite3").connect(ROOT / "data" / "warehouse.db")
        for ts, device, value in con.execute(
            "SELECT ts, device_id, value FROM device_kpi WHERE metric='in_bps' ORDER BY ts LIMIT 200"
        ):
            rows.append({"ts": ts, "device_id": device, "value": value})
        con.close()
        body = json.dumps({"data": rows}, ensure_ascii=False).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


def run_pipeline(source: dict, operators: list[str], value_column: str = "value", time_column: str = "ts", dimension: str = "device_id") -> dict:
    source_node = {"id": "src", "kind": "source", "type": source["type"], **source}
    if source["type"] == "sql":
        source_node["sql"] = (source.get("params") or {}).get("sql", "")
    nodes = [source_node]
    last = "src"
    for index, operator in enumerate(operators, 1):
        node_id = f"op{index}"
        params = {"value_column": value_column, "time_column": time_column, "dimension": dimension}
        if operator == "period_compare":
            params["period_days"] = 12
        if operator == "record_extremes":
            params.update({"n": 5, "mode": "top"})
        nodes.append({"id": node_id, "kind": "operator", "operator": operator, "inputs": [last], "params": params})
        last = node_id
    nodes.append(
        {"id": "out", "kind": "sink", "sink": {"type": "file"}, "inputs": [last], "params": {"task_id": "smoke", "name": "source_result", "format": "csv"}}
    )
    return layer_pipeline.run_local({"nodes": nodes}, max_rows=100)


def main() -> int:
    print("[seed]")
    print(ensure_netops_demo())
    make_csv()

    print("\n[file source]")
    result = run_pipeline(
        {"type": "file", "params": {"path": "demo/device_kpi_sample.csv"}},
        ["anomaly_detect", "trend_analyze", "drilldown"],
    )
    check("file rows", result.get("row_count", 0) > 0, str(result.get("errors")))
    check("file sink", bool(result.get("files")), str(result.get("files")))

    print("\n[api source]")
    server = ThreadingHTTPServer(("127.0.0.1", 0), ApiHandler)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        result = run_pipeline(
            {"type": "api", "params": {"url": f"http://127.0.0.1:{port}/kpi", "data_path": "data"}},
            ["anomaly_detect", "record_extremes"],
        )
        check("api rows", result.get("row_count", 0) > 0, str(result.get("errors")))
        check("api stage", "op2" in (result.get("stages") or {}), str(result.get("stages")))
    finally:
        server.shutdown()

    print("\n[sql source + proactive/correlation]")
    sql = (
        "SELECT ts, device_id, site, region, metric, value FROM device_kpi "
        "WHERE metric='in_bps' AND ts >= '2026-11-16 00:00:00' AND ts <= '2026-11-16 12:00:00'"
    )
    result = run_pipeline(
        {"type": "sql", "params": {"sql": sql}},
        ["proactive_scan", "period_compare", "factor_attribution"],
    )
    check("sql rows", result.get("row_count", 0) > 0, str(result.get("errors")))
    check("proactive stage", "op1" in (result.get("stages") or {}))

    print("\n[python plugin]")
    result = run_pipeline(
        {"type": "sql", "params": {"sql": "SELECT ts, device_id, value FROM device_kpi WHERE device_id='SW-01' LIMIT 20"}},
        [],
    )
    # Build a dedicated DAG for code execution.
    dag = {
        "nodes": [
            {"id": "src", "kind": "source", "type": "sql", "sql": "SELECT ts, device_id, value FROM device_kpi WHERE device_id='SW-01' LIMIT 20", "params": {}},
            {"id": "py", "kind": "operator", "operator": "python_plugin", "inputs": ["src"],
             "params": {"code": "result = df.assign(value_mbps=df['value']/1e6)[['ts','device_id','value_mbps']]"}},
            {"id": "out", "kind": "sink", "sink": {"type": "table"}, "inputs": ["py"], "params": {}},
        ]
    }
    result = layer_pipeline.run_local(dag, max_rows=20)
    check("python rows", result.get("row_count", 0) > 0, str(result.get("errors")))
    check("python column", "value_mbps" in (result.get("columns") or []), str(result.get("columns")))

    print("\n[planner]")
    plan = plan_insight(
        "巡检扫描 SW-01 的流量异常、极值和同环比变化，定位根因",
        context={"sql": sql, "value_column": "value", "time_column": "ts", "dimension": "device_id"},
    )
    check("<=5 subtasks", len(plan.subtasks) <= 5, str(len(plan.subtasks)))
    check("dag nodes", len(plan.dag.get("nodes") or []) >= 3)
    check("validation", not plan.validation, str(plan.validation))
    check("source inferred", plan.source["type"] == "sql")
    print("  level/path:", plan.level, plan.execution_path, [s.operator for s in plan.subtasks])

    print(f"\n{'PASSED' if FAILURES == 0 else f'FAILED ({FAILURES})'}")
    return 0 if FAILURES == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
