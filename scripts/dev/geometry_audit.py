"""Geometry and ordering audit for pipeline artifacts (development)."""
from __future__ import annotations

import json
import sys
import time
import urllib.request

import websocket

url = sys.argv[1]
with urllib.request.urlopen("http://127.0.0.1:9222/json/list", timeout=10) as resp:
    targets = json.load(resp)
page = next(t for t in targets if t.get("type") == "page")
ws = websocket.create_connection(page["webSocketDebuggerUrl"], timeout=40)
state = {"id": 0}


def send(method, params=None):
    state["id"] += 1
    msg_id = state["id"]
    ws.send(json.dumps({"id": msg_id, "method": method, "params": params or {}}))
    while True:
        data = json.loads(ws.recv())
        if data.get("id") == msg_id:
            return data.get("result", {})


def evaluate(expr):
    result = send("Runtime.evaluate", {"expression": expr, "returnByValue": True, "awaitPromise": True})
    return result.get("result", {}).get("value")


send("Page.enable")
send("Runtime.enable")
send("Emulation.setDeviceMetricsOverride", {"width": 1440, "height": 1000, "deviceScaleFactor": 1, "mobile": False})
send("Page.navigate", {"url": url})
time.sleep(5)

expr = r"""
(() => {
  const box = el => { const r = el.getBoundingClientRect(); return {w: Math.round(r.width), h: Math.round(r.height)}; };
  const zero = sel => Array.from(document.querySelectorAll(sel)).filter(e => { const r = e.getBoundingClientRect(); return r.width === 0 || r.height === 0; }).length;
  const order = Array.from(document.querySelectorAll('.agent-run .artifacts > .artifact-card')).map(e => e.dataset.kind);
  const plan = document.querySelector('[data-kind=pipeline_plan] .pipe-flow-wrap');
  const rows = Array.from(document.querySelectorAll('[data-kind=pipeline_run] .pipe-row'));
  const code = document.querySelector('[data-kind=python_code] .code-body');
  const sink = document.querySelector('[data-kind=pipeline_sink] .chart-canvas svg');
  return JSON.stringify({
    order,
    plan_flow: plan ? box(plan) : null,
    plan_scroll: plan ? [plan.scrollWidth, plan.clientWidth] : null,
    node_zero: zero('[data-kind=pipeline_plan] .pipe-node'),
    node_box: (() => { const n = document.querySelector('[data-kind=pipeline_plan] .pipe-node'); return n ? box(n) : null; })(),
    rows: rows.length,
    row_heights: rows.slice(0, 6).map(r => box(r).h),
    row_zero: zero('[data-kind=pipeline_run] .pipe-row'),
    code_box: code ? box(code) : null,
    code_scroll: code ? [code.scrollHeight, code.clientHeight] : null,
    sink_chart: sink ? box(sink) : null,
    sink_zero: zero('[data-kind=pipeline_sink]'),
    final_len: (document.querySelector('.final-content') || {}).innerText?.length || 0,
    plan_first: order.indexOf('pipeline_plan') >= 0 && order.indexOf('pipeline_plan') < order.indexOf('pipeline_run'),
    docs_scroll: [document.documentElement.scrollWidth, document.documentElement.clientWidth],
  });
})()
"""
print(evaluate(expr))
ws.close()
