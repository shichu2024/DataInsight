"""DOM assertions for the pipeline UI (development verification)."""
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


send("Page.enable")
send("Runtime.enable")
send("Emulation.setDeviceMetricsOverride", {"width": 1440, "height": 1000, "deviceScaleFactor": 1, "mobile": False})
send("Page.navigate", {"url": url})
time.sleep(6)


def evaluate(expression):
    result = send("Runtime.evaluate", {"expression": expression, "returnByValue": True, "awaitPromise": True})
    return result.get("result", {}).get("value")


checks = {
    "pipeline_plan": "document.querySelectorAll('[data-kind=pipeline_plan]').length",
    "plan_nodes": "document.querySelectorAll('[data-kind=pipeline_plan] .pipe-node').length",
    "plan_kinds": "new Set(Array.from(document.querySelectorAll('[data-kind=pipeline_plan] .pipe-node')).map(e=>e.className.match(/pipe-kind-(\\w+)/)?.[1])).size",
    "pipeline_validation": "document.querySelectorAll('[data-kind=pipeline_validation]').length",
    "validation_checks": "document.querySelectorAll('[data-kind=pipeline_validation] .pipe-check').length",
    "pipeline_run": "document.querySelectorAll('[data-kind=pipeline_run]').length",
    "run_rows": "document.querySelectorAll('[data-kind=pipeline_run] .pipe-row').length",
    "run_done": "document.querySelectorAll('[data-kind=pipeline_run] .pipe-row.done').length",
    "run_stats": "document.querySelectorAll('[data-kind=pipeline_run] .pipe-stat').length",
    "python_code": "document.querySelectorAll('[data-kind=python_code]').length",
    "code_lines": "document.querySelectorAll('[data-kind=python_code] .code-body').length",
    "sink_cards": "document.querySelectorAll('[data-kind=pipeline_sink]').length",
    "sink_charts": "document.querySelectorAll('[data-kind=pipeline_sink] .chart-canvas svg').length",
    "sink_tables": "document.querySelectorAll('[data-kind=pipeline_sink] .data-table').length",
    "sink_downloads": "document.querySelectorAll('[data-kind=pipeline_sink] .sink-download').length",
    "sinks_view": "document.querySelectorAll('[data-kind=pipeline_sinks]').length",
    "sink_tabs": "document.querySelectorAll('[data-kind=pipeline_sinks] .sink-tab').length",
    "sink_panels": "document.querySelectorAll('[data-kind=pipeline_sinks] .sink-panel').length",
    "final_h3": "document.querySelectorAll('.final-content h3').length",
    "inline_artifacts": "document.querySelectorAll('.agent-run .artifacts > .artifact-card').length",
    "overflow_x": "document.documentElement.scrollWidth - document.documentElement.clientWidth",
    "chat_scroll_overflow": "document.querySelector('.chat-scroll').scrollWidth - document.querySelector('.chat-scroll').clientWidth",
}

report = {}
for name, expression in checks.items():
    try:
        report[name] = evaluate(expression)
    except Exception as exc:  # noqa: BLE001
        report[name] = f"ERR {exc}"

errors = evaluate("JSON.stringify(window.__errs||[])")
print(json.dumps({"report": report, "errors": errors}, ensure_ascii=False, indent=2))

# Interaction: toggle node params, switch sink tab, hydrate second chart.
print("toggle:", evaluate("(()=>{const b=document.querySelector('[data-pipe-toggle]'); if(!b) return 'missing'; b.click(); const row=b.closest('.pipe-row'); return row.classList.contains('open') ? 'open' : 'closed';})()"))
time.sleep(0.3)
print("tab:", evaluate("(()=>{const t=document.querySelectorAll('[data-sink-tab]')[1]; if(!t) return 'missing'; t.click(); const p=document.querySelectorAll('[data-kind=pipeline_sinks] .sink-panel')[1]; return p && p.classList.contains('active') ? 'active' : 'inactive';})()"))
time.sleep(0.5)
print("charts_after_tab:", evaluate("document.querySelectorAll('[data-kind=pipeline_sinks] .chart-canvas svg').length"))

# Mobile sanity
send("Emulation.setDeviceMetricsOverride", {"width": 390, "height": 844, "deviceScaleFactor": 1, "mobile": True})
time.sleep(0.8)
print("mobile_overflow:", evaluate("document.documentElement.scrollWidth - document.documentElement.clientWidth"))
print("mobile_plan_width:", evaluate("(()=>{const e=document.querySelector('[data-kind=pipeline_plan] .pipe-flow-wrap'); return e ? e.scrollWidth + '/' + e.clientWidth : 'missing';})()"))

ws.close()
