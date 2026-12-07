"""DOM audit for the adaptive plan + logs UI (development helper)."""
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
send("Page.addScriptToEvaluateOnNewDocument", {
    "source": "window.__errs=[];window.addEventListener('error',e=>window.__errs.push(String(e.message)));window.addEventListener('unhandledrejection',e=>window.__errs.push('rejection: '+String(e.reason)));"
})
send("Emulation.setDeviceMetricsOverride", {"width": 1440, "height": 1000, "deviceScaleFactor": 1, "mobile": False})
send("Page.navigate", {"url": url})
time.sleep(4)

report = {
    "errors": evaluate("JSON.stringify(window.__errs||[])"),
    "analysis_plan": evaluate("document.querySelectorAll('[data-kind=analysis_plan]').length"),
    "plan_goals": evaluate("document.querySelectorAll('[data-kind=analysis_plan] .plan-goal').length"),
    "plan_ops": evaluate("document.querySelectorAll('[data-kind=analysis_plan] .op-chip').length"),
    "plan_source": evaluate("(document.querySelector('[data-kind=analysis_plan] .plan-source')||{}).textContent"),
    "scope_range": evaluate("(document.querySelector('[data-kind=analysis_plan] .scope-range')||{}).textContent"),
    "dataset_range": evaluate("(document.querySelector('[data-kind=dataset] .dataset-range')||{}).textContent"),
    "has_24m_text": evaluate("document.querySelector('.final-content')?.innerText.includes('24 个月') || false"),
}
print(json.dumps(report, ensure_ascii=False, indent=2))

# open logs via sidebar button (may require sidebar visible on desktop; it is by CSS)
print("logs_button:", evaluate("!!document.getElementById('logsBtn')"))
evaluate("document.getElementById('logsBtn').click()")
time.sleep(1.4)
logs = {
    "modal": evaluate("!!document.querySelector('.modal')"),
    "title": evaluate("(document.querySelector('.modal h3')||{}).textContent"),
    "rows": evaluate("document.querySelectorAll('.log-row').length"),
    "stats": evaluate("(document.querySelector('.log-stats')||{}).innerText"),
    "first": evaluate("(document.querySelector('.log-row .log-msg')||{}).textContent"),
}
print(json.dumps(logs, ensure_ascii=False, indent=2))

# refresh works
evaluate("document.getElementById('logRefresh')?.click()")
time.sleep(1.2)
print("rows_after_refresh:", evaluate("document.querySelectorAll('.log-row').length"))

# close modal and check timer cleanup
evaluate("document.querySelector('.modal-close').click()")
time.sleep(0.3)
print("modal_closed:", evaluate("!document.querySelector('.modal')"))

# settings shows model source
evaluate("document.getElementById('settingsBtn').click()")
time.sleep(0.6)
print("settings_mentions_dsh:", evaluate("(document.querySelector('.modal-body')||{}).innerText.includes('deepseek-account')"))
ws.close()
