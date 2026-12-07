"""Capture browser errors for a page (development helper)."""
from __future__ import annotations

import json
import sys
import time
import urllib.request

import websocket

url = sys.argv[1]
wait_seconds = float(sys.argv[2]) if len(sys.argv) > 2 else 6.0
with urllib.request.urlopen("http://127.0.0.1:9222/json/list", timeout=10) as resp:
    targets = json.load(resp)
page = next(t for t in targets if t.get("type") == "page")
ws = websocket.create_connection(page["webSocketDebuggerUrl"], timeout=20)
msg_id = 0


def send(method, params=None):
    global msg_id
    msg_id += 1
    ws.send(json.dumps({"id": msg_id, "method": method, "params": params or {}}))
    while True:
        data = json.loads(ws.recv())
        if data.get("id") == msg_id:
            return data.get("result", {})


send("Page.enable")
send("Runtime.enable")
send("Page.addScriptToEvaluateOnNewDocument", {
    "source": """
    window.__errs = [];
    window.__logs = [];
    window.addEventListener('error', e => window.__errs.push(String(e.message) + ' @ ' + e.filename + ':' + e.lineno));
    window.addEventListener('unhandledrejection', e => window.__errs.push('rejection: ' + String(e.reason)));
    const ce = console.error, cw = console.warn;
    console.error = function(...a){ window.__logs.push(['error', a.map(String).join(' ')]); ce.apply(console, a); };
    console.warn = function(...a){ window.__logs.push(['warn', a.map(String).join(' ')]); cw.apply(console, a); };
    """,
})
send("Page.navigate", {"url": url})
time.sleep(wait_seconds)
result = send("Runtime.evaluate", {
    "expression": "JSON.stringify({errs: window.__errs||[], logs: (window.__logs||[]).slice(-20), kinds: Array.from(document.querySelectorAll('[data-kind]')).map(e=>e.dataset.kind)})",
    "returnByValue": True,
})
print(result.get("result", {}).get("value"))
ws.close()
