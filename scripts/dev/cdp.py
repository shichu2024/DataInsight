"""Tiny CDP driver for visual verification during development.

Usage:
    python scripts/cdp.py <url> "wait:2;eval:<js>;click:<sel>;shot:<path>" [out]
"""
from __future__ import annotations

import base64
import json
import re
import sys
import time
import urllib.request

import websocket

PORT = 9222


def main() -> int:
    url = sys.argv[1]
    actions = sys.argv[2] if len(sys.argv) > 2 else ""
    out = sys.argv[3] if len(sys.argv) > 3 else "data/shot.png"

    with urllib.request.urlopen(f"http://127.0.0.1:{PORT}/json/list", timeout=10) as resp:
        targets = json.load(resp)
    page = next(t for t in targets if t.get("type") == "page")
    ws = websocket.create_connection(page["webSocketDebuggerUrl"], timeout=40)
    state = {"id": 0}

    def send(method: str, params: dict | None = None):
        state["id"] += 1
        msg_id = state["id"]
        ws.send(json.dumps({"id": msg_id, "method": method, "params": params or {}}))
        while True:
            data = json.loads(ws.recv())
            if data.get("id") == msg_id:
                if "error" in data:
                    raise RuntimeError(data["error"])
                return data.get("result")

    def evaluate(expression: str):
        result = send("Runtime.evaluate", {"expression": expression, "returnByValue": True, "awaitPromise": True})
        value = result.get("result", {})
        if value.get("subtype") == "error":
            print("JS ERROR", value.get("description"))
        return value.get("value")

    def shot(path: str):
        data = send("Page.captureScreenshot", {"format": "png"})
        with open(path, "wb") as handle:
            handle.write(base64.b64decode(data["data"]))
        print("shot", path)

    send("Page.enable")
    send("Runtime.enable")
    send("Log.enable")
    send("Emulation.setDeviceMetricsOverride", {"width": 1440, "height": 1000, "deviceScaleFactor": 1, "mobile": False})
    send("Page.navigate", {"url": url})
    time.sleep(2.2)

    for action in re.split(r";(?=\s*(?:wait|click|eval|shot|viewport):)", actions):
        action = action.strip()
        if not action:
            continue
        kind, _, value = action.partition(":")
        if kind == "wait":
            time.sleep(float(value))
        elif kind == "shot":
            shot(value or out)
        elif kind == "click":
            print("click", evaluate(f"(()=>{{const e=document.querySelector({json.dumps(value)}); if(!e) return 'missing'; e.click(); return 'ok';}})()"))
            time.sleep(0.6)
        elif kind == "viewport":
            width, height = value.lower().split("x")
            send("Emulation.setDeviceMetricsOverride", {"width": int(width), "height": int(height),
                                                       "deviceScaleFactor": 1, "mobile": int(width) < 600})
            time.sleep(0.4)
        elif kind == "eval":
            print("eval", evaluate(value))
            time.sleep(0.3)

    shot(out)
    ws.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
