"""Periodic proactive insight scan with optional webhook push.

Example:
    python scripts/proactive_scan.py --once --question "巡检扫描 SW-01 流量异常" --sql "SELECT ..."
    python scripts/proactive_scan.py --interval 300 --webhook http://127.0.0.1:9000/hook --question "..."
"""
from __future__ import annotations

import argparse
import json
import time
import urllib.request


def scan(base: str, question: str, context: dict, webhook: str | None) -> dict:
    payload = {"question": question, "context": context}
    if webhook:
        payload["webhook"] = webhook
    req = urllib.request.Request(
        base.rstrip("/") + "/api/insight/scan",
        data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=300) as response:
        return json.loads(response.read().decode("utf-8"))


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base", default="http://127.0.0.1:8765")
    parser.add_argument("--question", default="巡检扫描当前设备 KPI 异常、极值和同环比变化，输出根因候选")
    parser.add_argument("--sql", default="SELECT ts, device_id, site, region, metric, value FROM device_kpi WHERE metric='in_bps'")
    parser.add_argument("--value-column", default="value")
    parser.add_argument("--time-column", default="ts")
    parser.add_argument("--dimension", default="device_id")
    parser.add_argument("--interval", type=int, default=300)
    parser.add_argument("--webhook", default="")
    parser.add_argument("--once", action="store_true")
    args = parser.parse_args()
    context = {
        "sql": args.sql,
        "value_column": args.value_column,
        "time_column": args.time_column,
        "dimension": args.dimension,
    }
    while True:
        started = time.time()
        try:
            result = scan(args.base, args.question, context, args.webhook or None)
            summary = result.get("summary") or {}
            print(json.dumps({"headline": summary.get("headline"), "findings": summary.get("findings"), "pushed": result.get("pushed")}, ensure_ascii=False))
        except Exception as exc:  # noqa: BLE001
            print(json.dumps({"error": str(exc)[:300]}, ensure_ascii=False))
        if args.once:
            break
        time.sleep(max(10, args.interval - (time.time() - started)))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
