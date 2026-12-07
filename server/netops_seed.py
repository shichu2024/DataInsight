"""Deterministic NetOps demo tables for insight validation.

Creates two extra tables in the warehouse:

* ``device_kpi``  long-format 5-minute KPI samples for 6 devices
* ``alarm_events`` alarm records around a synthetic traffic anomaly

The tables are created on first use; existing data is never overwritten.
"""
from __future__ import annotations

import math
import random
import sqlite3
from datetime import datetime, timedelta

from config import WAREHOUSE_DB

DEVICES = [
    ("SW-01", "核心交换机 01", "A 区", "华东"),
    ("SW-02", "核心交换机 02", "A 区", "华东"),
    ("RT-01", "边界路由器 01", "A 区", "华东"),
    ("FW-01", "防火墙 01", "B 区", "华北"),
    ("AP-01", "无线控制器 01", "B 区", "华北"),
    ("AP-02", "无线控制器 02", "C 区", "华南"),
]
METRICS = [
    ("in_bps", 3.2e8, 0.1e8, "bps"),
    ("out_bps", 2.4e8, 0.08e8, "bps"),
    ("utilization", 42.0, 6.0, "%"),
    ("latency_ms", 8.0, 1.5, "ms"),
    ("packet_loss", 0.15, 0.05, "%"),
]
ANOMALY_START = datetime(2026, 11, 16, 10, 0)
ANOMALY_END = datetime(2026, 11, 16, 10, 30)


def _series(device_index: int, metric_index: int, metric: str, base: float, amp: float) -> float:
    value = base + amp * math.sin(device_index * 1.7 + metric_index * 0.9)
    return max(0.0, value)


def ensure_netops_demo() -> dict:
    if not WAREHOUSE_DB.exists():
        return {"created": False, "reason": "warehouse missing"}
    con = sqlite3.connect(WAREHOUSE_DB)
    try:
        con.execute(
            """
            CREATE TABLE IF NOT EXISTS device_kpi (
                ts TEXT NOT NULL,
                device_id TEXT NOT NULL,
                device_name TEXT,
                site TEXT,
                region TEXT,
                metric TEXT NOT NULL,
                value REAL NOT NULL,
                unit TEXT
            )
            """
        )
        con.execute(
            """
            CREATE TABLE IF NOT EXISTS alarm_events (
                alarm_id TEXT PRIMARY KEY,
                ts TEXT NOT NULL,
                device_id TEXT,
                severity TEXT,
                alarm_type TEXT,
                status TEXT,
                value REAL
            )
            """
        )
        con.execute("CREATE INDEX IF NOT EXISTS idx_device_kpi_ts ON device_kpi(ts)")
        con.execute("CREATE INDEX IF NOT EXISTS idx_device_kpi_device ON device_kpi(device_id, metric)")
        con.execute("CREATE INDEX IF NOT EXISTS idx_alarm_ts ON alarm_events(ts)")

        count = con.execute("SELECT COUNT(*) FROM device_kpi").fetchone()[0]
        if count:
            return {"created": False, "rows": count}

        start = datetime(2026, 11, 16, 0, 0)
        rows = []
        for step in range(288):
            ts = start + timedelta(minutes=5 * step)
            for device_index, (device_id, name, site, region) in enumerate(DEVICES):
                for metric_index, (metric, base, amp, unit) in enumerate(METRICS):
                    value = _series(device_index, metric_index, metric, base, amp)
                    value *= 1 + 0.035 * math.sin(step / 19 + device_index)
                    if device_id == "SW-01" and ANOMALY_START <= ts <= ANOMALY_END:
                        if metric == "in_bps":
                            value *= 2.8
                        elif metric == "utilization":
                            value = min(99.0, value + 38)
                        elif metric == "latency_ms":
                            value *= 2.2
                        elif metric == "packet_loss":
                            value += 1.8
                    rows.append(
                        (
                            ts.strftime("%Y-%m-%d %H:%M:%S"),
                            device_id,
                            name,
                            site,
                            region,
                            metric,
                            round(value, 3),
                            unit,
                        )
                    )
        con.executemany(
            "INSERT INTO device_kpi (ts, device_id, device_name, site, region, metric, value, unit) VALUES (?,?,?,?,?,?,?,?)",
            rows,
        )

        random.seed(20261116)
        alarms = []
        for index in range(60):
            ts = start + timedelta(minutes=5 * random.randint(0, 287))
            device = random.choice(DEVICES)
            severity = random.choice(["critical", "major", "minor"])
            alarms.append(
                (
                    f"ALM-{index + 1:04d}",
                    ts.strftime("%Y-%m-%d %H:%M:%S"),
                    device[0],
                    severity,
                    random.choice(["link_down", "high_utilization", "packet_loss", "latency_high", "device_unreachable"]),
                    random.choice(["open", "acknowledged", "closed"]),
                    round(random.uniform(60, 99), 1),
                )
            )
        alarms.append(("ALM-SW01-01", "2026-11-16 10:05:00", "SW-01", "critical", "high_utilization", "open", 96.2))
        alarms.append(("ALM-SW01-02", "2026-11-16 10:10:00", "SW-01", "critical", "packet_loss", "open", 2.1))
        con.executemany(
            "INSERT OR REPLACE INTO alarm_events (alarm_id, ts, device_id, severity, alarm_type, status, value) VALUES (?,?,?,?,?,?,?)",
            alarms,
        )
        con.commit()
        return {"created": True, "kpi_rows": len(rows), "alarm_rows": len(alarms)}
    finally:
        con.close()


if __name__ == "__main__":
    print(ensure_netops_demo())
