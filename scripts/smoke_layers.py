"""Smoke test for the layered services (OneQuery + Compute Engine + ChatBI router).

Run:
    python scripts/smoke_layers.py
"""
from __future__ import annotations

import json
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from layered import router  # noqa: E402

ONEQUERY = "http://127.0.0.1:18771"
ENGINE = "http://127.0.0.1:18772"
FAILURES = 0


def check(label: str, ok: bool, detail: str = "") -> None:
    global FAILURES
    if ok:
        print(f"  ✓ {label}")
    else:
        FAILURES += 1
        print(f"  ✗ {label} {detail}")


def post(url: str, payload: dict, timeout: float = 120) -> dict:
    req = urllib.request.Request(
        url,
        data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=timeout) as response:
        return json.loads(response.read().decode("utf-8"))


def get(url: str, timeout: float = 30) -> dict:
    with urllib.request.urlopen(url, timeout=timeout) as response:
        return json.loads(response.read().decode("utf-8"))


def wait(url: str, timeout: float = 30) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            if get(url + "/health", timeout=2).get("ok"):
                return True
        except Exception:
            time.sleep(0.5)
    return False


def dag(operator: str = "aggregate", source_plugin: str = "logical_source") -> dict:
    if source_plugin == "result_source":
        source = {
            "id": "src",
            "kind": "source",
            "plugin": "result_source",
            "version": "1.0",
            "params": {"result_id": "rs_demo", "version": 1, "columns": ["region", "revenue"]},
        }
    else:
        source = {
            "id": "src",
            "kind": "source",
            "plugin": "logical_source",
            "version": "1.0",
            "params": {
                "table": "retail_sales",
                "sql": (
                    "SELECT region, revenue, order_id FROM retail_sales "
                    "WHERE order_date >= '2026-09-01' AND order_date <= '2026-10-31' "
                    "AND status != 'cancelled'"
                ),
            },
        }
    nodes = [
        source,
        {
            "id": "op",
            "kind": "transform",
            "plugin": operator,
            "version": "1.0",
            "inputs": ["src"],
            "params": (
                {"group_by": ["region"], "metrics": [{"metric": "gmv", "as": "gmv"}]}
                if operator == "aggregate"
                else {"note": "custom out-of-scope operator"}
            ),
        },
        {
            "id": "out",
            "kind": "sink",
            "plugin": "table",
            "version": "1.0",
            "inputs": ["op"],
            "params": {"mode": "preview"},
        },
    ]
    return {"dag_version": "1.0", "nodes": nodes}


def main() -> int:
    services = [
        subprocess.Popen(
            [sys.executable, "-m", "onequery.service", "--port", "18771"],
            cwd=str(ROOT),
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        ),
        subprocess.Popen(
            [sys.executable, "-m", "compute_engine.service", "--port", "18772"],
            cwd=str(ROOT),
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        ),
    ]
    try:
        print("[services]")
        check("onequery health", wait(ONEQUERY))
        check("engine health", wait(ENGINE))
        engine_health = get(ENGINE + "/health")
        print("  engine backend:", engine_health.get("backend"), engine_health.get("spark_master"))

        print("\n[onequery]")
        d = dag()
        estimate = post(ONEQUERY + "/v1/estimate", {"logical_dag": d})
        print("  estimate:", estimate)
        check("estimate rows", estimate.get("rows", 0) > 0, str(estimate))
        result = post(ONEQUERY + "/v1/execute", {"logical_dag": d, "security_context": {"row_filter": "region != '不存在'"}})
        check("execute succeeded", result.get("status") == "SUCCEEDED", str(result.get("errors")))
        check("execute rows", result.get("row_count", 0) > 0, str(result.get("row_count")))
        check("execute regions", "region" in (result.get("columns") or []), str(result.get("columns")))
        raw = post(ONEQUERY + "/v1/query", {"sql": "SELECT COUNT(*) AS n FROM fact_orders"})
        check("raw sql", raw.get("rows", [{}])[0].get("n", 0) > 0, str(raw.get("rows")))

        print("\n[pipeline rewrite]")
        pipeline = {
            "pipeline_version": "1.0",
            "nodes": [
                {"id": "s1", "kind": "source", "type": "sql", "sql": "SELECT region, revenue FROM retail_sales"},
                {"id": "out", "kind": "sink", "sink": {"type": "table", "mode": "preview"}, "inputs": ["s1"]},
            ],
        }
        rewritten = post(ONEQUERY + "/v1/pipeline/rewrite", {"pipeline": pipeline, "security_context": {"row_filter": "region != 'x'"}})
        sql = rewritten["pipeline"]["nodes"][0]["sql"]
        check("physical table", "fact_orders" in sql, sql)
        check("row filter", "region != 'x'" in sql, sql)

        print("\n[engine]")
        engine_pipeline = {
            "pipeline_version": "1.0",
            "nodes": [
                {"id": "s1", "kind": "source", "type": "sql",
                 "sql": "SELECT region, revenue FROM fact_orders WHERE status != 'cancelled'"},
                {"id": "op", "kind": "operator", "operator": "aggregate", "inputs": ["s1"],
                 "params": {"group_by": ["region"], "metrics": [{"metric": "gmv", "as": "gmv"}]}},
                {"id": "out", "kind": "sink", "sink": {"type": "table", "mode": "preview"}, "inputs": ["op"]},
            ],
        }
        engine_job = post(ENGINE + "/v1/pipeline/execute", {"pipeline": engine_pipeline})
        job = None
        deadline = time.time() + 120
        while time.time() < deadline:
            job = get(ENGINE + "/v1/jobs/" + engine_job["job_id"])
            if job.get("status") in {"SUCCEEDED", "FAILED"}:
                break
            time.sleep(1)
        print("  engine job:", job.get("status"), job.get("backend"), job.get("spark_error", "")[:120])
        check("engine job succeeded", job.get("status") == "SUCCEEDED", str(job.get("error")))
        check("engine rows", job.get("row_count", 0) > 0, str(job.get("row_count")))

        print("\n[chatbi router]")
        router.ONEQUERY_URL = ONEQUERY
        router.ENGINE_URL = ENGINE
        router.SMALL_THRESHOLD = 20000
        p1 = router.route(dag())
        check("P1 path", p1.get("path") == "P1", str(p1.get("path")))
        check("P1 rows", p1.get("row_count", 0) > 0, str(p1.get("row_count")))

        p2_dag = dag(operator="custom_out_of_scope")
        p2 = router.route(p2_dag)
        check("P2 path", p2.get("path") == "P2", str(p2.get("path")))
        p2_status = router.job_status(p2["job_id"])
        deadline = time.time() + 120
        while time.time() < deadline and p2_status.get("status") not in {"SUCCEEDED", "FAILED"}:
            time.sleep(1)
            p2_status = router.job_status(p2["job_id"])
        check("P2 engine status", p2_status.get("status") == "SUCCEEDED", str(p2_status.get("status")))

        result_rows = {
            "rs_demo": [
                {"region": "华东", "revenue": 100.0},
                {"region": "华东", "revenue": 120.0},
                {"region": "华北", "revenue": 80.0},
            ]
        }
        p3 = router.route(dag(source_plugin="result_source"), result_rows=result_rows)
        check("P3 path", p3.get("path") == "P3", str(p3.get("path")))
        check("P3 rows", p3.get("row_count", 0) == 2, str(p3.get("row_count")))

        print(f"\n{'PASSED' if FAILURES == 0 else f'FAILED ({FAILURES})'}")
        return 0 if FAILURES == 0 else 1
    finally:
        for proc in services:
            if proc.poll() is None:
                proc.terminate()
        time.sleep(0.5)


if __name__ == "__main__":
    raise SystemExit(main())
