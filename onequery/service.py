"""OneQuery local service.

A deliberately small implementation of the OneQuery layer:

* standard SQL + AI operators over the local SQLite warehouse
* data estimation
* source SQL / pipeline rewrite with simple row filters
* P1 execution (<= 20k rows)

Run:
    python -m onequery.service --port 8771
"""
from __future__ import annotations

import argparse
import json
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import urlparse

from layered import compile as layer_compile
from layered import operators as ops
from layered import pipeline as layer_pipeline
from server import warehouse
from server.logging_setup import get_logger, setup_logging
from server.netops_seed import ensure_netops_demo

log = get_logger("onequery")
JOBS: dict[str, dict] = {}
MAX_ROWS = 20000


def estimate(dag: dict, security: dict | None = None) -> dict:
    pipeline = layer_compile.logical_to_pipeline(dag)
    pipeline = layer_compile.rewrite_pipeline(pipeline, security)
    return layer_compile.estimate_pipeline(pipeline)


def execute(dag: dict, security: dict | None = None) -> dict:
    job_id = "oq_" + uuid.uuid4().hex[:12]
    started = time.perf_counter()
    pipeline = layer_compile.logical_to_pipeline(dag)
    pipeline = layer_compile.rewrite_pipeline(pipeline, security)
    result = layer_pipeline.run_local(pipeline, max_rows=MAX_ROWS)
    job = {
        "job_id": job_id,
        "status": "SUCCEEDED" if not result.get("errors") else "FAILED",
        "mode": "onequery-local",
        "operators": layer_compile.pipeline_operators(pipeline),
        "estimate": layer_compile.estimate_pipeline(pipeline),
        "started_at": time.time(),
        "elapsed_ms": round((time.perf_counter() - started) * 1000, 1),
        **result,
    }
    JOBS[job_id] = job
    return job


def execute_sql(sql: str, security: dict | None = None) -> dict:
    dag = {
        "dag_version": "1.0",
        "nodes": [
            {"id": "src", "kind": "source", "plugin": "logical_source", "version": "1.0",
             "params": {"sql": sql}},
            {"id": "out", "kind": "sink", "plugin": "table", "version": "1.0",
             "inputs": ["src"], "params": {"mode": "preview"}},
        ],
    }
    return execute(dag, security)


class Handler(BaseHTTPRequestHandler):
    server_version = "OneQueryLocal/0.1"

    def log_message(self, fmt, *args):
        log.debug("http %s", fmt % args)

    def _json(self, payload: dict, status: int = 200):
        body = json.dumps(payload, ensure_ascii=False, default=str).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def _body(self) -> dict:
        length = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(length) if length else b"{}"
        return json.loads(raw.decode("utf-8") or "{}")

    def do_GET(self):
        path = urlparse(self.path).path
        try:
            if path == "/health":
                self._json(
                    {
                        "ok": True,
                        "service": "onequery",
                        "mode": "local",
                        "warehouse": str(warehouse.WAREHOUSE_DB),
                        "operators": {"sql": ops.OPERATOR_SCOPE["sql"], "ai": ops.OPERATOR_SCOPE["ai"]},
                        "max_rows": MAX_ROWS,
                    }
                )
                return
            if path == "/v1/operators":
                self._json(
                    {
                        "sql": ops.OPERATOR_SCOPE["sql"],
                        "ai": ops.OPERATOR_SCOPE["ai"],
                        "max_rows": MAX_ROWS,
                    }
                )
                return
            if path.startswith("/v1/jobs/"):
                job_id = path.rsplit("/", 1)[-1]
                job = JOBS.get(job_id)
                if not job:
                    self._json({"error": {"code": "JOB_NOT_FOUND", "message": "job not found"}}, 404)
                    return
                self._json(job)
                return
            self._json({"error": {"code": "NOT_FOUND", "message": path}}, 404)
        except Exception as exc:  # noqa: BLE001
            log.exception("onequery GET failed: %s", exc)
            self._json({"error": {"code": "SERVER_ERROR", "message": str(exc)}}, 500)

    def do_POST(self):
        path = urlparse(self.path).path
        try:
            body = self._body()
            if path == "/v1/estimate":
                self._json(estimate(body.get("logical_dag") or {}, body.get("security_context") or {}))
                return
            if path == "/v1/execute":
                job = execute(body.get("logical_dag") or {}, body.get("security_context") or {})
                self._json(job)
                return
            if path == "/v1/query":
                job = execute_sql(str(body.get("sql") or ""), body.get("security_context") or {})
                self._json(job)
                return
            if path == "/v1/pipeline/rewrite":
                pipeline = body.get("pipeline") or {}
                rewritten = layer_compile.rewrite_pipeline(pipeline, body.get("security_context") or {})
                self._json(
                    {
                        "pipeline": rewritten,
                        "estimate": layer_compile.estimate_pipeline(rewritten),
                        "policy": {"applied": bool(body.get("security_context"))},
                    }
                )
                return
            self._json({"error": {"code": "NOT_FOUND", "message": path}}, 404)
        except Exception as exc:  # noqa: BLE001
            log.exception("onequery POST failed: %s", exc)
            self._json({"error": {"code": "ONEQUERY_ERROR", "message": str(exc)}}, 400)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8771)
    args = parser.parse_args()
    setup_logging()
    ensure_netops_demo()
    httpd = ThreadingHTTPServer((args.host, args.port), Handler)
    httpd.daemon_threads = True
    log.info("onequery listening on http://%s:%s", args.host, args.port)
    print(f"OneQuery local listening on http://{args.host}:{args.port}")
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        httpd.server_close()


if __name__ == "__main__":
    main()
