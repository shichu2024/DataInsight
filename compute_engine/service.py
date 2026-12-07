"""Compute Engine service: execute standard pipelines on Spark local/cluster.

Run:
    python -m compute_engine.service --port 8772
"""
from __future__ import annotations

import argparse
import json
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import urlparse

from compute_engine import runner
from server.logging_setup import get_logger, setup_logging
from server.netops_seed import ensure_netops_demo

log = get_logger("compute_engine.service")
JOBS: dict[str, dict] = {}
LOCK = threading.Lock()
EXECUTOR = ThreadPoolExecutor(max_workers=2, thread_name_prefix="engine")
MAX_ROWS = 5000


def _job(job_id: str) -> dict | None:
    with LOCK:
        job = JOBS.get(job_id)
        return dict(job) if job else None


def submit(pipeline: dict) -> dict:
    job_id = "ce_" + uuid.uuid4().hex[:12]
    job = {
        "job_id": job_id,
        "status": "QUEUED",
        "backend": runner.backend_info().get("backend"),
        "spark_master": runner.backend_info().get("spark_master"),
        "created_at": time.time(),
        "pipeline_id": pipeline.get("pipeline_id"),
    }
    with LOCK:
        JOBS[job_id] = job

    def work():
        with LOCK:
            JOBS[job_id]["status"] = "RUNNING"
            JOBS[job_id]["started_at"] = time.time()
        try:
            result = runner.run_pipeline(pipeline, max_rows=MAX_ROWS)
            with LOCK:
                JOBS[job_id].update(result)
                JOBS[job_id]["status"] = "SUCCEEDED" if not result.get("errors") else "FAILED"
                JOBS[job_id]["finished_at"] = time.time()
        except Exception as exc:  # noqa: BLE001
            log.exception("pipeline job failed: %s", exc)
            with LOCK:
                JOBS[job_id].update({"status": "FAILED", "error": str(exc)[:500], "finished_at": time.time()})

    EXECUTOR.submit(work)
    return job


def execute_sync(pipeline: dict) -> dict:
    result = runner.run_pipeline(pipeline, max_rows=MAX_ROWS)
    return {"job_id": "ce_sync", "status": "SUCCEEDED", **result}


class Handler(BaseHTTPRequestHandler):
    server_version = "DataInsightEngine/0.1"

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
        if path == "/health":
            self._json({"ok": True, "service": "compute_engine", **runner.backend_info()})
            return
        if path.startswith("/v1/jobs/"):
            job = _job(path.rsplit("/", 1)[-1])
            if not job:
                self._json({"error": {"code": "JOB_NOT_FOUND", "message": "job not found"}}, 404)
                return
            self._json(job)
            return
        self._json({"error": {"code": "NOT_FOUND", "message": path}}, 404)

    def do_POST(self):
        path = urlparse(self.path).path
        try:
            body = self._body()
            if path == "/v1/pipeline/execute":
                self._json(submit(body.get("pipeline") or body))
                return
            if path == "/v1/pipeline/execute-sync":
                self._json(execute_sync(body.get("pipeline") or body))
                return
            if path.endswith("/cancel") and path.startswith("/v1/jobs/"):
                job_id = path.split("/")[-2]
                with LOCK:
                    job = JOBS.get(job_id)
                    if job and job["status"] in {"QUEUED", "RUNNING"}:
                        job["status"] = "CANCELLED"
                self._json({"job_id": job_id, "status": "CANCELLED"})
                return
            self._json({"error": {"code": "NOT_FOUND", "message": path}}, 404)
        except Exception as exc:  # noqa: BLE001
            log.exception("engine POST failed: %s", exc)
            self._json({"error": {"code": "ENGINE_ERROR", "message": str(exc)}}, 400)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8772)
    args = parser.parse_args()
    setup_logging()
    ensure_netops_demo()
    httpd = ThreadingHTTPServer((args.host, args.port), Handler)
    httpd.daemon_threads = True
    log.info("compute engine listening on http://%s:%s backend=%s", args.host, args.port, runner.backend_info())
    print(f"Compute Engine listening on http://{args.host}:{args.port} backend={runner.backend_info()['backend']}")
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        httpd.server_close()


if __name__ == "__main__":
    main()
