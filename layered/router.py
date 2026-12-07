"""ChatBI execution orchestrator: P1 OneQuery / P2 Pipeline / P3 Local."""
from __future__ import annotations

import json
import os
import time
import urllib.error
import urllib.request
import uuid
from typing import Any

from config import (
    ENGINE_URL as CONFIG_ENGINE_URL,
    LAYERED_RESULT_ROWS,
    LAYERED_SMALL_ROWS,
    LAYERED_TIMEOUT,
    ONEQUERY_URL as CONFIG_ONEQUERY_URL,
)
from layered import compile as layer_compile
from layered import pipeline as layer_pipeline
from server.logging_setup import get_logger

log = get_logger("chatbi.execution")

ONEQUERY_URL = CONFIG_ONEQUERY_URL
ENGINE_URL = CONFIG_ENGINE_URL
TIMEOUT = LAYERED_TIMEOUT
SMALL_THRESHOLD = LAYERED_SMALL_ROWS
RESULT_LIMIT = LAYERED_RESULT_ROWS

JOBS: dict[str, dict] = {}


class LayerError(RuntimeError):
    pass


def _request(url: str, payload: dict | None = None, method: str = "POST", timeout: float = TIMEOUT) -> dict:
    data = json.dumps(payload or {}, ensure_ascii=False).encode("utf-8") if method == "POST" else None
    req = urllib.request.Request(url, data=data, method=method)
    req.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as response:
            return json.loads(response.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        detail = exc.read().decode("utf-8", "replace")[:400]
        raise LayerError(f"{url} HTTP {exc.code}: {detail}") from exc
    except urllib.error.URLError as exc:
        raise LayerError(f"{url} unavailable: {exc.reason}") from exc


def health() -> dict:
    result = {"onequery": None, "engine": None, "threshold": SMALL_THRESHOLD, "result_limit": RESULT_LIMIT}
    for key, url in (("onequery", ONEQUERY_URL), ("engine", ENGINE_URL)):
        try:
            result[key] = _request(f"{url}/health", method="GET", timeout=2.0)
        except Exception as exc:  # noqa: BLE001
            result[key] = {"ok": False, "error": str(exc)[:200]}
    return result


def _job_id(prefix: str) -> str:
    return prefix + uuid.uuid4().hex[:12]


def _save(job: dict) -> dict:
    JOBS[job["job_id"]] = job
    return job


def route(dag: dict, security: dict | None = None, result_rows: dict[str, Any] | None = None) -> dict:
    security = security or {}
    pipeline = layer_compile.logical_to_pipeline(dag)

    sources = [n for n in pipeline.get("nodes") or [] if n.get("kind") == "source"]
    result_sources = [n for n in sources if n.get("type") in {"rows", "result"}]
    if result_rows or (sources and len(result_sources) == len(sources)):
        # P3: existing result, local skill engine.
        job_id = _job_id("p3_")
        started = time.perf_counter()
        result = layer_pipeline.run_local(pipeline, result_sources=result_rows or {}, max_rows=RESULT_LIMIT)
        return _save(
            {
                "job_id": job_id,
                "path": "P3",
                "status": "SUCCEEDED" if not result.get("errors") else "FAILED",
                "mode": "local-skill",
                **result,
                "elapsed_ms": round((time.perf_counter() - started) * 1000, 1),
            }
        )

    try:
        estimate = _request(f"{ONEQUERY_URL}/v1/estimate", {"logical_dag": dag, "security_context": security})
    except Exception as exc:  # noqa: BLE001
        estimate = {"rows": -1, "error": str(exc)[:200], "class": "unknown"}

    operators_ok = layer_compile.operators_in_onequery_scope(pipeline)
    rows = int(estimate.get("rows") or 0)
    source_types = {str(n.get("type") or "") for n in sources}
    if source_types and source_types <= {"api", "file"} and operators_ok:
        job = _request(f"{ONEQUERY_URL}/v1/execute", {"logical_dag": dag, "security_context": security})
        job["path"] = "P1"
        job["estimate"] = estimate
        job["job_id"] = job.get("job_id") or _job_id("p1_")
        return _save(job)
    if rows > 0 and rows < SMALL_THRESHOLD and operators_ok:
        job = _request(f"{ONEQUERY_URL}/v1/execute", {"logical_dag": dag, "security_context": security})
        job["path"] = "P1"
        job["estimate"] = estimate
        job["job_id"] = job.get("job_id") or _job_id("p1_")
        return _save(job)

    # P2: rewrite source SQL/security in OneQuery, execute standard pipeline in Engine.
    rewritten = _request(
        f"{ONEQUERY_URL}/v1/pipeline/rewrite",
        {"pipeline": pipeline, "security_context": security},
    )
    engine_job = _request(f"{ENGINE_URL}/v1/pipeline/execute", {"pipeline": rewritten.get("pipeline") or pipeline})
    job_id = _job_id("p2_")
    return _save(
        {
            "job_id": job_id,
            "path": "P2",
            "status": engine_job.get("status", "QUEUED"),
            "mode": "pipeline",
            "remote_job_id": engine_job.get("job_id"),
            "pipeline": rewritten.get("pipeline") or pipeline,
            "estimate": rewritten.get("estimate") or estimate,
            "policy": rewritten.get("policy") or {},
        }
    )


def job_status(job_id: str) -> dict:
    job = JOBS.get(job_id)
    if not job:
        raise LayerError("job not found")
    remote = job.get("remote_job_id")
    if job.get("path") == "P2" and remote:
        try:
            engine_job = _request(f"{ENGINE_URL}/v1/jobs/{remote}", method="GET")
            job["remote_status"] = engine_job.get("status")
            if engine_job.get("status") in {"SUCCEEDED", "FAILED", "CANCELLED"}:
                job["status"] = engine_job["status"]
                job["rows"] = engine_job.get("rows")
                job["columns"] = engine_job.get("columns")
                job["row_count"] = engine_job.get("row_count")
                job["backend"] = engine_job.get("backend")
                job["files"] = engine_job.get("files")
                job["errors"] = engine_job.get("errors")
                job["stages"] = engine_job.get("stages")
        except Exception as exc:  # noqa: BLE001
            job["remote_error"] = str(exc)[:200]
    if job.get("status") in {"SUCCEEDED", "FAILED"} and job.get("plan") and not job.get("summary"):
        try:
            from agent.insight_summarizer import summarize

            job["summary"] = summarize(job["plan"], job)
        except Exception as exc:  # noqa: BLE001
            job["summary_error"] = str(exc)[:200]
    return job
