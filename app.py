"""DataInsight web application.

Run:
    python app.py
    python app.py --port 8765
"""
from __future__ import annotations

import argparse
import json
import mimetypes
import os
import re
import sys
import urllib.parse
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from socketserver import ThreadingMixIn

from config import (
    APP_NAME,
    APP_VERSION,
    AGENT_RUNTIME,
    CUSTOM_PLUGINS_FILE,
    DEMO_DELAY_MS,
    HOST,
    PIPELINE_OUTPUT_DIR,
    PORT,
    REPORTS_DIR,
    WEB_DIR,
    ensure_dirs,
)
from server.logging_setup import (
    get_logger,
    log_stats,
    recent_logs,
    setup_logging,
    tail_file,
)

LOG_PATH = setup_logging()

from agent import llm  # noqa: E402
from agent.context import AgentContext  # noqa: E402
from agent.dsh_config import dsh_status  # noqa: E402
from agent.insight_planner import plan_insight  # noqa: E402
from agent.insight_summarizer import summarize as summarize_insight  # noqa: E402
from agent.nlu import parse_intent, suggestions  # noqa: E402
from agent.orchestrator import run_turn  # noqa: E402
from agent.registry import catalog as skill_catalog  # noqa: E402
from agents import agent_catalog  # noqa: E402
from layered import compile as layer_compile  # noqa: E402
from layered import router as layered_router  # noqa: E402
from layered import yaml_dag  # noqa: E402
from layered.operators import OPERATOR_SCOPE  # noqa: E402
from pipeline import bootstrap as pipeline_bootstrap  # noqa: E402
from pipeline import custom as custom_plugins  # noqa: E402
from pipeline import design as design_pipeline  # noqa: E402
from pipeline import registry as pipeline_registry  # noqa: E402
from pipeline import reload_custom, run_pipeline  # noqa: E402
from pipeline.model import KIND_LABEL, Pipeline, json_safe  # noqa: E402
from server import store, warehouse  # noqa: E402
from server.knowledge import KB  # noqa: E402
from server.netops_seed import ensure_netops_demo  # noqa: E402
from server.schema import dataset_profile  # noqa: E402

log = get_logger("app")

ensure_dirs()
store.init()
store.seed_demo()
ensure_netops_demo()

MIME = {
    ".html": "text/html; charset=utf-8",
    ".css": "text/css; charset=utf-8",
    ".js": "text/javascript; charset=utf-8",
    ".json": "application/json; charset=utf-8",
    ".svg": "image/svg+xml",
    ".png": "image/png",
    ".jpg": "image/jpeg",
    ".jpeg": "image/jpeg",
    ".webp": "image/webp",
    ".ico": "image/x-icon",
    ".woff2": "font/woff2",
}


def _title_from_query(query: str) -> str:
    text = re.sub(r"\s+", " ", query).strip()
    text = re.sub(r"^(请|帮我|帮忙|麻烦|能否|可以)\s*", "", text)
    return (text[:30] + "…") if len(text) > 30 else (text or "新对话")


def _safe_report(name: str) -> Path | None:
    name = urllib.parse.unquote(name)
    if "/" in name or "\\" in name or ".." in name:
        return None
    path = (REPORTS_DIR / name).resolve()
    if REPORTS_DIR.resolve() not in path.parents or not path.exists():
        return None
    return path


def _safe_pipeline_output(name: str) -> Path | None:
    name = urllib.parse.unquote(name)
    if "/" in name or "\\" in name or ".." in name:
        return None
    path = (PIPELINE_OUTPUT_DIR / name).resolve()
    if PIPELINE_OUTPUT_DIR.resolve() not in path.parents or not path.is_file():
        return None
    return path


def _pipeline_summary() -> dict:
    catalog = pipeline_registry.catalog()
    kinds: dict[str, int] = {}
    for item in catalog:
        kinds[item["kind"]] = kinds.get(item["kind"], 0) + 1
    return {
        "plugin_count": len(catalog),
        "kinds": kinds,
        "kind_labels": KIND_LABEL,
        "custom": [item["name"] for item in catalog if item["origin"] == "custom"],
        "custom_file": str(CUSTOM_PLUGINS_FILE),
        "outputs": len(list(PIPELINE_OUTPUT_DIR.glob("*"))) if PIPELINE_OUTPUT_DIR.exists() else 0,
    }


class Handler(BaseHTTPRequestHandler):
    server_version = "DataInsight/0.1"

    def log_message(self, fmt, *args):  # keep the console readable
        if os.environ.get("DATAINSIGHT_VERBOSE"):
            super().log_message(fmt, *args)

    # ------------------------------------------------------------------ utils
    def _json(self, payload: dict, status: int = 200, extra_headers: dict | None = None):
        body = json.dumps(json_safe(payload), ensure_ascii=False, default=str, allow_nan=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        if extra_headers:
            for key, value in extra_headers.items():
                self.send_header(key, value)
        self.end_headers()
        self.wfile.write(body)
        logger = log.warning if status >= 400 else log.debug
        logger("%s %s -> %s (%s bytes)", self.command, self.path, status, len(body))

    def _error(self, message: str, status: int = 400, code: str = "BAD_REQUEST"):
        self._json({"error": {"code": code, "message": message}}, status)

    def _read_json(self) -> dict:
        length = int(self.headers.get("Content-Length") or 0)
        if length > 2_000_000:
            raise ValueError("请求体过大")
        raw = self.rfile.read(length) if length else b"{}"
        try:
            return json.loads(raw.decode("utf-8") or "{}")
        except json.JSONDecodeError as exc:
            raise ValueError(f"JSON 解析失败: {exc}") from exc

    def _static(self, path: str):
        if path in {"/", ""}:
            path = "/index.html"
        rel = urllib.parse.unquote(path.lstrip("/"))
        file_path = (WEB_DIR / rel).resolve()
        if WEB_DIR.resolve() not in file_path.parents:
            self._error("not found", 404, "NOT_FOUND")
            return
        if not file_path.is_file():
            # Single-page app fallback for /chat/...
            if "." not in Path(rel).name:
                file_path = WEB_DIR / "index.html"
            else:
                self._error("not found", 404, "NOT_FOUND")
                return
        suffix = file_path.suffix.lower()
        content_type = MIME.get(suffix) or mimetypes.guess_type(file_path.name)[0] or "application/octet-stream"
        body = file_path.read_bytes()
        self.send_response(200)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-cache" if suffix in {".html", ".js", ".css"} else "public, max-age=3600")
        self.end_headers()
        self.wfile.write(body)

    # ----------------------------------------------------------------- routes
    def do_GET(self):
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path
        try:
            if path == "/api/health":
                self._json({"ok": True, "app": APP_NAME, "version": APP_VERSION})
                return
            if path == "/api/bootstrap":
                self._json(self._bootstrap())
                return
            if path == "/api/conversations":
                self._json({"conversations": store.list_conversations()})
                return
            if path.startswith("/api/conversations/"):
                cid = path.split("/", 3)[3]
                conv = store.get_conversation(cid)
                if not conv:
                    self._error("对话不存在", 404, "NOT_FOUND")
                    return
                self._json({"conversation": conv})
                return
            if path == "/api/schema":
                self._json({"profile": warehouse.profile()})
                return
            if path == "/api/logs":
                query = urllib.parse.parse_qs(parsed.query)
                limit = int((query.get("limit") or ["200"])[0])
                level = (query.get("level") or [""])[0]
                needle = (query.get("q") or [""])[0]
                self._json(
                    {
                        "file": str(LOG_PATH),
                        "stats": log_stats(),
                        "entries": recent_logs(limit=limit, level=level, query=needle),
                        "tail": tail_file(40),
                    }
                )
                return
            if path == "/api/layers/health":
                self._json(layered_router.health())
                return
            if path == "/api/demo/device_kpi":
                rows = warehouse.query(
                    "SELECT ts, device_id, metric, value FROM device_kpi ORDER BY ts LIMIT 300",
                    (),
                    max_rows=300,
                )["rows"]
                self._json({"data": rows})
                return
            if path.startswith("/api/layers/jobs/"):
                try:
                    self._json(layered_router.job_status(path.rsplit("/", 1)[-1]))
                except layered_router.LayerError as exc:
                    self._error(str(exc), 404, "JOB_NOT_FOUND")
                return
            if path.startswith("/api/insight/jobs/"):
                try:
                    self._json(layered_router.job_status(path.rsplit("/", 1)[-1]))
                except layered_router.LayerError as exc:
                    self._error(str(exc), 404, "JOB_NOT_FOUND")
                return
            if path == "/api/insight/catalog":
                profile = dataset_profile()
                self._json(
                    {
                        "tables": profile["tables"],
                        "sources": ["sql_source", "api_source", "file_source", "result_source"],
                        "analysis_operators": OPERATOR_SCOPE["ai"],
                        "transform_operators": OPERATOR_SCOPE["sql"],
                        "max_subtasks": 5,
                        "execution_paths": ["P1", "P2", "P3"],
                    }
                )
                return
            if path == "/api/logs/download":
                body = "\n".join(tail_file(2000)).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "text/plain; charset=utf-8")
                self.send_header("Content-Disposition", 'attachment; filename="datainsight.log"')
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return
            if path == "/api/pipeline/plugins":
                self._json(
                    {
                        "plugins": pipeline_registry.catalog(),
                        "by_kind": pipeline_registry.catalog_by_kind(),
                        "kind_labels": KIND_LABEL,
                        "summary": _pipeline_summary(),
                    }
                )
                return
            if path.startswith("/api/pipeline/plugins/"):
                name = urllib.parse.unquote(path[len("/api/pipeline/plugins/") :])
                item = pipeline_registry.get(name)
                if not item:
                    self._error("插件不存在", 404, "NOT_FOUND")
                    return
                self._json({"plugin": item.spec.to_dict()})
                return
            if path == "/api/pipeline/custom":
                self._json({"plugins": custom_plugins.list_specs(), "file": str(CUSTOM_PLUGINS_FILE)})
                return
            if path.startswith("/api/pipeline/outputs/"):
                name = path[len("/api/pipeline/outputs/") :]
                file_path = _safe_pipeline_output(name)
                if not file_path:
                    self._error("结果文件不存在", 404, "NOT_FOUND")
                    return
                body = file_path.read_bytes()
                content_type = "text/csv; charset=utf-8" if file_path.suffix == ".csv" else "application/json; charset=utf-8"
                self.send_response(200)
                self.send_header("Content-Type", content_type)
                self.send_header("Content-Disposition", f"attachment; filename*=UTF-8''{urllib.parse.quote(file_path.name)}")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return
            if path.startswith("/api/reports/"):
                name = path[len("/api/reports/") :]
                file_path = _safe_report(name)
                if not file_path:
                    self._error("报告不存在", 404, "NOT_FOUND")
                    return
                body = file_path.read_bytes()
                self.send_response(200)
                self.send_header("Content-Type", "application/vnd.openxmlformats-officedocument.presentationml.presentation")
                self.send_header("Content-Disposition", f"attachment; filename*=UTF-8''{urllib.parse.quote(file_path.name)}")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return
            if path.startswith("/api/"):
                self._error("not found", 404, "NOT_FOUND")
                return
            self._static(path)
        except BrokenPipeError:
            pass
        except Exception as exc:  # pragma: no cover
            log.exception("request failed %s %s: %s", self.command, self.path, exc)
            self._error(f"服务端错误: {exc}", 500, "SERVER_ERROR")

    def do_HEAD(self):
        path = urllib.parse.urlparse(self.path).path
        if path.startswith("/api/reports/"):
            file_path = _safe_report(path[len("/api/reports/") :])
            if not file_path:
                self._error("报告不存在", 404, "NOT_FOUND")
                return
            self.send_response(200)
            self.send_header("Content-Type", "application/vnd.openxmlformats-officedocument.presentationml.presentation")
            self.send_header("Content-Length", str(file_path.stat().st_size))
            self.end_headers()
            return
        if path.startswith("/api/"):
            self._json({"ok": True})
        else:
            self._static(path)

    def do_POST(self):
        path = urllib.parse.urlparse(self.path).path
        try:
            if path == "/api/conversations":
                payload = self._read_json()
                agents = payload.get("agents") or []
                conv = store.create_conversation(agents, payload.get("title") or "新对话")
                self._json({"conversation": conv}, 201)
                return
            if path == "/api/chat":
                self._chat()
                return
            if path == "/api/layers/execute":
                payload = self._read_json()
                dag_yaml = payload.get("dag_yaml") or payload.get("logical_dag_yaml")
                if dag_yaml:
                    parsed = yaml_dag.validate(dag_yaml)
                    if parsed["issues"]:
                        self._json({"error": {"code": "DAG_YAML_INVALID", "message": "；".join(parsed["issues"]), "issues": parsed["issues"]}}, 400)
                        return
                    dag = parsed["canonical"]
                else:
                    dag = payload.get("logical_dag") or {}
                if not dag.get("nodes"):
                    raise ValueError("logical_dag/dag_yaml 不能为空")
                result = layered_router.route(
                    dag,
                    payload.get("security_context") or {},
                    payload.get("result_rows") or None,
                )
                self._json(result)
                return
            if path == "/api/insight/dag/validate":
                payload = self._read_json()
                source = payload.get("yaml") or payload.get("dag_yaml") or payload.get("document") or payload.get("path")
                if not source:
                    raise ValueError("yaml/document/path 不能为空")
                parsed = yaml_dag.validate(source)
                self._json(parsed)
                return
            if path == "/api/insight/dag/compile":
                payload = self._read_json()
                source = payload.get("yaml") or payload.get("dag_yaml") or payload.get("document") or payload.get("path")
                if not source:
                    raise ValueError("yaml/document/path 不能为空")
                parsed = yaml_dag.validate(source)
                if parsed["issues"]:
                    self._json({"ok": False, "issues": parsed["issues"], "warnings": parsed["warnings"]}, 400)
                    return
                pipeline = layer_compile.logical_to_pipeline(parsed["canonical"])
                self._json(
                    {
                        "ok": True,
                        "issues": [],
                        "warnings": parsed["warnings"],
                        "canonical": parsed["canonical"],
                        "pipeline": pipeline,
                    }
                )
                return
            if path == "/api/insight/plan":
                payload = self._read_json()
                question = str(payload.get("question") or "").strip()
                if not question:
                    raise ValueError("question 不能为空")
                plan = plan_insight(question, context=payload.get("context") or {})
                self._json(plan.to_dict())
                return
            if path == "/api/insight/run":
                payload = self._read_json()
                question = str(payload.get("question") or "").strip()
                dag_yaml = payload.get("dag_yaml") or payload.get("logical_dag_yaml")
                if not question and not payload.get("dag") and not dag_yaml:
                    raise ValueError("question 或 dag/dag_yaml 不能为空")
                plan = plan_insight(question, context=payload.get("context") or {}) if question else None
                if dag_yaml:
                    parsed = yaml_dag.validate(dag_yaml)
                    if parsed["issues"]:
                        self._json({"plan": plan.to_dict() if plan else None, "error": {"code": "DAG_YAML_INVALID", "message": "；".join(parsed["issues"]), "issues": parsed["issues"]}}, 400)
                        return
                    dag = parsed["canonical"]
                else:
                    dag = payload.get("dag") or (plan.dag if plan else {})
                if not dag.get("nodes"):
                    raise ValueError("dag 不能为空")
                if plan and not payload.get("dag") and not dag_yaml and plan.validation and any("缺少" in issue or "尚未绑定" in issue for issue in plan.validation):
                    self._json({"plan": plan.to_dict(), "error": {"code": "INSIGHT_PLAN_INVALID", "message": "；".join(plan.validation)}}, 400)
                    return
                result = layered_router.route(dag, payload.get("security_context") or {}, payload.get("result_rows") or None)
                response = dict(result)
                response["plan"] = plan.to_dict() if plan else None
                if result.get("job_id") in layered_router.JOBS and plan:
                    layered_router.JOBS[result["job_id"]]["plan"] = plan.to_dict()
                if response.get("status") in {"SUCCEEDED", "FAILED", "CANCELLED"}:
                    response["summary"] = summarize_insight(plan.to_dict() if plan else None, response)
                else:
                    response["summary"] = {
                        "headline": "任务已提交，正在异步执行；请通过 job_id 查询进度与最终总结。",
                        "findings": [],
                        "evidence": [],
                        "confidence": None,
                        "execution": {"status": response.get("status"), "path": response.get("path")},
                    }
                self._json(response)
                return
            if path == "/api/insight/results":
                payload = self._read_json()
                rows = payload.get("rows") or []
                if not isinstance(rows, list) or not rows:
                    raise ValueError("rows 不能为空")
                name = re.sub(r"[^\w.-]+", "_", str(payload.get("name") or "result"))[:60]
                if not name.endswith(".json"):
                    name += ".json"
                out_dir = Path("data") / "insight_results" / "inputs"
                out_dir.mkdir(parents=True, exist_ok=True)
                out_path = (out_dir / name).resolve()
                if out_dir.resolve() not in out_path.parents:
                    raise ValueError("非法文件名")
                out_path.write_text(json.dumps({"data": rows}, ensure_ascii=False), encoding="utf-8")
                self._json(
                    {
                        "file_path": f"insight_results/inputs/{name}",
                        "filename": name,
                        "rows": len(rows),
                        "columns": list(rows[0].keys()) if isinstance(rows[0], dict) else [],
                    }
                )
                return
            if path == "/api/insight/scan":
                payload = self._read_json()
                question = str(payload.get("question") or "").strip()
                if not question:
                    raise ValueError("question 不能为空")
                plan = plan_insight(question, context=payload.get("context") or {})
                result = layered_router.route(plan.dag, payload.get("security_context") or {}, payload.get("result_rows") or None)
                summary = summarize_insight(plan.to_dict(), result)
                pushed = None
                webhook = str(payload.get("webhook") or "").strip()
                if webhook and webhook.startswith(("http://", "https://")):
                    body = json.dumps({"task_id": plan.task_id, "summary": summary, "result": result}, ensure_ascii=False).encode("utf-8")
                    req = urllib.request.Request(webhook, data=body, headers={"Content-Type": "application/json"}, method="POST")
                    try:
                        with urllib.request.urlopen(req, timeout=5) as response:
                            pushed = {"status": response.status, "url": webhook}
                    except Exception as exc:  # noqa: BLE001
                        pushed = {"status": "failed", "error": str(exc)[:200]}
                self._json({"plan": plan.to_dict(), "result": result, "summary": summary, "pushed": pushed})
                return
            if path == "/api/pipeline/validate":
                self._pipeline_validate()
                return
            if path == "/api/pipeline/run":
                self._pipeline_run()
                return
            if path == "/api/pipeline/custom":
                self._pipeline_custom_upsert()
                return
            self._error("not found", 404, "NOT_FOUND")
        except BrokenPipeError:
            pass
        except layered_router.LayerError as exc:
            log.warning("layer execution failed %s: %s", self.path, exc)
            self._error(str(exc), 503, "LAYER_UNAVAILABLE")
        except ValueError as exc:
            log.warning("bad request %s %s: %s", self.command, self.path, exc)
            self._error(str(exc), 400, "BAD_REQUEST")
        except Exception as exc:  # pragma: no cover
            log.exception("request failed %s %s: %s", self.command, self.path, exc)
            self._error(f"服务端错误: {exc}", 500, "SERVER_ERROR")

    def do_PATCH(self):
        path = urllib.parse.urlparse(self.path).path
        try:
            match = re.fullmatch(r"/api/conversations/([\w-]+)", path)
            if not match:
                self._error("not found", 404, "NOT_FOUND")
                return
            cid = match.group(1)
            payload = self._read_json()
            if "title" in payload:
                store.rename_conversation(cid, str(payload["title"]))
            if payload.get("toggle_pin"):
                store.toggle_pin(cid)
            if payload.get("agents") is not None:
                store.set_agents(cid, payload.get("agents") or [])
            conv = store.get_conversation(cid)
            if not conv:
                self._error("对话不存在", 404, "NOT_FOUND")
                return
            self._json({"conversation": conv})
        except ValueError as exc:
            log.warning("bad request %s %s: %s", self.command, self.path, exc)
            self._error(str(exc), 400, "BAD_REQUEST")

    def do_DELETE(self):
        path = urllib.parse.urlparse(self.path).path
        if path.startswith("/api/pipeline/custom/"):
            name = urllib.parse.unquote(path[len("/api/pipeline/custom/") :])
            removed = custom_plugins.delete(name)
            if not removed:
                self._error("自定义插件不存在", 404, "NOT_FOUND")
                return
            self._json({"ok": True, "plugin": name, "remaining": [p["name"] for p in custom_plugins.list_specs()]})
            return
        match = re.fullmatch(r"/api/conversations/([\w-]+)", path)
        if not match:
            self._error("not found", 404, "NOT_FOUND")
            return
        store.delete_conversation(match.group(1))
        self._json({"ok": True})

    # --------------------------------------------------------------- pipeline
    def _pipeline_from_payload(self, payload: dict) -> tuple[Pipeline, dict]:
        spec = payload.get("pipeline")
        if spec:
            pipeline = Pipeline.from_dict(spec)
            pipeline.meta.setdefault("strategy", "imported")
            return pipeline, {"intent": payload.get("intent") or {}, "strategy": "imported"}
        question = str(payload.get("question") or "").strip()
        if not question:
            raise ValueError("需要 pipeline 或 question")
        intent = parse_intent(question)
        pipeline, meta = design_pipeline(intent, question, prefer_llm=bool(payload.get("llm", True)))
        return pipeline, {"intent": intent.to_dict(), **meta}

    def _pipeline_validate(self):
        payload = self._read_json()
        pipeline, meta = self._pipeline_from_payload(payload)
        validation = pipeline.validate(pipeline_registry.specs())
        self._json(
            {
                "ok": validation["ok"],
                "validation": validation,
                "pipeline": pipeline.to_dict(),
                "meta": meta,
                "summary": {
                    "name": pipeline.name,
                    "node_count": validation["node_count"],
                    "strategy": pipeline.meta.get("strategy", "template"),
                },
            }
        )

    def _pipeline_run(self):
        payload = self._read_json()
        pipeline, meta = self._pipeline_from_payload(payload)
        validation = pipeline.validate(pipeline_registry.specs())
        if not validation["ok"]:
            self._json(
                {"ok": False, "error": {"code": "INVALID_PIPELINE", "message": "流水线校验未通过"},
                 "validation": validation, "pipeline": pipeline.to_dict()},
                status=400,
            )
            return
        question = str(payload.get("question") or pipeline.description or "pipeline")
        ctx = AgentContext(
            query=question,
            conversation_id=f"api_pipeline_{os.urandom(4).hex()}",
            selected_agents=["insight"],
            animate=False,
            delay_ms=0,
        )
        if meta.get("intent"):
            ctx.set("intent", parse_intent(question))
        run = run_pipeline(pipeline, ctx, animate=bool(payload.get("animate", False)))
        self._json(
            {
                "ok": run["ok"],
                "run": run,
                "pipeline": pipeline.to_dict(),
                "validation": validation,
                "artifacts": ctx.artifacts,
                "meta": meta,
            }
        )

    def _pipeline_custom_upsert(self):
        payload = self._read_json()
        if not isinstance(payload, dict) or not payload.get("name"):
            raise ValueError("需要 name")
        spec = custom_plugins.save(payload)
        self._json(
            {
                "ok": True,
                "plugin": spec,
                "catalog": pipeline_registry.catalog_by_kind(),
                "summary": _pipeline_summary(),
            },
            status=201,
        )

    # ------------------------------------------------------------------- chat
    def _chat(self):
        payload = self._read_json()
        query = str(payload.get("message") or "").strip()
        if not query:
            self._error("消息不能为空", 400, "EMPTY_MESSAGE")
            return
        if len(query) > 8000:
            self._error("消息过长（上限 8000 字）", 400, "MESSAGE_TOO_LONG")
            return
        agents = payload.get("agents") or []
        if not isinstance(agents, list):
            agents = []
        animate = bool(payload.get("animate", True))
        cid = payload.get("conversation_id")
        created = False
        if cid:
            conv = store.get_conversation(cid)
            if not conv:
                self._error("对话不存在", 404, "NOT_FOUND")
                return
        else:
            conv = store.create_conversation(agents, _title_from_query(query))
            cid = conv["id"]
            created = True
        if agents:
            store.set_agents(cid, agents)
        log.info(
            "chat start conversation=%s agents=%s chars=%d new=%s",
            cid,
            ",".join(agents) or "auto",
            len(query),
            created,
        )
        history = [
            {"role": m["role"], "content": m["content"]}
            for m in (conv.get("messages") or [])
            if m["role"] in {"user", "assistant"}
        ][-12:]
        store.append_message(cid, "user", query)

        self.send_response(200)
        self.send_header("Content-Type", "application/x-ndjson; charset=utf-8")
        self.send_header("Cache-Control", "no-cache, no-store")
        self.send_header("X-Accel-Buffering", "no")
        self.send_header("Connection", "close")
        self.end_headers()

        def emit(event: dict):
            line = json.dumps(json_safe(event), ensure_ascii=False, default=str) + "\n"
            self.wfile.write(line.encode("utf-8"))
            self.wfile.flush()

        emit(
            {
                "type": "session",
                "conversation_id": cid,
                "title": conv["title"],
                "created": created,
                "animate": animate,
            }
        )

        final_event = None
        plan_event = None
        runs: dict[str, dict] = {}
        try:
            for event in _turn_events(cid, query, agents, history, animate):
                etype = event.get("type")
                agent_id = event.get("agent")
                if etype == "plan":
                    plan_event = event
                elif etype == "agent_start" and agent_id:
                    runs[agent_id] = {
                        "agent": agent_id,
                        "title": event.get("title"),
                        "description": event.get("description"),
                        "color": event.get("color"),
                        "icon": event.get("icon"),
                        "status": "running",
                        "duration_ms": None,
                        "steps": [],
                        "summary": "",
                    }
                elif etype == "agent_plan" and agent_id and agent_id in runs:
                    runs[agent_id]["steps"] = [
                        {
                            "id": step.get("id"),
                            "title": step.get("title"),
                            "detail": step.get("detail", ""),
                            "icon": step.get("icon", "dot"),
                            "status": "pending",
                            "summary": "",
                            "duration_ms": None,
                        }
                        for step in event.get("steps", [])
                    ]
                elif etype == "step_end" and agent_id in runs:
                    for step in runs[agent_id]["steps"]:
                        if step["id"] == event.get("step_id"):
                            step["status"] = event.get("status", "done")
                            step["summary"] = event.get("summary", "")
                            step["duration_ms"] = event.get("duration_ms")
                            break
                elif etype == "agent_summary" and agent_id in runs:
                    runs[agent_id]["summary"] = event.get("content", "")
                elif etype == "agent_end" and agent_id in runs:
                    runs[agent_id]["status"] = "done"
                    runs[agent_id]["duration_ms"] = event.get("duration_ms")
                if etype == "final":
                    final_event = event
                    continue
                emit(event)
        except BrokenPipeError:
            raise
        except Exception as exc:
            log.exception("chat failed conversation=%s: %s", cid, exc)
            emit({"type": "error", "message": f"运行失败: {exc}"})

        if final_event:
            title = final_event.get("title") or _title_from_query(query)
            existing = store.get_conversation(cid) or {}
            if created or existing.get("title") in {"新对话", ""}:
                store.rename_conversation(cid, title)
            payload_data = {
                "artifacts": final_event.get("artifacts") or [],
                "agents": final_event.get("agents") or [],
                "followups": final_event.get("followups") or [],
                "runtime": final_event.get("runtime") or {},
                "plan": plan_event,
                "runs": [runs[a] for a in (final_event.get("agents") or []) if a in runs],
                "duration_ms": final_event.get("duration_ms"),
            }
            assistant = store.append_message(cid, "assistant", final_event.get("content") or "", payload_data)
            emit({"type": "message", "content": final_event.get("content") or "", "message_id": assistant["id"]})
            log.info(
                "chat done conversation=%s agents=%s duration_ms=%s artifacts=%d",
                cid,
                ",".join(final_event.get("agents") or []),
                final_event.get("duration_ms"),
                len(final_event.get("artifacts") or []),
            )
            emit(
                {
                    "type": "done",
                    "conversation_id": cid,
                    "message_id": assistant["id"],
                    "title": title,
                    "duration_ms": final_event.get("duration_ms"),
                    "followups": final_event.get("followups") or [],
                }
            )
        else:
            emit({"type": "done", "conversation_id": cid, "title": store.get_conversation(cid)["title"]})

    # --------------------------------------------------------------- bootstrap
    def _bootstrap(self) -> dict:
        profile = dataset_profile()
        try:
            counts = warehouse.table_counts()
            for table in profile["tables"]:
                table["rows"] = counts.get(table["name"], table["rows"])
            profile["total_rows"] = sum(counts.values())
            profile["status"] = "已连接"
            profile["engine"] = "SQLite · 本地镜像"
            profile["size_mb"] = round(Path(warehouse.WAREHOUSE_DB).stat().st_size / 1024 / 1024, 1)
        except Exception as exc:
            profile["status"] = f"不可用: {exc}"
        return {
            "app": {"name": APP_NAME, "version": APP_VERSION, "runtime": AGENT_RUNTIME},
            "agents": agent_catalog(),
            "runtime": {**llm.status(), "delay_ms": DEMO_DELAY_MS, "spark_threshold": 120000},
            "layers": {
                "onequery_url": layered_router.ONEQUERY_URL,
                "engine_url": layered_router.ENGINE_URL,
                "small_rows": layered_router.SMALL_THRESHOLD,
                "result_rows": layered_router.RESULT_LIMIT,
            },
            "dsh": dsh_status(),
            "logs": {**log_stats(), "path": str(LOG_PATH)},
            "dataset": profile,
            "knowledge": KB.stats(),
            "pipeline": _pipeline_summary(),
            "suggestions": suggestions(),
            "stats": {
                "conversations": store.count_conversations(),
                "skills": len(skill_catalog()),
                "tables": len(profile["tables"]),
                "plugins": _pipeline_summary()["plugin_count"],
            },
            "capabilities": [
                {"id": "query", "label": "NL2SQL", "detail": "自然语言查询与可视化"},
                {"id": "insight", "label": "深度分析", "detail": "异常 / 趋势 / 动态阈值"},
                {"id": "pipeline", "label": "Pipeline 任务流", "detail": "读取 / 算子 / Python / 写出插件"},
                {"id": "report", "label": "PPT 报告", "detail": "ppt-master 原生版式"},
            ],
        }


def _turn_events(cid: str, query: str, agents: list[str], history: list[dict], animate: bool):
    """Bridge the callback-based orchestrator into a generator."""
    import queue
    import threading

    q: queue.Queue = queue.Queue()
    sentinel = object()

    def emit(event):
        q.put(event)

    def worker():
        try:
            run_turn(
                cid,
                query,
                agents,
                history,
                emit,
                animate=animate,
                delay_ms=DEMO_DELAY_MS,
            )
        except Exception as exc:
            import traceback

            traceback.print_exc()
            q.put({"type": "error", "message": f"运行失败: {exc}"})
        finally:
            q.put(sentinel)

    thread = threading.Thread(target=worker, daemon=True)
    thread.start()
    while True:
        item = q.get()
        if item is sentinel:
            break
        yield item


def main():
    global HOST, PORT
    parser = argparse.ArgumentParser(description="DataInsight — multi-agent data analysis")
    parser.add_argument("--host", default=HOST)
    parser.add_argument("--port", type=int, default=PORT)
    parser.add_argument("--no-seed", action="store_true")
    args = parser.parse_args()
    HOST, PORT = args.host, args.port
    if not args.no_seed:
        store.seed_demo()
    pipeline_report = pipeline_bootstrap()
    print(f"  → pipeline: {len(pipeline_registry.catalog())} plugins · custom {pipeline_report['loaded']}")
    route_status = llm.status()
    log.info(
        "server starting host=%s port=%s model_mode=%s provider=%s model=%s source=%s log=%s",
        HOST,
        PORT,
        route_status.get("mode"),
        route_status.get("provider"),
        route_status.get("model"),
        route_status.get("source"),
        LOG_PATH,
    )
    httpd = ThreadingHTTPServer((HOST, PORT), Handler)
    httpd.daemon_threads = True
    print(f"\n  {APP_NAME} {APP_VERSION}")
    print(f"  → http://{HOST}:{PORT}")
    print(f"  → runtime: {AGENT_RUNTIME}")
    print(f"  → model edge: {route_status.get('provider')} · {route_status.get('model')} ({route_status.get('source')})")
    print(f"  → logs: {LOG_PATH}\n")
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        print("bye")
    finally:
        httpd.server_close()


if __name__ == "__main__":
    main()
