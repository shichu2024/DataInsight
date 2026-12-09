"""DataInsight web application.

Run:
    python app.py
    python app.py --port 8765
"""
from __future__ import annotations

import argparse
import json
import math
import mimetypes
import os
import re
import socket
import sys
import urllib.parse
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from socketserver import ThreadingMixIn

from config import (
    APP_NAME,
    APP_VERSION,
    AGENT_RUNTIME,
    DEMO_DELAY_MS,
    HOST,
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
from agent.dsh_config import dsh_status  # noqa: E402
from agent.nlu import suggestions  # noqa: E402
from agent.orchestrator import run_turn  # noqa: E402
from agent.registry import catalog as skill_catalog  # noqa: E402
from agents import agent_catalog  # noqa: E402
from server import dag_api, dag_service, qe_mock  # noqa: E402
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


def json_safe(value: Any) -> Any:
    """Convert numpy/pandas values into strict JSON values (no NaN/Infinity)."""
    if value is None or isinstance(value, (str, bool, int)):
        return value
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    if isinstance(value, dict):
        return {str(k): json_safe(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [json_safe(v) for v in value]
    try:
        import numpy as np

        if isinstance(value, np.integer):
            return int(value)
        if isinstance(value, np.floating):
            number = float(value)
            return number if math.isfinite(number) else None
        if isinstance(value, np.bool_):
            return bool(value)
        if isinstance(value, np.ndarray):
            return [json_safe(v) for v in value.tolist()]
    except Exception:  # pragma: no cover - numpy always present in practice
        pass
    try:
        import pandas as pd

        if value is pd.NA or value is pd.NaT:
            return None
        if isinstance(value, pd.Timestamp):
            return value.isoformat()
        if pd.isna(value):
            return None
    except (TypeError, ValueError):
        pass
    except Exception:  # pragma: no cover
        pass
    if hasattr(value, "isoformat"):
        try:
            return value.isoformat()
        except (TypeError, ValueError):
            return None
    return str(value)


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

    def _qe(self):
        """QE 查询接口的本地替身。请求不合法或执行失败时，按接口的约定返回 500 和 ResponseInfo。"""
        try:
            payload: Any = self._read_json()
            error = None
        except ValueError as exc:
            payload, error = None, str(exc)
        status, body = qe_mock.service().handle(payload, error=error)
        self._json(body, status)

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
            if dag_api.dispatch(self, "GET", path, urllib.parse.parse_qs(parsed.query)):
                return
            if path == "/api/demo/device_kpi":
                rows = warehouse.query(
                    "SELECT ts, device_id, metric, value FROM device_kpi ORDER BY ts LIMIT 300",
                    (),
                    max_rows=300,
                )["rows"]
                self._json({"data": rows})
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
            if path == qe_mock.URI:
                self._qe()
                return
            if dag_api.dispatch(self, "POST", path, {}):
                return
            self._error("not found", 404, "NOT_FOUND")
        except BrokenPipeError:
            pass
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
        match = re.fullmatch(r"/api/conversations/([\w-]+)", path)
        if not match:
            self._error("not found", 404, "NOT_FOUND")
            return
        store.delete_conversation(match.group(1))
        self._json({"ok": True})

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
            "dag": dag_service.summary(),
            "dsh": dsh_status(),
            "logs": {**log_stats(), "path": str(LOG_PATH)},
            "dataset": profile,
            "knowledge": KB.stats(),
            "suggestions": suggestions(),
            "stats": {
                "conversations": store.count_conversations(),
                "skills": len(skill_catalog()),
                "tables": len(profile["tables"]),
            },
            "capabilities": [
                {"id": "query", "label": "NL2SQL", "detail": "自然语言查询与可视化"},
                {"id": "insight", "label": "深度分析", "detail": "异常 / 趋势 / 动态阈值"},
                {"id": "dag", "label": "DAG 引擎", "detail": "逻辑 DAG 校验 / 路由 / 执行"},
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


def check_port(host: str, port: int) -> None:
    """端口已经被别的进程监听时直接退出。

    Windows 允许两个进程绑定同一个端口：不检查的话新旧两个进程会同时接收请求，旧进程抢到请求时，
    新加的页面和接口就像“不存在”一样。
    """
    try:
        with socket.create_connection((host or "127.0.0.1", port), timeout=0.5):
            pass
    except OSError:
        return
    print(f"\n  端口 {port} 已经被另一个进程占用（多半是之前启动后没有关闭的 DataInsight）。")
    print(f"  请先关闭那个进程再启动，或者换一个端口：python app.py --port {port + 1}\n")
    sys.exit(2)


def main():
    global HOST, PORT
    parser = argparse.ArgumentParser(description="DataInsight — multi-agent data analysis")
    parser.add_argument("--host", default=HOST)
    parser.add_argument("--port", type=int, default=PORT)
    parser.add_argument("--no-seed", action="store_true")
    args = parser.parse_args()
    HOST, PORT = args.host, args.port
    check_port("127.0.0.1" if HOST in ("", "0.0.0.0", "::") else HOST, PORT)
    if not args.no_seed:
        store.seed_demo()
    dag_service.set_port(PORT)
    dag_service.start()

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
