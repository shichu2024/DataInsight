"""/api/dag/* 接口：把 HTTP 请求转交给逻辑 DAG 引擎（D8）。

| 方法 | 地址 | 作用 |
|---|---|---|
| GET | /api/dag/catalog | 算子、逻辑表、执行器、校验规则、示例 |
| POST | /api/dag/validate | 校验并试运行：返回违规项、DAG 图、路由结论 |
| POST | /api/dag/graph | 按节点状态画出 DAG 图 |
| POST | /api/dag/run | 执行，返回完整的结果 |
| POST | /api/dag/stream | 执行，每产生一个事件就推送一行，附带此时的 DAG 图 |
| GET | /api/dag/runs | 最近的运行 |
| GET | /api/dag/runs/{run_id} | 一次运行的结果 |
| GET | /api/dag/runs/{run_id}/outputs/{name} | 下载一项输出 |
| POST | /api/dag/plan | 把一句话的问题规划成 DSL，并校验 |
| POST | /api/dag/plan/run | 规划并执行，返回总结 |
| POST | /api/dag/inputs | 把查询结果保存成文件，供 file 节点读取 |
"""

from __future__ import annotations

import json
import re
import time
import urllib.parse
import urllib.request
from typing import Any

from agent.insight_planner import plan_insight
from agent.insight_summarizer import summarize as summarize_insight
from dag_engine.engine import statuses_of
from dag_engine.errors import DagError
from server import dag_service
from server.logging_setup import get_logger

log = get_logger("dag.api")

MAX_DELAY_MS = 2000


def _match(pattern: str, path: str) -> dict[str, str] | None:
    """地址中的 {name} 匹配一段由字母、数字、下划线、短横线组成的内容。"""
    parts, wanted = path.strip("/").split("/"), pattern.strip("/").split("/")
    if len(parts) != len(wanted):
        return None
    values: dict[str, str] = {}
    for part, token in zip(parts, wanted):
        if token.startswith("{"):
            if not re.fullmatch(r"[\w-]+", part):
                return None
            values[token[1:-1]] = part
        elif part != token:
            return None
    return values


def dispatch(handler, method: str, path: str, query: dict) -> bool:
    """处理 /api/dag/ 下的请求。地址不属于这个前缀时返回 False。"""
    if not path.startswith("/api/dag/"):
        return False
    for (wanted_method, pattern), action in ROUTES.items():
        params = _match(pattern, path) if method == wanted_method else None
        if params is not None:
            action(handler, params, query)
            return True
    handler._error("not found", 404, "NOT_FOUND")
    return True


# ------------------------------------------------------------------ 引擎

def _catalog(handler, params, query) -> None:
    handler._json(dag_service.get_engine().catalog())


def _validate(handler, params, query) -> None:
    payload = handler._read_json()
    check = dag_service.get_engine().validate(dag_service.dsl_of(payload), name=payload.get("name") or None)
    # 校验不通过时引擎不给图，这里补画一张只含结构的图，界面上仍能看到问题出在哪个节点。
    handler._json({**check, "graph": check.get("graph") or dag_service.get_engine().graph(
        dag_service.dsl_of(payload), name=payload.get("name") or None)})


def _graph(handler, params, query) -> None:
    payload = handler._read_json()
    engine = dag_service.get_engine()
    handler._json({"graph": engine.graph(dag_service.dsl_of(payload), name=payload.get("name") or None,
                                         statuses=payload.get("statuses") or None, engine=payload.get("engine") or None)})


def _run(handler, params, query) -> None:
    payload = handler._read_json()
    dsl = dag_service.dsl_of(payload)
    name = payload.get("name") or None
    result = dag_service.get_engine().run(dsl, name=name)
    record = dag_service.HISTORY.add(result, dsl)
    handler._json({**record, "events": result["events"]})


def _stream(handler, params, query) -> None:
    """执行并把事件逐行推送给客户端。delay_ms 用来放慢速度，方便在界面上看到节点状态的变化。"""
    payload = handler._read_json()
    dsl = dag_service.dsl_of(payload)
    name = payload.get("name") or None
    delay = max(0, min(int(payload.get("delay_ms") or 0), MAX_DELAY_MS)) / 1000
    engine = dag_service.get_engine()
    seen: list[dict] = []

    def send(line: dict) -> None:
        handler.wfile.write((json.dumps(line, ensure_ascii=False, default=str) + "\n").encode("utf-8"))
        handler.wfile.flush()

    handler.send_response(200)
    handler.send_header("Content-Type", "application/x-ndjson; charset=utf-8")
    handler.send_header("Cache-Control", "no-cache, no-store")
    handler.send_header("X-Accel-Buffering", "no")
    handler.send_header("Connection", "close")
    handler.end_headers()

    def on_event(event) -> None:
        seen.append(event.to_dict())
        send({**seen[-1], "graph": _graph_of(engine, dsl, name, seen)})
        if delay:
            time.sleep(delay)

    result = engine.run(dsl, name=name, on_event=on_event)
    record = dag_service.HISTORY.add(result, dsl)
    send({"type": "result", **record, "graph": _graph_of(engine, dsl, name, result["events"])})


def _graph_of(engine, dsl, name, events: list[dict]) -> str:
    route = next((event["data"] for event in events if event["type"] == "route"), {})
    return engine.graph(dsl, name=name, statuses=statuses_of(events), engine=route.get("engine"))


def _runs(handler, params, query) -> None:
    handler._json({"runs": dag_service.HISTORY.list()})


def _run_record(handler, params, query) -> None:
    record = dag_service.HISTORY.get(params["run_id"])
    if not record:
        handler._error("运行记录不存在", 404, "RUN_NOT_FOUND")
        return
    handler._json(record)


def _output(handler, params, query) -> None:
    record = dag_service.HISTORY.get(params["run_id"])
    if not record:
        handler._error("运行记录不存在", 404, "RUN_NOT_FOUND")
        return
    try:
        content, _ = dag_service.read_output(record, params["name"])
    except (LookupError, DagError) as exc:
        handler._error(str(exc), 404, "OUTPUT_NOT_FOUND")
        return
    if hasattr(content, "to_csv"):
        body = content.to_csv(index=False).encode("utf-8")
        content_type = "text/csv; charset=utf-8"
        file_name = f"{params['name']}.csv"
    else:
        body = json.dumps(content, ensure_ascii=False, indent=2, default=str).encode("utf-8")
        content_type = "application/json; charset=utf-8"
        file_name = f"{params['name']}.json"
    handler.send_response(200)
    handler.send_header("Content-Type", content_type)
    handler.send_header("Content-Disposition", f"attachment; filename*=UTF-8''{urllib.parse.quote(file_name)}")
    handler.send_header("Content-Length", str(len(body)))
    handler.send_header("Cache-Control", "no-store")
    handler.end_headers()
    handler.wfile.write(body)


# ------------------------------------------------------------------ 规划

def _plan(handler, run: bool) -> None:
    payload = handler._read_json()
    question = str(payload.get("question") or "").strip()
    if not question:
        raise ValueError("question 不能为空")
    plan = plan_insight(question, context=payload.get("context") or {})
    engine = dag_service.get_engine()
    response: dict[str, Any] = {"plan": plan.to_dict()}
    response["check"] = engine.validate(plan.dsl, name=plan.task_id)
    if run:
        result = engine.run(plan.dsl, name=plan.task_id)
        dag_service.HISTORY.add(result, plan.dsl)
        response["result"] = {key: value for key, value in result.items() if key != "events"}
        response["summary"] = summarize_insight(plan.to_dict(), result)
        response["pushed"] = _push(payload.get("webhook"), plan, result) if payload.get("webhook") else None
    handler._json(response)


def _push(webhook, plan, result) -> dict:
    """主动巡检时把总结推送到指定的地址。"""
    url = str(webhook).strip()
    if not url.startswith(("http://", "https://")):
        return {"status": "failed", "error": "webhook 必须以 http:// 或 https:// 开头"}
    summary = summarize_insight(plan.to_dict(), result)
    body = json.dumps({"task_id": plan.task_id, "summary": summary, "result": {k: v for k, v in result.items() if k != "events"}},
                      ensure_ascii=False, default=str).encode("utf-8")
    request = urllib.request.Request(url, data=body, headers={"Content-Type": "application/json"}, method="POST")
    try:
        with urllib.request.urlopen(request, timeout=5) as response:
            return {"status": response.status, "url": url}
    except OSError as exc:
        return {"status": "failed", "error": str(exc)[:200]}


def _plan_only(handler, params, query) -> None:
    _plan(handler, run=False)


def _plan_run(handler, params, query) -> None:
    _plan(handler, run=True)


def _inputs(handler, params, query) -> None:
    payload = handler._read_json()
    handler._json(dag_service.save_input(payload.get("rows"), payload.get("name")), status=201)


ROUTES = {
    ("GET", "/api/dag/catalog"): _catalog,
    ("POST", "/api/dag/validate"): _validate,
    ("POST", "/api/dag/graph"): _graph,
    ("POST", "/api/dag/run"): _run,
    ("POST", "/api/dag/stream"): _stream,
    ("GET", "/api/dag/runs"): _runs,
    ("GET", "/api/dag/runs/{run_id}"): _run_record,
    ("GET", "/api/dag/runs/{run_id}/outputs/{name}"): _output,
    ("POST", "/api/dag/plan"): _plan_only,
    ("POST", "/api/dag/plan/run"): _plan_run,
    ("POST", "/api/dag/inputs"): _inputs,
}

__all__ = ["dispatch", "ROUTES"]
