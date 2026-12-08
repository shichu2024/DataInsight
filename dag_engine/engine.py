"""DagEngine：引擎的入口。应用的适配层只使用这个类。

处理流程：parse → validate → render → route → execute → output。
前四步合起来是 prepare，只做到这一步就是试运行（R10）。
"""

from __future__ import annotations

import json
import logging
import threading
import time
from pathlib import Path
from typing import Any, Callable, Iterable

from dag_engine.clients.sql_builder import build_sql
from dag_engine.config import EngineConfig
from dag_engine.dsl.parser import parse_dsl
from dag_engine.dsl.validator import RULES, validate
from dag_engine.errors import DagError, DslError, ExecutionError, ValidationError
from dag_engine.executors.local import LocalExecutor
from dag_engine.executors.qe import QeExecutor
from dag_engine.executors.spark import SparkExecutor
from dag_engine.model import NODE_TYPES, Dag
from dag_engine.operators.builtin import AGG_FUNCS
from dag_engine.render.architecture import render_architecture
from dag_engine.render.ascii import render_ascii
from dag_engine.router.router import ENGINES, RouteDecision, capable, route
from dag_engine.runtime.context import EventEmitter, Event, new_run_id

logger = logging.getLogger("dag_engine")

EXECUTORS = {"qe": QeExecutor, "local": LocalExecutor, "spark": SparkExecutor}
EXAMPLES_DIR = Path(__file__).parent / "examples"


def examples() -> list[dict]:
    """引擎自带的示例 DSL：examples 目录下的每个 JSON 文件包含 title 和 dsl，界面上可以直接载入。"""
    return [{"name": path.stem, **json.loads(path.read_text(encoding="utf-8"))} for path in sorted(EXAMPLES_DIR.glob("*.json"))]


def statuses_of(events: Iterable[Event | dict]) -> dict[str, str]:
    """从事件得出每个节点目前的状态，用来在 DAG 图上标出进度。没有事件的节点不在结果中，按未开始处理。"""
    status: dict[str, str] = {}
    for event in events:
        kind = event["type"] if isinstance(event, dict) else event.type
        node_id = event["node_id"] if isinstance(event, dict) else event.node_id
        current = {"node_start": "running", "node_ok": "ok", "node_error": "failed", "node_skipped": "skipped"}.get(kind)
        if node_id and current:
            status[node_id] = current
    return status


class RunHandle:
    """一次后台运行的句柄：运行编号、到目前为止的事件，以及完成后的结果。"""

    def __init__(self, run_id: str) -> None:
        self.run_id = run_id
        self.events: list[dict] = []
        self.done = False
        self.result: dict | None = None

    @property
    def status(self) -> str:
        return self.result["status"] if self.done else "running"


class DagEngine:
    """接收 DSL，完成校验、路由和执行。一个实例可以被多个线程同时使用。"""

    def __init__(self, config: EngineConfig | None = None, *, log: logging.Logger | None = None) -> None:
        self.config = config or EngineConfig()
        self._log = log or logger
        self._log.info("逻辑 DAG 引擎初始化：QE=%s，接口服务=%s，文件读取=%s，pipelinemgr=%s\n%s",
                       getattr(self.config.qe, "name", type(self.config.qe).__name__),
                       "已配置" if self.config.api else "未配置",
                       "已配置" if self.config.files else "未配置",
                       getattr(self.config.pipelines, "name", "未配置"),
                       render_architecture(self.config.graph_style))

    # ------------------------------------------------------------- 清单与校验

    def catalog(self) -> dict:
        """界面上填写 DSL 时需要参考的内容：算子、逻辑表、执行器、校验规则。"""
        return {
            "operators": [{"name": spec.name, "kind": spec.kind, "required": list(spec.required),
                           "optional": list(spec.optional), "description": spec.description}
                          for spec in self.config.registry.specs()],
            "tables": sorted(self.config.table_map),
            "engines": list(ENGINES),
            "node_types": list(NODE_TYPES),
            "rules": [{"code": rule.code, "description": rule.description} for rule in RULES],
            "agg_funcs": list(AGG_FUNCS),
            "allowed_file_dirs": list(self.config.allowed_file_dirs),
            "allowed_api_prefixes": list(self.config.allowed_api_prefixes),
            "examples": examples(),
        }

    def graph(self, dsl, *, name: str | None = None, statuses: dict[str, str] | None = None,
              engine: str | None = None) -> str:
        """按节点目前的状态画出 DAG 图。dsl 无法解析时返回一句说明，不抛出异常。"""
        try:
            return render_ascii(parse_dsl(dsl, name=name), title=name, style=self.config.graph_style,
                                statuses=statuses, engine=engine)
        except DslError as exc:
            return f"DAG 图无法绘制：{exc.message}"

    def validate(self, dsl, *, name: str | None = None) -> dict:
        """只校验和试运行，不执行。返回全部违规项、DAG 图和路由结论。"""
        dag, graph, violations, decision = self._plan(dsl, name)
        return {"ok": not violations, "violations": violations, "graph": graph,
                "route": decision.to_dict() if decision else None}

    def _plan(self, dsl, name: str | None) -> tuple[Dag | None, str | None, list[dict], RouteDecision | None]:
        try:
            dag = parse_dsl(dsl, name=name)
        except DslError as exc:
            item = exc.to_dict()
            item["rule"] = item["rule"] or "V0"
            return None, None, [item], None
        graph = render_ascii(dag, title=name, style=self.config.graph_style)
        violations = [item.to_dict() for item in validate(dag, self.config.registry, self.config.validation_options)]
        decision = None if violations else self._route(dag)
        return dag, graph, violations, decision

    def _route(self, dag: Dag) -> RouteDecision:
        candidates = capable(dag)
        large_scale, evidence = (False, ())
        if "qe" not in candidates and "local" in candidates and "spark" in candidates:
            large_scale, evidence = self._judge_scale(dag)
        decision = route(dag, large_scale=large_scale, evidence=evidence)
        self._log.info("路由：%s；%s", decision.engine, "；".join(f"{r.engine} 被排除：{r.reason}" for r in decision.rejected)
                       or "没有被排除的执行器")
        return decision

    def _judge_scale(self, dag: Dag) -> tuple[bool, list[str]]:
        """规模判定：文件的大小和查询的行数。判断时出错的节点留给执行阶段报错。"""
        evidence: list[str] = []
        for node in dag:
            try:
                if node.type == "file" and self.config.files is not None:
                    size = self.config.files.size(node.params["path"])
                    if size > self.config.large_file_bytes:
                        evidence.append(f"节点 {node.id} 的文件有 {size} 字节，超过 {self.config.large_file_bytes}")
                elif node.type == "sql" and not node.is_multi_table_sql:
                    rows = self.config.qe.estimate(self._sql(node))
                    if rows > self.config.large_sql_rows:
                        evidence.append(f"节点 {node.id} 的查询约有 {rows} 行，超过 {self.config.large_sql_rows}")
            except Exception:  # noqa: BLE001 - 规模判定失败不等于 DAG 不能执行
                continue
        return bool(evidence), evidence

    def _sql(self, node) -> str:
        warnings: list[str] = []
        return build_sql(node.params, table_map=self.config.table_map, warnings=warnings)

    # ------------------------------------------------------------- 执行

    def run(self, dsl, *, name: str | None = None, on_event: Callable[[Event], None] | None = None,
            run_id: str | None = None) -> dict:
        """执行一个 DSL。失败时不抛出异常，而是返回带有错误信息的结果。"""
        events = EventEmitter(on_event)
        timer = time.perf_counter()
        run_id = run_id or new_run_id()
        events.emit("run_start", run_id=run_id, name=name)
        result: dict[str, Any] = {"run_id": run_id, "name": name, "status": "failed", "graph": None, "route": None,
                                  "outputs": {}, "error": None}
        dag = None
        try:
            dag, graph, violations, decision = self._plan(dsl, name)
            result["graph"] = graph
            if violations:
                raise ValidationError(violations)
            result["route"] = decision.to_dict()
            events.emit("route", **decision.to_dict())
            self._log.info("运行 %s 的 DAG 图：\n%s", run_id, graph)
            executor = EXECUTORS[decision.engine](self.config)
            outputs = executor.run(dag, events, run_id)
            result["status"] = "succeeded"
            result["outputs"] = {key: output.to_dict() for key, output in outputs.items()}
        except DagError as exc:
            result["error"] = exc.to_dict()
            self._skip_rest(dag, exc, events)
        except Exception as exc:  # noqa: BLE001 - 引擎自身的错误也要作为失败结果返回，并留下日志
            self._log.exception("运行 %s 时引擎内部出错", run_id)
            result["error"] = {"code": "INTERNAL_ERROR", "message": f"{type(exc).__name__}: {exc}",
                               "subtask": None, "node_id": None, "rule": None}
        finally:
            events.emit("run_end", status=result["status"], error=result["error"],
                        elapsed_ms=int((time.perf_counter() - timer) * 1000))
            result["events"] = [event.to_dict() for event in events.events]
            result["elapsed_ms"] = int((time.perf_counter() - timer) * 1000)
        if result["error"]:
            self._log.warning("运行 %s 失败：%s", run_id, result["error"]["message"])
        return result

    @staticmethod
    def _skip_rest(dag: Dag | None, error: DagError, events: EventEmitter) -> None:
        """某个节点失败后，它后面的节点都不会执行。为这些节点产生"未执行"事件，界面据此把它们标成未执行。"""
        if dag is None or not isinstance(error, ExecutionError):
            return
        seen = False
        for node in dag:
            if seen:
                events.emit("node_skipped", subtask=node.subtask, node_id=node.id)
            seen = seen or node.id == error.node_id

    def start(self, dsl, *, name: str | None = None, run_id: str | None = None) -> RunHandle:
        """在后台线程中执行，立即返回句柄。调用方通过句柄读取事件和结果。"""
        handle = RunHandle(run_id or new_run_id())

        def worker() -> None:
            handle.result = self.run(dsl, name=name, run_id=handle.run_id, on_event=lambda event: handle.events.append(event.to_dict()))
            handle.done = True

        thread = threading.Thread(target=worker, name=f"dag-{handle.run_id}", daemon=True)
        thread.start()
        return handle


__all__ = ["DagEngine", "RunHandle", "EXECUTORS", "examples", "statuses_of"]
