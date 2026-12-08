"""智能见解与逻辑 DAG 引擎之间的三个技能：生成 DAG、校验、执行。

计划里的每个分析算子对应 DAG 中的一个节点，取数、汇总、算子、写出都由引擎完成；
后面的分析技能只读取引擎的输出并负责展示。执行过程中每有一个节点开始或结束，
就把带着最新节点状态的 DAG 图推送给界面。
"""

from __future__ import annotations

from typing import Any

from agent import insight_dag
from agent.nlu import parse_intent
from agent.registry import SkillResult, skill
from dag_engine.engine import statuses_of
from server import dag_service, warehouse

NAME = insight_dag.NAME
ENGINE_LABELS = {"local": "本地执行器", "spark": "Spark 执行器", "qe": "QE 执行器"}
NODE_EVENTS = ("node_start", "node_ok", "node_error", "node_skipped")
STATUS_TEXT = {"ok": "完成", "failed": "失败", "skipped": "未执行"}


def _dag_output(ctx, key: str) -> dict | None:
    """引擎某项输出的内容。总结型输出是一个只有一个键的对象，这里取出键对应的内容。"""
    return (ctx.get("dag_outputs") or {}).get(key)


def _nodes(dsl: dict) -> list[tuple[str, dict]]:
    """DAG 中的全部节点，按执行顺序：(所在子任务, 节点)。"""
    return [(subtask, node) for subtask, nodes in dsl.items() for node in nodes]


def _node_title(node: dict) -> str:
    fixed = {"sql": "读取订单", "sink": "写出结果"}
    return fixed.get(node["type"]) or insight_dag.OPERATOR_LABELS.get(node.get("operator", ""), node["id"])


def _stages(dsl: dict, events: list[dict]) -> list[dict]:
    """每个节点的进展：还没执行、已完成（行数和耗时）、失败或未执行。"""
    finished = {event["node_id"]: event for event in events if event["type"] == "node_ok"}
    statuses = statuses_of(events)
    stages = []
    for _, node in _nodes(dsl):
        status, done = statuses.get(node["id"]), finished.get(node["id"])
        if done:
            rows = done["data"].get("rows")
            stages.append({"name": _node_title(node), "detail": f"{rows:,} 行" if rows else "—",
                           "time": f"{done['data']['elapsed_ms']} ms"})
        else:
            stages.append({"name": _node_title(node), "detail": node["id"], "time": STATUS_TEXT.get(status, "待执行")})
    return stages


def _route_card(ctx, events: list[dict], window: dict) -> dict | None:
    """把引擎的路由结论做成界面上已有的“算力路由”卡片。"""
    route = next((event["data"] for event in events if event["type"] == "route"), None)
    if not route:
        return None
    rows = next((event["data"].get("rows") for event in events
                 if event["type"] == "node_ok" and event["node_id"] == "orders"), None)
    if rows is None:
        rows = warehouse.estimate_scan(window.get("fetch_start"), window.get("end"))["rows"]
    rejected = "；".join(f"{item['engine']} 被排除：{item['reason']}" for item in route.get("rejected") or [])
    return {
        "kind": "engine",
        "title": "执行器路由",
        "subtitle": ENGINE_LABELS.get(route["engine"], route["engine"]),
        "data": {
            "engine": route["engine"],
            "engine_label": ENGINE_LABELS.get(route["engine"], route["engine"]),
            "rows": rows,
            "bytes": rows * 312,
            "size_label": f"{rows * 312 / 1024 ** 2:.1f} MB",
            "threshold": dag_service.get_engine().config.large_sql_rows,
            "partition_count": 1,
            "executors": 1,
            "reason": rejected or "没有其他可用的执行器",
            "stages": [],
            "mode": route["engine"],
            "note": "路由结论来自 DAG 引擎：qe 不支持 python 节点；数据规模不大时留在本地执行器。",
        },
    }


def _push(ctx, artifact: dict) -> None:
    """把一张卡片的最新内容推送给界面（卡片已经显示过，界面原地更新）。"""
    ctx.event("artifact_update", artifact=artifact, agent="insight")


def _set_stages(ctx, events: list[dict], dsl: dict) -> None:
    stages = _stages(dsl, events)
    for key in ("dag_artifact", "engine_artifact"):
        artifact = ctx.state.get(key)
        if artifact:
            artifact["data"]["stages"] = stages
            _push(ctx, artifact)


@skill("dag_design", "生成逻辑 DAG", "把分析计划翻译成逻辑 DAG：取数、按天或按月汇总、各项分析算子、写出结论。", ("insight", "dag"))
def dag_design(ctx, args: dict) -> SkillResult:
    intent = ctx.get("intent") or parse_intent(ctx.analysis_query or ctx.query)
    plan = ctx.get("analysis_plan") or {}
    window = insight_dag.analysis_window(intent)
    dsl = insight_dag.build_insight_dsl(plan.get("operators") or [], window, getattr(intent, "filters", None) or {})
    ctx.set("analysis_window", window)
    ctx.set("insight_dsl", dsl)
    if not dsl:
        return SkillResult(summary="计划中没有需要执行的分析，不生成 DAG", ok=False)
    nodes = _nodes(dsl)
    operators = [node["id"] for _, node in nodes if node["type"] == "python" and node["id"] not in ("daily", "monthly")]
    artifact = {
        "kind": "dag",
        "title": "逻辑 DAG",
        "subtitle": f"{len(nodes)} 个节点 · {len(dsl)} 个子任务",
        "data": {
            "name": NAME, "graph": dag_service.get_engine().graph(dsl, name=NAME), "dsl": dsl,
            "operators": operators,
            "subtasks": list(dsl), "node_count": len(nodes), "stages": _stages(dsl, []),
            "status": "designed", "engine": None, "engine_label": "", "elapsed_ms": None, "error": None,
            "window": {"label": window["label"], "start": window["start"], "end": window["end"],
                       "lookback_days": window["lookback_days"]},
        },
    }
    ctx.artifact(artifact, "insight")
    ctx.state["dag_artifact"] = ctx.artifacts[-1]
    return SkillResult(summary=f"{len(dsl)} 个子任务、{len(nodes)} 个节点", artifacts=[artifact],
                       detail=" → ".join(dsl))


@skill("dag_validate", "校验 DAG", "按引擎的规则校验 DAG：算子与参数、引用、输出，并给出执行器的路由结论。", ("insight", "dag"))
def dag_validate(ctx, args: dict) -> SkillResult:
    dsl, artifact = ctx.get("insight_dsl") or {}, ctx.state.get("dag_artifact")
    if not dsl or not artifact:
        return SkillResult(summary="没有可校验的 DAG", ok=False)
    check = dag_service.get_engine().validate(dsl, name=NAME)
    violations = check["violations"]
    route = check["route"] or {}
    artifact["data"] = {**artifact["data"], "status": "validated" if check["ok"] else "invalid",
                        "engine": route.get("engine"), "engine_label": ENGINE_LABELS.get(route.get("engine"), ""),
                        "violations": violations}
    _push(ctx, artifact)
    if not check["ok"]:
        return SkillResult(summary=f"校验未通过：{len(violations)} 项违规", ok=False,
                           detail="；".join(f"{v['node_id'] or v['subtask'] or 'DAG'}：{v['message']}" for v in violations))
    return SkillResult(summary=f"校验通过，由{ENGINE_LABELS.get(route['engine'], route['engine'])}执行",
                       detail="；".join(f"{item['engine']} 不用：{item['reason']}" for item in route.get("rejected") or []))


@skill("dag_execute", "执行 DAG", "由引擎执行 DAG：取数、汇总、运行各项分析算子并写出结论，节点状态实时更新。", ("insight", "dag"))
def dag_execute(ctx, args: dict) -> SkillResult:
    dsl, artifact = ctx.get("insight_dsl") or {}, ctx.state.get("dag_artifact")
    if not dsl or not artifact:
        return SkillResult(summary="没有可执行的 DAG", ok=False)
    engine = dag_service.get_engine()
    events: list[dict] = []
    state: dict[str, Any] = {"engine": None}

    def on_event(event) -> None:
        events.append(event.to_dict())
        if event.type == "route":
            state["engine"] = event.data["engine"]
        if event.type == "node_ok" and event.node_id == "orders" and "engine_artifact" not in ctx.state:
            ctx.artifact(_route_card(ctx, events, ctx.get("analysis_window") or {}), "insight")
            ctx.state["engine_artifact"] = ctx.artifacts[-1]
            ctx.set("engine", ctx.artifacts[-1]["data"])
        if event.type not in NODE_EVENTS:
            return
        data = artifact["data"]
        data["graph"] = engine.graph(dsl, name=NAME, statuses=statuses_of(events), engine=state["engine"])
        data["node_statuses"] = statuses_of(events)
        data["engine"], data["engine_label"] = state["engine"], ENGINE_LABELS.get(state["engine"], "")
        data["status"] = "running"
        artifact["subtitle"] = f"{data['node_count']} 个节点 · {data['engine_label']}"
        _set_stages(ctx, events, dsl)
        ctx.pause(0.6)

    result = engine.run(dsl, name=NAME, on_event=on_event)
    record = dag_service.HISTORY.add(result, dsl)
    outputs: dict[str, Any] = {}
    for name in result["outputs"]:
        outputs[name] = dag_service.read_output(record, name)[0]
    # data 是一张表（DataFrame），其余每项是一个算子的结论对象，名称与算子相同。
    ctx.set("dag_outputs", {key: value for key, value in outputs.items() if isinstance(value, dict)})
    ctx.set("dag_run", {"run_id": result["run_id"], "status": result["status"], "elapsed_ms": result["elapsed_ms"]})

    data = artifact["data"]
    data.update(status=result["status"], node_statuses=statuses_of(events), run_id=result["run_id"],
                elapsed_ms=result["elapsed_ms"], error=result["error"], stages=_stages(dsl, events))
    data["graph"] = engine.graph(dsl, name=NAME, statuses=statuses_of(events), engine=state["engine"])
    artifact["subtitle"] = f"{data['node_count']} 个节点 · {data['engine_label']} · {_status_label(result['status'])}"
    _push(ctx, artifact)
    if "engine_artifact" in ctx.state:
        _push(ctx, ctx.state["engine_artifact"])
    if result["status"] != "succeeded":
        error = result["error"] or {}
        return SkillResult(summary=f"DAG 执行失败：{error.get('message', '未知错误')}", ok=False,
                           detail=f"子任务 {error.get('subtask')} / 节点 {error.get('node_id')}")
    table = outputs.get("data")
    return SkillResult(
        summary=f"{len(data['node_statuses'])} 个节点执行完成，耗时 {result['elapsed_ms']} ms",
        detail=f"输出 {len(outputs)} 项：{'、'.join(outputs)}" + (f"；数据表 {len(table)} 行" if table is not None else ""),
    )


def _status_label(status: str) -> str:
    return {"succeeded": "成功", "failed": "失败"}.get(status, status)
