"""/api/dag/* 接口：路由匹配、校验、运行、实时推送、运行记录、输出下载、规划、保存输入（D8）。"""

from __future__ import annotations

import json

import pytest

from server import dag_api, dag_service
from tests.conftest import FakeHandler

SALES_DSL = {
    "取数": [{"id": "sales", "type": "sql", "params": {"table": "retail_sales", "columns": ["region", "channel", "revenue", "profit"]}}],
    "分析": [{"id": "by_region", "type": "python", "operator": "groupby_agg", "inputs": [{"ref": "${sales}"}],
              "params": {"group_by": ["region"], "aggs": {"revenue": "sum"}}},
             {"id": "stats", "type": "python", "operator": "summary_stats", "inputs": [{"ref": "${by_region}"}],
              "params": {"columns": ["revenue"]}},
             {"id": "out", "type": "sink", "outputs": ["data", "chart", "text"],
              "inputs": [{"ref": "${by_region}"}, {"ref": "${stats.chart}"}, {"ref": "${stats.text}"}]}],
}
BAD_DSL = {"分析": [{"id": "out", "type": "sink"}]}


def call(handler: FakeHandler, method: str, path: str, query: dict | None = None) -> FakeHandler:
    assert dag_api.dispatch(handler, method, path, query or {}) is True
    return handler


def lines_of(handler: FakeHandler) -> list[dict]:
    return [json.loads(line) for line in handler.wfile.getvalue().decode("utf-8").splitlines() if line]


# ------------------------------------------------------------------ 路由匹配

def test_dispatch_ignores_paths_outside_the_prefix():
    handler = FakeHandler()
    assert dag_api.dispatch(handler, "GET", "/api/health", {}) is False
    assert dag_api.dispatch(handler, "POST", "/api/chat", {}) is False
    assert handler.status is None


@pytest.mark.parametrize("method, path", [
    ("GET", "/api/dag/nothing"), ("PUT", "/api/dag/run"), ("GET", "/api/dag/run"), ("POST", "/api/dag/catalog"),
    ("GET", "/api/dag/runs/a/outputs"), ("GET", "/api/dag/runs/a%20b"), ("POST", "/api/dag/validate/extra"),
])
def test_unmatched_routes_are_not_found(method, path):
    handler = call(FakeHandler(), method, path)
    assert handler.status == 404 and handler.payload["error"]["code"] == "NOT_FOUND"


# ------------------------------------------------------------------ 校验与画图

def test_catalog_lists_examples(engine):
    handler = call(FakeHandler(), "GET", "/api/dag/catalog")
    names = [item["name"] for item in handler.payload["operators"]]
    assert {"filter_sort", "groupby_agg", "missing_values", "summary_stats", "summary_stats"} <= set(names)
    assert {"anomaly_detect", "trend_analyze"} <= set(names)       # 智能见解的算子也登记在同一个注册表里
    assert len(handler.payload["examples"]) == 5 and handler.payload["examples"][0]["dsl"]
    assert handler.payload["allowed_api_prefixes"] == ["/api/demo/"]


def test_validate_accepts_json_text_and_reports_violations(engine):
    handler = call(FakeHandler({"dsl": json.dumps(SALES_DSL, ensure_ascii=False), "name": "销售"}), "POST", "/api/dag/validate")
    assert handler.status == 200 and handler.payload["ok"] is True and handler.payload["violations"] == []
    assert "DAG「销售」" in handler.payload["graph"] and handler.payload["route"]["engine"] == "local"

    handler = call(FakeHandler({"dsl": BAD_DSL}), "POST", "/api/dag/validate")
    assert handler.payload["ok"] is False and handler.payload["violations"][0]["rule"] == "V0"
    assert "DAG 图无法绘制" in handler.payload["graph"] and handler.payload["route"] is None


@pytest.mark.parametrize("payload, message", [
    ({"name": "x"}, "非空"), ({"dsl": "  "}, "不能为空"), ({"dsl": "{bad"}, "不是合法的 JSON"),
    ({"dsl": "[1, 2]"}, "非空"), ({"dsl": "{}"}, "非空"),
])
def test_validate_rejects_unusable_dsl(engine, payload, message):
    with pytest.raises(ValueError, match=message):
        call(FakeHandler(payload), "POST", "/api/dag/validate")


def test_graph_marks_node_status(engine):
    statuses = {"sales": "ok", "by_region": "running", "out": "failed"}
    handler = call(FakeHandler({"dsl": SALES_DSL, "statuses": statuses}), "POST", "/api/dag/graph")
    graph = handler.payload["graph"]
    assert "OK" in graph and ">>" in graph and "!!" in graph
    handler = call(FakeHandler({"dsl": BAD_DSL}), "POST", "/api/dag/graph")
    assert "DAG 图无法绘制" in handler.payload["graph"]


# ------------------------------------------------------------------ 运行与实时推送

def test_run_returns_the_record_with_events(engine):
    handler = call(FakeHandler({"dsl": SALES_DSL, "name": "销售"}), "POST", "/api/dag/run")
    record = handler.payload
    assert handler.status == 200 and record["status"] == "succeeded" and record["route"]["engine"] == "local"
    assert set(record["outputs"]) == {"data", "chart", "text"} and record["outputs"]["data"]["rows"] == 3
    assert [event["type"] for event in record["events"]][:2] == ["run_start", "route"]
    assert dag_service.HISTORY.get(record["run_id"])["dsl"] == SALES_DSL


def test_stream_pushes_one_line_per_event_with_a_live_graph(engine):
    handler = call(FakeHandler({"dsl": json.dumps(SALES_DSL), "name": "销售", "delay_ms": 5}), "POST", "/api/dag/stream")
    assert handler.status == 200 and handler.headers["Content-Type"].startswith("application/x-ndjson")
    assert handler.headers["Connection"] == "close"
    events = lines_of(handler)
    assert events[-1]["type"] == "result" and events[-1]["status"] == "succeeded"
    assert all("graph" in event for event in events)
    running = [event for event in events if event["type"] == "node_start"]
    assert running and all(">>" in event["graph"] for event in running)
    assert "OK" in events[-1]["graph"] and "执行器 local" in events[-1]["graph"]


def test_stream_reports_a_failing_node(engine):
    broken = {"取数": [{"id": "src", "type": "sql", "params": {"table": "fact_orders", "columns": ["region", "revenue"]}}],
              "分析": [{"id": "bad", "type": "python", "operator": "groupby_agg", "inputs": [{"ref": "${src}"}],
                        "params": {"group_by": ["region"], "aggs": {"no_such_column": "sum"}}},
                       {"id": "out", "type": "sink", "outputs": ["data"], "inputs": [{"ref": "${bad}"}]}]}
    events = lines_of(call(FakeHandler({"dsl": broken}), "POST", "/api/dag/stream"))
    result = events[-1]
    assert result["type"] == "result" and result["status"] == "failed"
    assert result["error"]["node_id"] == "bad" and "!!" in result["graph"]


def test_stream_delay_is_capped(engine):
    with pytest.raises(ValueError):
        call(FakeHandler({"dsl": SALES_DSL, "delay_ms": "abc"}), "POST", "/api/dag/stream")


# ------------------------------------------------------------------ 运行记录与输出下载

def test_run_records_and_output_download(engine):
    record = call(FakeHandler({"dsl": SALES_DSL, "name": "销售"}), "POST", "/api/dag/run").payload
    run_id = record["run_id"]

    listed = call(FakeHandler(), "GET", "/api/dag/runs").payload["runs"]
    assert listed[0]["run_id"] == run_id and listed[0]["finished_at"] and "dsl" not in listed[0]
    assert listed[0]["outputs"]["data"] == {"kind": "table", "rows": 3}
    assert call(FakeHandler(), "GET", f"/api/dag/runs/{run_id}").payload["dsl"] == SALES_DSL
    missing = call(FakeHandler(), "GET", "/api/dag/runs/nope")
    assert missing.status == 404 and missing.payload["error"]["code"] == "RUN_NOT_FOUND"

    table = call(FakeHandler(), "GET", f"/api/dag/runs/{run_id}/outputs/data")
    assert table.status == 200 and table.headers["Content-Type"].startswith("text/csv")
    assert "attachment" in table.headers["Content-Disposition"] and "data.csv" in table.headers["Content-Disposition"]
    assert table.wfile.getvalue().decode("utf-8").splitlines()[0] == "region,revenue"

    chart = call(FakeHandler(), "GET", f"/api/dag/runs/{run_id}/outputs/chart")
    assert chart.headers["Content-Type"].startswith("application/json") and json.loads(chart.wfile.getvalue())["type"] == "bar"

    missing_run = call(FakeHandler(), "GET", "/api/dag/runs/nope/outputs/data")
    assert missing_run.payload["error"]["code"] == "RUN_NOT_FOUND"
    missing_output = call(FakeHandler(), "GET", f"/api/dag/runs/{run_id}/outputs/nope")
    assert missing_output.status == 404 and missing_output.payload["error"]["code"] == "OUTPUT_NOT_FOUND"


# ------------------------------------------------------------------ 规划

def test_plan_returns_the_dsl_and_its_check(engine):
    handler = call(FakeHandler({"question": "按地区统计销售额并找出最高的地区"}), "POST", "/api/dag/plan")
    plan, check = handler.payload["plan"], handler.payload["check"]
    assert plan["steps"] and set(plan["dsl"]) == {"取数", "分析"} and "result" not in handler.payload
    assert check["ok"] is True and check["route"]["engine"] == "local"


def test_plan_rejects_an_empty_question(engine):
    with pytest.raises(ValueError, match="question"):
        call(FakeHandler({"question": "   "}), "POST", "/api/dag/plan")


def test_plan_run_executes_and_summarizes(engine):
    handler = call(FakeHandler({"question": "按地区统计销售额并找出最高的地区", "webhook": "ftp://example.com/hook"}), "POST", "/api/dag/plan/run")
    assert handler.status == 200
    assert handler.payload["result"]["status"] == "succeeded" and "events" not in handler.payload["result"]
    summary = handler.payload["summary"]
    assert summary["execution"]["run_id"] == handler.payload["result"]["run_id"] and summary["confidence"] >= 0.7
    assert summary["findings"] and summary["evidence"]
    assert handler.payload["pushed"]["status"] == "failed"


# ------------------------------------------------------------------ 保存输入

def test_inputs_saves_rows_for_file_nodes(engine, tmp_data):
    rows = [{"region": "华东", "revenue": 1.5}, {"region": "华北", "revenue": 2}]
    handler = call(FakeHandler({"rows": rows, "name": "我的 结果"}), "POST", "/api/dag/inputs")
    assert handler.status == 201 and handler.payload == {"file_path": "dag_inputs/我的_结果.json", "filename": "我的_结果.json",
                                                        "rows": 2, "columns": ["region", "revenue"]}
    assert json.loads((tmp_data / "dag_inputs" / "我的_结果.json").read_text(encoding="utf-8")) == {"data": rows}
    dsl = {"取数": [{"id": "src", "type": "file", "params": {"path": handler.payload["file_path"]}}],
           "输出": [{"id": "out", "type": "sink", "outputs": ["data"], "inputs": [{"ref": "${src}"}]}]}
    assert engine.run(dsl)["status"] == "succeeded"


@pytest.mark.parametrize("rows", [[], "不是数组", [{"a": 1}, "不是对象"], None])
def test_inputs_rejects_unusable_rows(engine, rows):
    with pytest.raises(ValueError):
        call(FakeHandler({"rows": rows}), "POST", "/api/dag/inputs")


def test_inputs_default_name(engine):
    handler = call(FakeHandler({"rows": [{"a": 1}]}), "POST", "/api/dag/inputs")
    assert handler.payload["filename"] == "result.json"
