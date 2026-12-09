"""智能见解对接逻辑 DAG 引擎：算子、DSL 生成、技能链和端口检查。"""

from __future__ import annotations

import json
import socket
import sqlite3
from collections import Counter
from contextlib import closing
from datetime import date, timedelta

import pandas as pd
import pytest

import app
import config
from agent import insight_dag, insight_operators, llm
from agent.orchestrator import run_turn
from agent.planning import AnalysisPlan, steps_for
from server import dag_service, store
from tests.conftest import request

QUESTION = "分析最近三个月销售额的趋势和异常"
CATEGORIES = (("数码", 900.0, 0.3), ("服饰", 520.0, 0.45), ("家居", 380.0, 0.4))


@pytest.fixture
def orders(tmp_data):
    """在临时数仓里放 11 个月的订单：每天三个品类各两张，周末略低，11 月有一周明显下滑。"""
    rows = []
    start = date(2026, 1, 1)
    for offset in range(340):
        day = start + timedelta(days=offset)
        weekend = 0.7 if day.weekday() >= 5 else 1.0
        slump = 0.5 if date(2026, 11, 2) <= day <= date(2026, 11, 8) else 1.0
        for index, (category, revenue, margin) in enumerate(CATEGORIES):
            for half in range(2):
                amount = revenue / 2 * weekend * slump * (1 + offset / 700)
                rows.append((f"SO{offset:03d}{index}{half}", day.isoformat(), f"C{index}", f"P{index}", f"商品{index}",
                             category, "华东", "京东", 1, amount, 0, amount, amount * (1 - margin), amount * margin,
                             "已完成", 0))
    with closing(sqlite3.connect(config.WAREHOUSE_DB)) as conn:
        conn.executemany("INSERT INTO fact_orders VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", rows)
        conn.commit()
    return len(rows)


def _updates(events: list[dict]) -> list[dict]:
    return [event["artifact"] for event in events if event["type"] == "artifact_update"]


def _skill_chain(animate: bool = False) -> tuple[list[dict], list[dict]]:
    events: list[dict] = []

    def emit(event: dict) -> None:
        # 与 HTTP 推送一样：每条事件发出时即固化，不受之后原地更新的影响。
        events.append(json.loads(json.dumps(event, ensure_ascii=False, default=str)))

    run_turn("test-insight-dag", QUESTION, ["insight"], [], emit, animate=animate, delay_ms=1)
    artifacts = [event["artifact"] for event in events if event["type"] == "artifact"]
    return events, artifacts


# ------------------------------------------------------------------ 算子

def test_summary_operators_keep_days_and_months(orders):
    frame = pd.read_sql_query("SELECT * FROM fact_orders", sqlite3.connect(config.WAREHOUSE_DB))
    daily = insight_operators.daily_summary(frame)
    monthly = insight_operators.monthly_summary(frame, start="2026-10-01")
    assert list(daily.columns) == ["dim", "revenue", "orders"] and len(daily) == 340
    assert list(monthly.columns) == ["dim", "revenue", "orders", "profit", "refund_rate"]
    assert monthly["dim"].tolist() == ["2026-10", "2026-11", "2026-12"]


def test_analysis_operators_report_json_ready_conclusions():
    days = pd.date_range("2026-01-01", periods=120).strftime("%Y-%m-%d")
    values = [1000.0] * 60 + [250.0] * 8 + [1000.0] * 52
    table = pd.DataFrame({"dim": days, "revenue": values})
    anomaly = insight_operators.anomaly_detect(table, start="2026-03-01")["anomaly"]
    threshold = insight_operators.threshold_detect(table, start="2026-03-01")["threshold"]
    quality = insight_operators.quality_check(table, date="dim")["quality"]
    assert anomaly["skipped"] is None and anomaly["total"] == 8 and anomaly["negative_count"] == 8
    shifts = [item for item in anomaly["anomalies"] if item["kind"] == "level_shift"]
    assert shifts[0]["duration_days"] == 8 and shifts[0]["date"] == "2026-03-02"
    assert all(isinstance(item["z"], float) for item in anomaly["anomalies"])
    assert threshold["persistent"] and threshold["persistent"][0]["start"] == "2026-03-02" and threshold["persistent"][0]["days"] >= 3
    assert quality["checks"][0]["ok"] is True and quality["days"] == 120


def test_analysis_operators_say_when_there_is_not_enough_data():
    days = ["2026-01-01", "2026-01-02", "2026-01-03"]
    values = [1.0, 2.0, 3.0]
    assert "样本不足" in insight_operators.anomaly_detect(pd.DataFrame({"dim": days, "revenue": values}))["anomaly"]["skipped"]
    assert "样本不足" in insight_operators.threshold_detect(pd.DataFrame({"dim": days, "revenue": values}))["threshold"]["skipped"]
    short = pd.DataFrame({"dim": days[:2], "revenue": values[:2]})
    assert "样本不足" in insight_operators.trend_analyze(short)["trend"]["skipped"]
    assert "样本不足" in insight_operators.forecast_analyze(short)["forecast"]["skipped"]


def test_every_insight_operator_is_registered_and_declared_as_the_right_kind():
    registry = dag_service.get_engine().config.registry
    names = {spec.name for spec in insight_operators.SPECS}
    assert names == {"daily_summary", "monthly_summary", "quality_check", "anomaly_detect", "threshold_detect",
                     "trend_analyze", "forecast_analyze", "contribution_analyze"}
    for spec in insight_operators.SPECS:
        assert registry.get(spec.name) is spec


# ------------------------------------------------------------------ DSL

@pytest.mark.parametrize("operators, subtasks, outputs", [
    (["quality", "anomaly"], {"取数", "日指标分析", "结果输出"}, ["data", "quality", "anomaly"]),
    (["trend", "forecast"], {"取数", "月指标分析", "结果输出"}, ["data", "trend", "forecast"]),
    (["contribution"], {"取数", "品类贡献分析", "结果输出"}, ["data", "contribution"]),
    (["contribution"], {"取数", "品类贡献分析", "结果输出"}, ["data", "contribution"]),
])
def test_dsl_contains_only_the_subtasks_the_plan_needs(engine, operators, subtasks, outputs):
    window = {"start": "2026-09-08", "end": "2026-12-08", "fetch_start": "2026-07-14"}
    dsl = insight_dag.build_insight_dsl(operators, window, {"category": "数码", "ignored": "x"})
    assert set(dsl) == subtasks and dsl["结果输出"][0]["outputs"] == outputs
    nodes = [node for group in dsl.values() for node in group]
    assert all("params" in node for node in nodes if node["type"] == "python")
    conditions = dsl["取数"][0]["params"]["filter"]["conditions"]
    assert [{"name": item["name"], "values": item["values"]} for item in conditions] == [
        {"name": "status", "values": ["cancelled"]}, {"name": "category", "values": ["数码"]}]
    assert engine.validate(dsl, name=insight_dag.NAME)["ok"] is True


def test_no_operators_means_no_dag():
    assert insight_dag.build_insight_dsl([], {"start": "2026-09-08", "end": "2026-12-08", "fetch_start": "2026-07-14"}) == {}


def test_catalog_over_http_lists_the_insight_operators(engine):
    assert {"anomaly_detect", "trend_analyze", "contribution_analyze"} <= {
        item["name"] for item in engine.catalog()["operators"]}


# ------------------------------------------------------------------ 技能链

@pytest.fixture(autouse=True)
def local_rules_only(monkeypatch):
    """测试里不让模型参与计划和总结，结论完全由规则产生。"""
    monkeypatch.setattr(llm, "available", lambda: False)
    monkeypatch.setattr(llm, "status", lambda: {"available": False, "provider": "本地确定性推理器", "model": "rule-engine"})


def test_insight_steps_run_the_dag_before_the_analysis_operators():
    plan = AnalysisPlan(start="2026-09-08", end="2026-12-08", label="近三个月", operators=["quality", "anomaly", "trend"],
                        pipeline=True)
    steps = [step["skill"] for step in steps_for(plan)]
    assert steps == ["intent_parse", "knowledge_search", "analysis_plan", "dag_design", "dag_validate", "dag_execute",
                     "quality_check", "anomaly_detect", "trend_analyze", "insight_synthesize"]
    plan.operators, plan.pipeline = [], False
    assert not any(step.startswith("dag_") for step in (item["skill"] for item in steps_for(plan)))


def test_insight_turn_executes_the_dag_and_feeds_every_operator(base_url, orders):
    events, artifacts = _skill_chain()
    steps = [event["step_id"] for event in events if event["type"] == "step_start"]
    assert steps.index("dag_execute") < steps.index("anomaly")

    # 卡片先以“已生成”出现，之后每次有节点开始或结束都原地更新一次。
    dag = [item for item in artifacts if item["kind"] == "dag"]
    assert len(dag) == 1 and dag[0]["data"]["status"] == "designed"
    versions = [item for item in _updates(events) if item["kind"] == "dag"]
    running = [item for item in versions if item["data"]["status"] == "running"]
    assert len(running) >= 8 and any(">>" in item["data"]["graph"] for item in running)
    assert running[0]["data"]["node_statuses"] == {"orders": "running"}
    final = versions[-1]
    assert final["id"] == dag[0]["id"] and final["data"]["status"] == "succeeded"
    assert final["data"]["node_count"] == 8 and final["data"]["engine"] == "local"
    assert set(final["data"]["node_statuses"].values()) == {"ok"}
    boxes = "".join(line for line in final["data"]["graph"].splitlines() if "│" in line)
    assert ">>" not in boxes and "!!" not in boxes and boxes.count("OK") == 8

    route = [item for item in artifacts if item["kind"] == "engine"]
    assert len(route) == 1 and route[0]["data"]["engine"] == "local"
    assert "qe" in route[0]["data"]["reason"] and route[0]["data"]["rows"] > 0
    assert all(len(item["data"]["stages"]) == 8 for item in _updates(events) if item["kind"] == "engine")

    kinds = Counter(item["kind"] for item in artifacts)
    assert kinds["quality"] == 1 and kinds["anomaly"] == 1 and kinds["threshold"] == 1 and kinds["trend"] == 1
    assert kinds["insight"] >= 1 and kinds["insight_board"] == 1
    failed = [event for event in events if event["type"] == "step_end" and event["status"] == "error"]
    assert failed == []
    anomaly = next(item for item in artifacts if item["kind"] == "anomaly")
    assert anomaly["data"]["method"].startswith("前 4 个同星期基线残差")


def test_animated_turn_pushes_the_same_progress(base_url, orders):
    events, artifacts = _skill_chain(animate=True)
    versions = [item for item in _updates(events) if item["kind"] == "dag"]
    assert versions and versions[-1]["data"]["status"] == "succeeded"


# ------------------------------------------------------------------ 聊天接口

def test_chat_stream_carries_the_dag_and_its_progress(base_url, tmp_data, monkeypatch, orders):
    monkeypatch.setattr(store, "APP_DB", tmp_data / "app.db")
    status, body, headers = request(base_url, "POST", "/api/chat", {"message": QUESTION, "agents": ["insight"], "animate": False})
    assert status == 200 and headers["Content-Type"].startswith("application/x-ndjson")
    events = [json.loads(line) for line in body.decode("utf-8").splitlines() if line.strip()]
    kinds = Counter(event["artifact"]["kind"] for event in events if event["type"] == "artifact")
    versions = [event["artifact"] for event in events if event["type"] == "artifact_update" and event["artifact"]["kind"] == "dag"]
    assert events[0]["type"] == "session" and events[-1]["type"] == "done"
    assert kinds["dag"] == 1 and kinds["engine"] == 1 and kinds["anomaly"] == 1 and kinds["insight_board"] == 1
    assert versions and versions[-1]["data"]["status"] == "succeeded"


# ------------------------------------------------------------------ 启动检查

def test_startup_refuses_a_port_that_is_already_serving():
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen(1)
        port = listener.getsockname()[1]
        with pytest.raises(SystemExit) as stopped:
            app.check_port("127.0.0.1", port)
        assert stopped.value.code == 2
        app.check_port("127.0.0.1", port + 1)
