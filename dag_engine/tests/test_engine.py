"""引擎入口 DagEngine：初始化日志、清单、校验与试运行、执行、后台运行、规模判定（R10）。"""

import logging
import time

import pytest

from dag_engine.config import EngineConfig
from dag_engine.engine import EXECUTORS, DagEngine, RunHandle
from dag_engine.errors import DagError

import dag_engine.engine as engine_module
from conftest import local_dsl, make_config, mutate, sales_dsl


def wait(handle, seconds=10.0):
    deadline = time.time() + seconds
    while not handle.done and time.time() < deadline:
        time.sleep(0.02)
    assert handle.done, "后台运行没有在规定的时间内结束"
    return handle


def test_init_logs_the_engine_architecture(workspace, caplog):
    with caplog.at_level(logging.INFO, logger="dag_engine"):
        DagEngine(make_config(workspace, graph_style="ascii"))
    assert "逻辑 DAG 引擎初始化" in caplog.text and "1 parse" in caplog.text and "QE 执行器" in caplog.text
    assert "┼" not in caplog.text and "─" not in caplog.text
    assert set(EXECUTORS) == {"qe", "local", "spark"}


def test_catalog_lists_what_the_ui_needs(workspace):
    catalog = DagEngine(make_config(workspace)).catalog()
    assert [item["name"] for item in catalog["operators"]] == ["filter_sort", "groupby_agg", "missing_values", "summary_stats"]
    assert catalog["operators"][1]["required"] == ["aggs"] and catalog["operators"][1]["optional"] == ["group_by"]
    assert catalog["tables"] == ["dim_region", "tbl_sales"] and catalog["engines"] == ["qe", "local", "spark"]
    assert catalog["node_types"] == ["sql", "file", "api", "python", "sink"]
    assert "V17" in [rule["code"] for rule in catalog["rules"]]
    assert "sum" in catalog["agg_funcs"] and catalog["allowed_file_dirs"] == ["data"] and catalog["allowed_api_prefixes"] == ["/api/demo/"]


def test_engine_config_selects_stores(workspace):
    config = make_config(workspace)
    assert config.store("qe").root.name == "hdfs" and config.store("spark").root.name == "hofs"
    assert config.store("other") is config.store("local") and config.allowed_file_dirs == ("data",)
    bare = EngineConfig()
    assert bare.store("qe") is bare.result_stores["default"] and bare.api is None and bare.files is None
    no_db = EngineConfig.create(output_dir=workspace / "o", large_sql_rows=5)
    assert no_db.large_sql_rows == 5 and no_db.api is None and no_db.pipelines is not None
    with pytest.raises(DagError) as info:
        no_db.qe.estimate("SELECT 1")
    assert info.value.code == "QE_UNAVAILABLE"


def test_validate_is_a_dry_run(workspace):
    engine = DagEngine(make_config(workspace))
    report = engine.validate(local_dsl(), name="试运行")
    assert report["ok"] and report["violations"] == [] and report["route"]["engine"] == "local"
    assert "DAG「试运行」" in report["graph"] and "by_region" in report["graph"]
    assert not (workspace / "out").exists()
    broken = {"load": [{"id": "sales", "type": "sql", "params": {"table": "tbl_sales"}}]}
    report = engine.validate(broken)
    assert not report["ok"] and report["route"] is None
    assert [item["rule"] for item in report["violations"]] == ["V17"]
    report = engine.validate({"load": "oops"})
    assert not report["ok"] and report["graph"] is None and report["route"] is None
    assert report["violations"][0]["code"].startswith("DSL_") and report["violations"][0]["rule"]


def test_run_returns_outputs_graph_route_and_events(workspace):
    engine = DagEngine(make_config(workspace))
    seen = []
    result = engine.run(local_dsl(), name="演示", on_event=seen.append, run_id="run_demo")
    assert result["status"] == "succeeded" and result["error"] is None
    assert (result["run_id"], result["name"]) == ("run_demo", "演示")
    assert result["route"]["engine"] == "local" and "DAG「演示」" in result["graph"]
    assert list(result["outputs"]) == ["data"] and result["outputs"]["data"]["preview"][0] == {"region": "east", "amount": 40}
    types = [event["type"] for event in result["events"]]
    assert types[:5] == ["run_start", "route", "subtask_start", "node_start", "node_detail"] and types[-1] == "run_end"
    assert [event.type for event in seen] == types
    assert result["events"][-1]["data"]["status"] == "succeeded" and isinstance(result["elapsed_ms"], int)
    assert result["events"][0]["data"] == {"run_id": "run_demo", "name": "演示"}


def test_run_reports_validation_and_execution_failures(workspace):
    engine = DagEngine(make_config(workspace))
    result = engine.run({"load": [{"id": "sales", "type": "sql", "params": {"table": "tbl_sales"}}]})
    assert result["status"] == "failed" and result["error"]["code"] == "DSL_VALIDATION_FAILED"
    assert result["error"]["violations"][0]["rule"] == "V17" and result["outputs"] == {}
    dsl = mutate(local_dsl(), ("load", 0, "params"), {"table": "no_such_table"})
    result = engine.run(dsl)
    assert result["status"] == "failed" and result["outputs"] == {}
    assert (result["error"]["code"], result["error"]["node_id"], result["error"]["subtask"]) == ("QE_FAILED", "sales", "load")
    assert result["route"]["engine"] == "local"
    skipped = [(event["subtask"], event["node_id"]) for event in result["events"] if event["type"] == "node_skipped"]
    assert skipped == [("analyze", "by_region"), ("analyze", "out")]
    assert result["events"][-1]["data"]["status"] == "failed" and result["events"][-1]["data"]["error"] == result["error"]


def test_engine_bugs_become_a_failed_result(workspace, caplog, monkeypatch):
    class Boom:
        def __init__(self, config):
            pass

        def run(self, *args):
            raise KeyError("bug")
    monkeypatch.setitem(engine_module.EXECUTORS, "local", Boom)
    with caplog.at_level(logging.ERROR, logger="dag_engine"):
        result = DagEngine(make_config(workspace)).run(local_dsl())
    assert result["status"] == "failed" and result["error"]["code"] == "INTERNAL_ERROR"
    assert result["error"]["message"] == "KeyError: 'bug'" and "引擎内部出错" in caplog.text


def test_start_runs_in_the_background_and_reports_events(workspace):
    engine = DagEngine(make_config(workspace))
    handle = wait(engine.start(local_dsl(), name="后台", run_id="run_bg"))
    assert isinstance(handle, RunHandle)
    assert handle.status == "succeeded" and handle.run_id == "run_bg" and handle.result["run_id"] == "run_bg"
    assert [event["type"] for event in handle.events][:2] == ["run_start", "route"]
    assert handle.events[1]["data"]["engine"] == "local" and handle.events[-1]["type"] == "run_end"
    assert handle.result["status"] == "succeeded"
    failed = wait(engine.start({"load": "oops"}, run_id="run_bad"))
    assert failed.status == "failed" and failed.result["error"]["code"].startswith("DSL_")


def test_one_engine_serves_two_runs_at_once(workspace):
    engine = DagEngine(make_config(workspace))
    handles = [engine.start(local_dsl(), run_id=f"run_{index}") for index in range(2)]
    assert all(wait(handle).status == "succeeded" for handle in handles)
    assert all((workspace / "out" / "hofs" / f"run_{index}" / "data.csv").is_file() for index in range(2))


def test_scale_moves_a_local_dag_to_spark(workspace):
    engine = DagEngine(make_config(workspace, large_sql_rows=2))
    result = engine.run(local_dsl())
    assert result["route"]["engine"] == "spark" and result["route"]["large_scale"] is True
    assert any("sales" in item and "3 行" in item for item in result["route"]["evidence"])
    assert result["status"] == "succeeded" and result["route"]["priority"] == ["qe", "local", "spark"]
    dsl = {"s": [{"id": "f", "type": "file", "params": {"path": "data/input.csv"}},
                 {"id": "out", "type": "sink", "outputs": ["data"], "inputs": [{"ref": "${f}"}]}]}
    assert DagEngine(make_config(workspace, large_file_bytes=5)).validate(dsl)["route"]["engine"] == "spark"
    assert DagEngine(make_config(workspace)).validate(dsl)["route"]["engine"] == "local"
    assert engine.validate(sales_dsl())["route"]["engine"] == "qe"


def test_scale_judgement_ignores_broken_clients(workspace):
    class Broken:
        name = "broken"

        def estimate(self, sql):
            raise RuntimeError("no estimate")
    engine = DagEngine(make_config(workspace, qe=Broken()))
    first = engine.validate(local_dsl())["route"]
    second = engine.validate(local_dsl())["route"]
    assert first == {**second, "engine": "local", "large_scale": False, "evidence": []}
