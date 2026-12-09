"""适配层 dag_service：引擎的配置、DSL 的读取、运行记录、保存输入、读取输出，以及自带的示例。"""

from __future__ import annotations

import json

import pytest

import config
from dag_engine.engine import examples
from server import dag_service


def test_engine_is_wired_to_the_app_settings(tmp_data):
    engine = dag_service.build_engine(port=8799)
    settings = engine.config
    # QE、文件目录、结果目录、接口地址这些外部对象都来自应用的配置。
    assert settings.qe.base_url == "http://127.0.0.1:8799" and settings.store("local").root == config.DAG_OUTPUT_DIR / "hofs"
    assert settings.files.root == config.DATA_DIR.resolve() and settings.max_table_rows == config.DAG_MAX_TABLE_ROWS
    assert settings.table_map["retail_sales"] == "fact_orders" and settings.table_map["customers"] == "dim_customer"
    assert settings.allowed_file_dirs == ("dag_inputs", "pipeline_inputs", "demo")
    assert settings.allowed_api_prefixes == ("/api/demo/",) and settings.api.base_url == "http://127.0.0.1:8799"
    assert engine.config.sync is not None


def test_engine_follows_the_port_and_is_rebuilt_on_reset(tmp_data):
    dag_service.set_port(8001)
    first = dag_service.get_engine()
    assert first is dag_service.get_engine() and first.config.api.base_url == "http://127.0.0.1:8001"
    assert first.config.qe.base_url == "http://127.0.0.1:8001"
    dag_service.set_port(8002)
    assert dag_service.get_engine().config.api.base_url == "http://127.0.0.1:8002"
    dag_service.reset_engine()
    assert dag_service.get_engine() is not first
    dag_service.set_port(None)


def test_a_configured_qe_replaces_the_local_mock(tmp_data, monkeypatch):
    monkeypatch.setattr(config, "QE_BASE_URL", "https://qe.example.com")
    settings = dag_service.build_engine(port=8799).config
    assert settings.qe.base_url == "https://qe.example.com"


def test_summary_reports_examples_and_output_dir(tmp_data):
    assert dag_service.summary() == {"examples": 5, "output_dir": str(config.DAG_OUTPUT_DIR), "status": "已接入"}


def test_start_logs_the_example_graphs(tmp_data, caplog):
    with caplog.at_level("INFO", logger="datainsight.dag"):
        dag_service.start()
    assert "逻辑 DAG 引擎已接入：5 个示例" in caplog.text and caplog.text.count("示例 DAG「") == 5
    assert "DAG「pipeline_join」" in caplog.text


def test_all_examples_validate_and_run(base_url):
    engine = dag_service.get_engine()
    for example in examples():
        assert engine.validate(example["dsl"], name=example["name"])["ok"] is True, example["name"]
    # 不依赖应用接口的四个示例在临时数仓上都能跑通；多数据源示例要访问应用的 /api/demo/，放到 HTTP 测试里验证。
    for example in examples():
        if example["name"] != "multi_source":
            result = engine.run(example["dsl"], name=example["name"])
            assert result["status"] == "succeeded", (example["name"], result["error"])


def test_expected_engines_for_examples(base_url):
    engine = dag_service.get_engine()
    chosen = {example["name"]: engine.validate(example["dsl"], name=example["name"])["route"]["engine"] for example in examples()}
    assert chosen == {"group_summary": "local", "multi_source": "local", "pipeline_join": "spark", "single_table": "qe", "summary_stats": "local"}


# ------------------------------------------------------------------ DSL 的读取

@pytest.mark.parametrize("payload, expected", [
    ({"dsl": {"a": []}}, {"a": []}),
    ({"dsl": '{"取数": []}'}, {"取数": []}),
])
def test_dsl_of_accepts_an_object_or_json_text(payload, expected):
    assert dag_service.dsl_of(payload) == expected


@pytest.mark.parametrize("payload, message", [
    ({}, "非空"), ({"dsl": ""}, "不能为空"), ({"dsl": " {"}, "不是合法的 JSON"), ({"dsl": "[]"}, "非空"), ({"dsl": None}, "非空"),
])
def test_dsl_of_rejects_unusable_input(payload, message):
    with pytest.raises(ValueError, match=message):
        dag_service.dsl_of(payload)


# ------------------------------------------------------------------ 运行记录

def _result(run_id: str) -> dict:
    return {"run_id": run_id, "status": "succeeded", "events": [{"type": "run_start"}],
            "outputs": {"data": {"kind": "table", "rows": 2, "preview": [{"a": 1}]}}}


def test_run_history_keeps_the_newest_first_and_forgets_the_oldest():
    history = dag_service.RunHistory(size=3)
    for index in range(4):
        record = history.add(_result(f"r{index}"), {"dsl": index})
        assert "events" not in record and record["finished_at"]
    assert [item["run_id"] for item in history.list()] == ["r3", "r2", "r1"]
    assert history.get("r0") is None and history.get("r3")["dsl"] == {"dsl": 3}
    listed = history.list()[0]
    assert listed["outputs"] == {"data": {"kind": "table", "rows": 2}} and "preview" not in json.dumps(listed)


# ------------------------------------------------------------------ 保存输入与读取输出

def test_save_input_sanitises_the_name_and_reports_columns(tmp_data):
    saved = dag_service.save_input([{"地区": "华东", "revenue": 3}], "../../outside/../x")
    assert saved["filename"] == ".._.._outside_.._x.json" and saved["columns"] == ["地区", "revenue"]
    assert (tmp_data / "dag_inputs" / saved["filename"]).exists()
    assert dag_service.save_input([{"a": 1}], "a" * 100)["filename"] == "a" * 60 + ".json"
    assert not (tmp_data / "outside").exists()


@pytest.mark.parametrize("rows", [[], [{"a": 1}, 2], "abc", None, [1, 2]])
def test_save_input_rejects_unusable_rows(tmp_data, rows):
    with pytest.raises(ValueError):
        dag_service.save_input(rows, "x")


def test_read_output_returns_stored_content(engine):
    record = engine.run({"取数": [{"id": "src", "type": "sql", "params": {"table": "retail_sales", "columns": ["region", "revenue"]}}],
                         "输出": [{"id": "out", "type": "sink", "outputs": ["data"], "inputs": [{"ref": "${src}"}]}]})
    table, location = dag_service.read_output(record, "data")
    assert list(table.columns) == ["region", "revenue"] and location.endswith("data.csv")
    with pytest.raises(LookupError):
        dag_service.read_output(record, "chart")
