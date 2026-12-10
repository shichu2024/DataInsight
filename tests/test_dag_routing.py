"""应用读取路由配置文件，使用引擎自带的执行器（06_ROUTING.md 第 8 节）。"""

from __future__ import annotations

import json

import pytest

import config
from dag_engine.engine import DagEngine
from dag_engine.errors import DagError
from dag_engine.executors.local import LocalExecutor
from server import dag_service


def routing_file(tmp_path, content) -> str:
    path = tmp_path / "routing.json"
    path.write_text(content if isinstance(content, str) else json.dumps(content), encoding="utf-8")
    return str(path)


def test_the_app_uses_the_builtin_executors(tmp_data):
    settings = dag_service.build_engine(port=8799).config
    assert settings.executors.names == ("qe", "local", "spark") and settings.executors.get("local") is LocalExecutor
    assert settings.routing.to_dict() == {"priority": [], "scale": {}, "disabled": []}
    assert settings.store("local").root == config.DAG_OUTPUT_DIR / "hofs"


def test_the_registered_local_executor_writes_to_hofs(base_url):
    import urllib.request
    catalog = json.load(urllib.request.urlopen(base_url + "/api/dag/catalog", timeout=30))
    assert catalog["engines"] == ["qe", "local", "spark"] and catalog["routing"] == {"priority": [], "scale": {}, "disabled": []}
    assert [item["name"] for item in catalog["executors"]] == ["qe", "local", "spark"]
    local = catalog["executors"][1]
    assert local["scale"] == "small" and local["priority"] == 20 and local["supports_multi_table_sql"] is False


def test_routing_rules_come_from_the_configured_file(tmp_data, monkeypatch):
    monkeypatch.setattr(config, "DAG_ROUTING_FILE", routing_file(tmp_data, {"priority": ["local"], "disabled": ["qe"]}))
    engine = dag_service.build_engine(port=8799)
    assert engine.config.routing.to_dict() == {"priority": ["local"], "scale": {}, "disabled": ["qe"]}
    assert engine.catalog()["engines"] == ["local", "spark"]


@pytest.mark.parametrize("content, problem", [
    ("{\"priority\": \"local\"}", "priority"), ("{\"disabled\": [\"flink\"]}", "flink"), ("{oops", "JSON"),
])
def test_a_broken_routing_file_stops_the_engine_with_a_clear_message(tmp_data, monkeypatch, content, problem):
    path = routing_file(tmp_data, content)
    monkeypatch.setattr(config, "DAG_ROUTING_FILE", path)
    with pytest.raises(DagError) as info:
        DagEngine(dag_service.build_engine(port=8799).config)
    assert info.value.code == "INVALID_ROUTING" and "routing.json" in info.value.message and problem in info.value.message


def test_a_missing_routing_file_is_reported(tmp_data, monkeypatch):
    monkeypatch.setattr(config, "DAG_ROUTING_FILE", str(tmp_data / "missing.json"))
    with pytest.raises(DagError) as info:
        dag_service.build_engine(port=8799)
    assert info.value.code == "INVALID_ROUTING" and "missing.json" in info.value.message
