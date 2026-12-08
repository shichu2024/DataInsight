"""动态路由（R3）。"""

import pytest

from dag_engine.dsl.parser import parse_dsl
from dag_engine.errors import RouteError
from dag_engine.router.router import ENGINES, route

from conftest import local_dsl, mutate, sales_dsl, spark_dsl


def decide(dsl, **options):
    return route(parse_dsl(dsl), **options)


def test_priority_is_qe_then_local_then_spark():
    assert ENGINES == ("qe", "local", "spark")


def test_sql_and_sink_go_to_qe():
    decision = decide(sales_dsl())
    assert decision.engine == "qe"
    assert decision.candidates == ("qe", "local")
    assert [item.engine for item in decision.rejected] == ["spark"]


def test_python_node_rejects_qe_and_selects_local():
    decision = decide(local_dsl())
    assert decision.engine == "local"
    reasons = {item.engine: item.reason for item in decision.rejected}
    assert "qe" in reasons and "python" in reasons["qe"] and "by_region" in reasons["qe"]


def test_pipeline_subtask_and_sources_select_spark():
    decision = decide(spark_dsl())
    assert decision.engine == "spark"
    reasons = {item.engine: item.reason for item in decision.rejected}
    assert "qe" in reasons and "qe 执行器不支持" in reasons["qe"]
    assert "local 执行器不支持" in reasons["local"]


def test_multi_table_sql_rejects_local():
    dsl = mutate(sales_dsl(), ("load", 0, "params"),
                 {"table": ["tbl_sales", "dim_region"], "joins": [{"on": [["tbl_sales.region", "dim_region.region"]]}]})
    assert decide(dsl).engine == "spark"


def dsl_with_extra(node: dict) -> dict:
    """在 sql 和 sink 之间插入一个节点，sink 改为引用这个节点。"""
    return {"load": [{"id": "sales", "type": "sql", "params": {"table": "tbl_sales"}}],
            "extra": [node, {"id": "out", "type": "sink", "outputs": ["data"], "inputs": [{"ref": "${" + node["id"] + "}"}]}]}


@pytest.mark.parametrize("node, feature, dsl", [
    ({"id": "n", "type": "python", "operator": "filter_sort", "inputs": [{"ref": "${sales}"}], "params": {}}, "python",
     None),
    ({"id": "n", "type": "file", "params": {"path": "data/a.csv"}}, "file", None),
    ({"id": "n", "type": "api", "params": {"url": "/api/demo/a", "method": "GET"}}, "api", None),
    ({"id": "n", "type": "sql", "params": {"table": ["tbl_sales", "dim_region"],
                                            "joins": [{"on": [["tbl_sales.region", "dim_region.region"]]}]}},
     "多张逻辑表关联", None),
])
def test_each_feature_is_explained(node, feature, dsl):
    decision = route(parse_dsl(dsl_with_extra(node)))
    reasons = {item.engine: item.reason for item in decision.rejected}
    assert "qe" in reasons and feature in reasons["qe"] and "n" in reasons["qe"]
    assert decision.engine == ("spark" if feature == "多张逻辑表关联" else "local")


def test_large_scale_moves_from_local_to_spark():
    evidence = "节点 sales 的查询约有 2000000 行"
    decision = decide(local_dsl(), large_scale=True, evidence=[evidence])
    assert decision.engine == "spark"
    assert decision.large_scale and decision.evidence == (evidence,)
    reason = next(item.reason for item in decision.rejected if item.engine == "local")
    assert "数据规模较大" in reason and evidence in reason


def test_small_scale_rejects_spark_with_reason():
    decision = decide(local_dsl())
    reason = next(item.reason for item in decision.rejected if item.engine == "spark")
    assert "数据规模不大" in reason


def test_to_dict_lists_everything():
    data = decide(local_dsl()).to_dict()
    assert data["engine"] == "local"
    assert data["priority"] == ["qe", "local", "spark"]
    assert {item["engine"] for item in data["rejected"]} == {"qe", "spark"}
    assert data["large_scale"] is False and data["evidence"] == []


def test_scale_does_not_override_qe_priority():
    assert decide(sales_dsl(), large_scale=True).engine == "qe"


def test_route_error_when_nothing_can_run(monkeypatch):
    import dag_engine.router.router as router
    monkeypatch.setattr(router, "_UNSUPPORTED", {engine: ("python",) for engine in ENGINES})
    with pytest.raises(RouteError) as info:
        decide(local_dsl())
    assert info.value.code == "NO_EXECUTOR"
    assert all(engine in str(info.value) for engine in ENGINES)
