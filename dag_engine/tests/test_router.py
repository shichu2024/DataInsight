"""动态路由（R3）：能力过滤、规模比较、按先后选择，以及路由规则的配置（06_ROUTING.md）。"""

import pytest

from dag_engine.dsl.parser import parse_dsl
from dag_engine.errors import DagError, RouteError
from dag_engine.executors.base import BaseExecutor
from dag_engine.executors.registry import ExecutorRegistry
from dag_engine.router.router import route
from dag_engine.router.rules import RoutingRules

from conftest import local_dsl, mutate, sales_dsl, spark_dsl

FULL = ExecutorRegistry.builtin()
LARGE = (True, ["节点 sales 的查询约有 2000000 行"])


def decide(dsl, *, executors=FULL, rules=None, judge=None):
    return route(parse_dsl(dsl), executors, rules, judge)


def reasons(decision) -> dict:
    return {item.engine: item.reason for item in decision.rejected}


def never_judge(dag):
    raise AssertionError("这一次路由不需要判定数据规模")


def test_order_comes_from_the_registry():
    assert FULL.names == ("qe", "local", "spark")
    assert decide(local_dsl()).to_dict()["priority"] == ["qe", "local", "spark"]


def test_sql_and_sink_go_to_qe_without_judging_scale():
    decision = decide(sales_dsl(), judge=never_judge)
    assert decision.engine == "qe" and decision.candidates == ("qe", "local")
    assert [item.engine for item in decision.rejected] == ["spark"]


def test_python_node_rejects_qe_and_selects_local():
    decision = decide(local_dsl())
    assert decision.engine == "local" and decision.large_scale is False and decision.evidence == ()
    assert "python" in reasons(decision)["qe"] and "by_region" in reasons(decision)["qe"]


def test_pipeline_subtask_and_sources_select_spark():
    decision = decide(spark_dsl())
    assert decision.engine == "spark"
    assert "qe 执行器不支持" in reasons(decision)["qe"] and "local 执行器不支持" in reasons(decision)["local"]


def test_multi_table_sql_rejects_local():
    dsl = mutate(sales_dsl(), ("load", 0, "params"),
                 {"table": ["tbl_sales", "dim_region"], "joins": [{"on": [["tbl_sales.region", "dim_region.region"]]}]})
    assert decide(dsl).engine == "spark"


def dsl_with_extra(node: dict) -> dict:
    """在 sql 和 sink 之间插入一个节点，sink 改为引用这个节点。"""
    return {"load": [{"id": "sales", "type": "sql", "params": {"table": "tbl_sales"}}],
            "extra": [node, {"id": "out", "type": "sink", "outputs": ["data"], "inputs": [{"ref": "${" + node["id"] + "}"}]}]}


@pytest.mark.parametrize("node, feature", [
    ({"id": "n", "type": "python", "operator": "filter_sort", "inputs": [{"ref": "${sales}"}], "params": {}}, "python"),
    ({"id": "n", "type": "file", "params": {"path": "data/a.csv"}}, "file"),
    ({"id": "n", "type": "api", "params": {"url": "/api/demo/a", "method": "GET"}}, "api"),
    ({"id": "n", "type": "sql", "params": {"table": ["tbl_sales", "dim_region"],
                                            "joins": [{"on": [["tbl_sales.region", "dim_region.region"]]}]}},
     "多张逻辑表关联"),
])
def test_each_feature_is_explained(node, feature):
    decision = route(parse_dsl(dsl_with_extra(node)), FULL)
    assert "n" in reasons(decision)["qe"] and feature in reasons(decision)["qe"]
    assert decision.engine == ("spark" if feature == "多张逻辑表关联" else "local")


class SourcesOnly(BaseExecutor):
    """只支持取数、不支持 sink 的执行器。"""

    name = "sources"
    supports = ("sql", "file")


class PythonOnly(BaseExecutor):
    """只支持算子和 sink、不支持取数的执行器。"""

    name = "python_only"
    supports = ("python", "sink")


def test_sql_and_sink_can_be_reasons_for_rejection():
    decision = decide(sales_dsl(), executors=FULL.register(SourcesOnly))
    assert decision.engine == "qe" and "节点 out 含有 sink 节点，sources 执行器不支持" == reasons(decision)["sources"]
    decision = decide(local_dsl(), executors=FULL.register(PythonOnly))
    assert decision.engine == "local" and "节点 sales 含有 sql 节点，python_only 执行器不支持" == reasons(decision)["python_only"]


def test_large_scale_moves_from_local_to_spark():
    decision = decide(local_dsl(), judge=lambda dag: LARGE)
    assert decision.engine == "spark" and decision.large_scale and decision.evidence == tuple(LARGE[1])
    reason = reasons(decision)["local"]
    assert "数据规模较大" in reason and "spark 执行器" in reason and LARGE[1][0] in reason


def test_small_scale_rejects_spark_with_reason():
    decision = decide(local_dsl())
    assert "数据规模不大" in reasons(decision)["spark"] and decision.engine == "local"


def test_scale_does_not_override_qe_priority():
    assert decide(sales_dsl(), judge=lambda dag: LARGE).engine == "qe"


def test_a_large_only_executor_stays_when_it_is_the_only_candidate():
    decision = decide(local_dsl(), executors=ExecutorRegistry.builtin().remove("qe", "local"), judge=never_judge)
    assert decision.engine == "spark" and decision.candidates == ("spark",) and decision.rejected == ()


def test_to_dict_lists_everything():
    data = decide(local_dsl()).to_dict()
    assert data["engine"] == "local" and data["priority"] == ["qe", "local", "spark"]
    assert {item["engine"] for item in data["rejected"]} == {"qe", "spark"}
    assert data["large_scale"] is False and data["evidence"] == []


def test_route_error_when_nothing_can_run():
    with pytest.raises(RouteError) as info:
        decide(local_dsl(), executors=ExecutorRegistry.builtin().remove("local", "spark"))
    assert info.value.code == "NO_EXECUTOR" and "qe" in str(info.value) and "python" in str(info.value)


# ------------------------------------------------------------------ 路由规则

def test_priority_rule_moves_an_executor_ahead():
    decision = decide(sales_dsl(), rules=RoutingRules(priority=("local",)), judge=lambda dag: (False, []))
    assert decision.engine == "local" and decision.candidates == ("local", "qe")
    assert decision.to_dict()["priority"] == ["local", "qe", "spark"]


def test_scale_rule_overrides_the_executor_declaration():
    rules = RoutingRules(scale={"local": "any", "spark": "any"})
    decision = decide(local_dsl(), rules=rules, judge=never_judge)
    assert decision.engine == "local" and decision.candidates == ("local", "spark")
    assert decide(local_dsl(), rules=RoutingRules(scale={"local": "large", "spark": "any"})).engine == "spark"


def test_disabled_executors_do_not_take_part():
    rules = RoutingRules(disabled=("qe", "local"))
    decision = decide(sales_dsl(), rules=rules, judge=never_judge)
    assert decision.engine == "spark" and decision.candidates == ("spark",) and decision.rejected == ()
    assert decision.to_dict()["priority"] == ["spark"]


@pytest.mark.parametrize("rules", [RoutingRules(priority=("qe", "flink")), RoutingRules(scale={"flink": "small"}),
                                   RoutingRules(disabled=("qe", "flink"))])
def test_rules_must_name_registered_executors(rules):
    with pytest.raises(DagError) as info:
        decide(sales_dsl(), rules=rules)
    assert info.value.code == "INVALID_ROUTING" and "flink" in info.value.message


def test_rules_round_trip_through_a_dict():
    rules = RoutingRules(priority=("local",), scale={"spark": "any"}, disabled=("qe",))
    assert RoutingRules.from_dict(rules.to_dict()) == rules
    assert rules.to_dict() == {"priority": ["local"], "scale": {"spark": "any"}, "disabled": ["qe"]}
    assert RoutingRules.from_dict({}) == RoutingRules() and RoutingRules().to_dict() == {
        "priority": [], "scale": {}, "disabled": []}


@pytest.mark.parametrize("data, problem", [
    ({"priorty": ["qe"]}, "priorty"), ({"scale": {"qe": "huge"}}, "huge"), ({"disabled": "qe"}, "disabled"),
    ({"priority": ["qe", "qe"]}, "priority"), ({"scale": {"qe": "small"}, "extra": 1}, "extra"),
])
def test_malformed_rules_are_rejected(data, problem):
    with pytest.raises(DagError) as info:
        RoutingRules.from_dict(data)
    assert info.value.code == "INVALID_ROUTING" and problem in info.value.message


def test_rules_do_not_depend_on_the_judge_in_their_dict():
    assert RoutingRules(judge=lambda dag: LARGE).to_dict() == {"priority": [], "scale": {}, "disabled": []}
