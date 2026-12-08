from __future__ import annotations

import pytest

from conftest import base_dag, mutate, rules_of
from dag_engine.criteria import parse_criteria
from dag_engine.errors import DagError
from dag_engine.dsl.parser import parse_dsl
from dag_engine.dsl.validator import RULES, ValidationOptions, validate
from dag_engine.model import SUMMARY, TABLE


def test_rule_table_covers_the_spec():
    codes = [r.code for r in RULES]
    assert codes == ["V3", "V5", "V6", "V7", "V8", "V9", "V10", "V11", "V13", "V14", "V15", "V16", "V17", "V18"]


def test_full_example_has_no_violations(registry):
    assert validate(parse_dsl(base_dag()), registry) == []


def test_kinds_are_applied_by_the_engine(registry):
    dag = registry.apply_kinds(parse_dsl(base_dag()))
    assert dag.nodes["stats"].kind == SUMMARY
    assert dag.nodes["by_region"].kind == TABLE


def violations(dsl, **options):
    from dag_engine.operators.builtin import builtin_registry
    return validate(parse_dsl(dsl), builtin_registry(), ValidationOptions(**options))


def codes(dsl, node_id=None, **options):
    return sorted({v.rule for v in violations(dsl, **options) if node_id is None or v.node_id == node_id})


# ---------------------------------------------------------------- 每条规则：一个正例和一个反例

def test_v3_unknown_operator_and_bad_params():
    assert "V3" in codes(mutate(base_dag(), ("subTask2", 0, "operator"), "nope"))
    assert "V3" in codes(mutate(base_dag(), ("subTask2", 0, "params"), {"group_by": ["region"]}))
    assert "V3" in codes(mutate(base_dag(), ("subTask2", 0, "params", "extra"), 1))
    assert "V3" not in codes(base_dag())


def test_v5_same_subtask_order():
    dsl = base_dag()
    dsl["subTask2"][1]["inputs"] = [{"ref": "${out}"}]          # 引用排在本节点之后的 sink
    assert "V5" in codes(dsl, "stats")
    assert "V5" in codes(mutate(base_dag(), ("subTask2", 0, "inputs", 0, "ref"), "${nowhere}"))


def test_v6_cross_subtask_only_last_node():
    mid = {"id": "mid", "type": "python", "operator": "missing_values", "inputs": [{"ref": "${sales}"}], "params": {}}
    dsl = base_dag()
    dsl["subTask1"].append({"id": "last1", "type": "python", "operator": "missing_values",
                            "inputs": [{"ref": "${sales}"}], "params": {}})
    dsl["subTask2"].insert(0, mid)
    assert "V6" in codes(dsl, "mid")                           # subTask1 的末节点是 last1，不是 sales
    mid["inputs"] = [{"ref": "${last1}"}]
    assert "V6" not in codes(dsl, "mid")
    mid["inputs"] = [{"ref": "${stats}"}]                      # 同一子任务内引用了后面的节点
    assert "V5" in codes(dsl, "mid")
    dsl["subTask1"].append({"id": "early", "type": "python", "operator": "missing_values",
                            "inputs": [{"ref": "${by_region}"}], "params": {}})   # 引用后面的子任务
    assert "V6" in codes(dsl, "early")


def test_v6_sink_is_exempt():
    dsl = mutate(base_dag(), ("subTask2", 2, "inputs"), [{"ref": "${sales}"}, {"ref": "${stats.chart}"}])
    assert "V6" not in codes(dsl)
    assert "V11" not in codes(dsl)


def test_v7_v8_summary_output_rules(registry):
    dsl = base_dag()
    dsl["subTask2"][2]["inputs"][1]["ref"] = "${stats.nope}"
    assert "V7" in codes(dsl, "out")
    dsl["subTask2"][0]["params"]["aggs"] = {"amount": "sum"}
    dsl["subTask2"].insert(1, {"id": "again", "type": "python", "operator": "missing_values",
                               "inputs": [{"ref": "${stats.chart}"}], "params": {}})
    assert "V8" in codes(dsl, "again")
    dsl["subTask2"].insert(0, {"id": "bad", "type": "python", "operator": "missing_values",
                               "inputs": [{"ref": "${sales.region}"}], "params": {}})
    assert "V7" in codes(dsl, "bad")


def test_v7_api_data_path_is_allowed():
    dsl = {"a": [{"id": "k", "type": "api", "params": {"url": "/v1/kpi", "method": "GET"}}],
           "b": [{"id": "o", "type": "sink", "outputs": ["data"], "inputs": [{"ref": "${k.data}"}]}]}
    assert codes(dsl, allowed_api_prefixes=("/v1",)) == []
    assert "V7" in codes(mutate(dsl, ("b", 0, "inputs", 0, "ref"), "${k.other}"), allowed_api_prefixes=("/v1",))


def test_v9_sink_position_and_reference():
    dsl = base_dag()
    dsl["subTask2"].insert(0, dsl["subTask2"].pop())            # sink 不在末尾
    assert "V9" in codes(dsl, "out")
    dsl = mutate(base_dag(), ("subTask2", 1, "inputs"), [{"ref": "${out}"}])
    assert "V9" in codes(dsl, "stats")
    dsl = base_dag()
    dsl["subTask3"] = [{"id": "o2", "type": "sink", "outputs": ["data"], "inputs": [{"ref": "${sales}"}]}]
    del dsl["subTask2"][2]
    dsl["subTask3"] = {"pipeline": True, "nodes": dsl["subTask3"]}
    assert rules_of(dsl) == ["V9"]                              # 解析阶段拒绝


def test_v10_self_reference():
    dsl = mutate(base_dag(), ("subTask2", 0, "inputs", 0, "ref"), "${by_region}")
    assert "V10" in codes(dsl, "by_region")


def test_v11_data_output_must_be_a_table():
    dsl = mutate(base_dag(), ("subTask2", 2, "inputs"), [{"ref": "${by_region}"}, {"ref": "${stats}"}])
    assert "V11" in codes(dsl, "out")


def test_v13_cycle():
    dsl = {"a": [{"id": "x", "type": "python", "operator": "missing_values", "inputs": [{"ref": "${y}"}], "params": {}},
                 {"id": "y", "type": "python", "operator": "missing_values", "inputs": [{"ref": "${x}"}], "params": {}},
                 {"id": "o", "type": "sink", "outputs": ["data"], "inputs": [{"ref": "${y}"}]}]}
    assert "V13" in codes(dsl)


def test_v14_file_path_whitelist():
    dsl = mutate(base_dag(), ("subTask1", 0), {"id": "sales", "type": "file", "params": {"path": "data/inputs/a.csv"}})
    assert codes(dsl, allowed_file_dirs=("data",)) == []
    for path in ["../etc/passwd", "/etc/passwd", "tmp/a.csv", "C:/x.csv", "data/../x.csv"]:
        assert "V14" in codes(mutate(dsl, ("subTask1", 0, "params", "path"), path), allowed_file_dirs=("data",))


def test_v15_api_url_whitelist():
    dsl = mutate(base_dag(), ("subTask1", 0), {"id": "sales", "type": "api",
                                               "params": {"url": "/v1/kpi", "method": "GET"}})
    assert codes(dsl, allowed_api_prefixes=("/v1",)) == []
    for url in ["http://x.com/v1/kpi", "//x.com/v1", "v1/kpi", "/other"]:
        assert "V15" in codes(mutate(dsl, ("subTask1", 0, "params", "url"), url), allowed_api_prefixes=("/v1",))


def test_v16_sink_inputs_match_outputs():
    assert "V16" in codes(mutate(base_dag(), ("subTask2", 2, "outputs"), ["data"]))
    assert "V16" in codes(mutate(base_dag(), ("subTask2", 2, "outputs"), ["data", "chart", "extra"]))
    assert "V16" in codes(mutate(base_dag(), ("subTask2", 2, "inputs"),
                                 [{"ref": "${by_region}"}, {"ref": "${sales}"}]))


def test_v17_exactly_one_sink():
    assert "V17" in codes(mutate(base_dag(), ("subTask2", 2), ...))
    dsl = base_dag()
    dsl["subTask3"] = [{"id": "o2", "type": "sink", "outputs": ["data"], "inputs": [{"ref": "${sales}"}]}]
    assert "V17" in codes(dsl)


def test_v18_merge_required_for_multiple_inputs():
    dsl = mutate(base_dag(), ("subTask2", 0, "inputs"), [{"ref": "${sales}"}, {"ref": "${sales}"}])
    assert "V18" in codes(dsl, "by_region")
    assert "V18" not in codes({**dsl, "subTask2": [{**dsl["subTask2"][0], "merge": {"how": "inner", "on": ["region"]}},
                                                   *dsl["subTask2"][1:]]})
    assert "V18" in codes(mutate(base_dag(), ("subTask2", 0, "merge"), {"how": "inner", "on": ["region"]}))
    assert "V18" in codes(mutate(dsl, ("subTask2", 0, "merge"), {"how": "inner"}))


def test_all_violations_reported_together_with_positions():
    dsl = mutate(base_dag(), ("subTask2", 0, "operator"), "nope")
    dsl = mutate(dsl, ("subTask2", 2, "outputs"), ["data"])
    found = violations(dsl)
    assert {v.rule for v in found} >= {"V3"}
    assert all(v.subtask and v.node_id and v.message for v in found)
    assert found[0].to_dict() == {"rule": found[0].rule, "message": found[0].message,
                                  "subtask": found[0].subtask, "node_id": found[0].node_id}


# ---------------------------------------------------------------- 条件表达式

def test_criteria_default_is_and():
    assert parse_criteria(None, ["a", "b"]) == ("and", ("id", "a"), ("id", "b"))
    assert parse_criteria("  ", ["a"]) == ("id", "a")
    assert parse_criteria(None, []) is None


def test_criteria_parses_precedence():
    assert parse_criteria("a or b and c", ["a", "b", "c"]) == ("or", ("id", "a"), ("and", ("id", "b"), ("id", "c")))
    assert parse_criteria("not (a or b)", ["a", "b"]) == ("not", ("or", ("id", "a"), ("id", "b")))


@pytest.mark.parametrize("text", ["a and", "(a", "a)", "and a", "zzz", "a b c", "a @ b"])
def test_criteria_rejects_bad_expressions(text):
    with pytest.raises(DagError):
        parse_criteria(text, ["a", "b", "c"])
