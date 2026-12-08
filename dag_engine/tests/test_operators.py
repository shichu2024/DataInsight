"""算子、算子注册表、python 节点的执行流程、条件表达式（R8）。"""

import pandas as pd
import pytest

from dag_engine.criteria import eval_tree, parse_criteria
from dag_engine.errors import DagError
from dag_engine.model import SUMMARY, TABLE, Node, Ref
from dag_engine.operators.builtin import (agg_column_name, builtin_registry, filter_sort, groupby_agg, missing_values,
                                          run_operator, summary_stats)
from dag_engine.runtime.context import merge_tables
from dag_engine.runtime.registry import ALL, KEYS, OperatorRegistry, OperatorSpec, column_names
from dag_engine.runtime.runner import run_python


@pytest.fixture
def sales():
    return pd.DataFrame({"region": ["east", "west", "east", None], "amount": [10, 20, 30, None], "kind": ["a", "b", "a", "b"]})


# ---------------------------------------------------------------- 四个算子

def test_filter_sort_filters_sorts_and_limits(sales):
    result = filter_sort(sales, filters=[{"id": "c", "name": "amount", "operator": "gt", "values": [10]}],
                         criteria="c", sort_by=[{"name": "amount", "desc": True}], limit=1)
    assert result.to_dict("records") == [{"region": "east", "amount": 30, "kind": "a"}]


def test_filter_sort_criteria(sales):
    result = filter_sort(sales, filters=[{"id": "a", "name": "region", "operator": "eq", "values": ["east"]},
                                         {"id": "b", "name": "amount", "operator": "gt", "values": [25]}],
                         criteria="a or b")
    assert len(result) == 2


def test_filter_sort_without_anything_returns_the_same_rows(sales):
    assert len(filter_sort(sales)) == 4


@pytest.mark.parametrize("column, operator, values, expected", [
    ("region", "ne", ["east"], ["b", "b"]), ("amount", "ge", [20], ["b", "a"]), ("amount", "le", [10], ["a"]),
    ("region", "in", ["east"], ["a", "a"]), ("region", "not_in", ["east"], ["b", "b"]),
    ("amount", "between", [15, 30], ["b", "a"]), ("region", "like", ["as"], ["a", "a"]),
    ("region", "not_like", ["as"], ["b", "b"]), ("region", "is_null", None, ["b"]), ("region", "not_null", None, ["a", "b", "a"]),
])
def test_filter_operators(sales, column, operator, values, expected):
    condition = {"id": "c", "name": column, "operator": operator}
    if values is not None:
        condition["values"] = values
    assert filter_sort(sales, filters=[condition])["kind"].tolist() == expected


def test_filter_sort_errors(sales):
    with pytest.raises(DagError, match="不支持"):
        filter_sort(sales, filters=[{"id": "c", "name": "amount", "operator": "unknown"}])
    with pytest.raises(DagError) as info:
        filter_sort(sales, filters=[{"id": "c", "name": "amount", "operator": "between", "values": [1]}])
    assert info.value.code == "DSL_PARAM"
    with pytest.raises(DagError) as info:
        filter_sort(sales, sort_by=[{"name": "missing"}])
    assert info.value.code == "MISSING_COLUMN" and info.value.rule == "V4"


def test_groupby_agg_names_columns():
    assert agg_column_name("amount", "sum", False) == "amount"
    assert agg_column_name("amount", "sum", True) == "amount_sum"
    assert agg_column_name("amount", "count", False) == "amount_count"


def test_groupby_agg(sales):
    result = groupby_agg(sales, group_by=["region"], aggs={"amount": "sum", "kind": ["nunique", "count"]})
    assert list(result.columns) == ["region", "amount", "kind_nunique", "kind_count"]
    assert [r["amount"] for r in result.to_dict("records")] == [40.0, 20.0, 0.0]
    assert [r["kind_count"] for r in result.to_dict("records")] == [2, 1, 1]
    assert pd.isna(result["region"].iloc[2]) and result["region"].tolist()[:2] == ["east", "west"]


def test_groupby_agg_without_group_by_counts_rows(sales):
    assert groupby_agg(sales).to_dict("records") == [{"count": 4}]


def test_groupby_agg_errors(sales):
    with pytest.raises(DagError) as info:
        groupby_agg(sales, aggs={"amount": "avg"})
    assert info.value.code == "DSL_PARAM"
    with pytest.raises(DagError) as info:
        groupby_agg(sales, group_by=["nope"], aggs={"amount": "sum"})
    assert info.value.code == "MISSING_COLUMN"


def test_missing_values(sales):
    result = missing_values(sales)
    assert result.to_dict("records") == [
        {"column": "region", "missing_count": 1, "missing_rate": 0.25, "rows": 4},
        {"column": "amount", "missing_count": 1, "missing_rate": 0.25, "rows": 4},
        {"column": "kind", "missing_count": 0, "missing_rate": 0.0, "rows": 4}]
    assert missing_values(sales, columns=["kind"])["column"].tolist() == ["kind"]
    assert missing_values(sales.head(0))["missing_rate"].tolist() == [0.0, 0.0, 0.0]


def test_summary_stats_returns_chart_stats_and_text(sales):
    result = summary_stats(sales, columns=["amount"])
    assert set(result) == {"chart", "stats", "text"}
    assert result["chart"]["labels"] == ["amount"] and result["chart"]["type"] == "bar"
    assert [series["name"] for series in result["chart"]["series"]] == ["mean", "std", "min", "max"]
    assert result["chart"]["series"][0]["values"] == [20.0]
    assert result["stats"][0]["count"] == 3 and "共统计 1 个数值列" in result["text"]


def test_summary_stats_on_empty_or_text_columns():
    result = summary_stats(pd.DataFrame({"x": ["a", "b"], "y": [None, None]}), columns=["x", "y"])
    assert result["stats"][0]["count"] == 0 and result["chart"]["series"][0]["values"] == [None, None]
    assert "均值绝对值最大" not in result["text"]


# ---------------------------------------------------------------- 统一入口 run_operator

def test_run_operator_checks_params_and_columns(sales):
    assert len(run_operator("filter_sort", sales, filters=[{"id": "c", "name": "region", "operator": "eq", "values": ["east"]}])) == 2
    with pytest.raises(DagError) as info:
        run_operator("groupby_agg", sales)
    assert info.value.code == "DSL_PARAM" and info.value.rule == "V3"
    with pytest.raises(DagError) as info:
        run_operator("groupby_agg", sales, aggs={"nope": "sum"})
    assert info.value.code == "MISSING_COLUMN"
    with pytest.raises(DagError) as info:
        run_operator("no_such_operator", sales)
    assert info.value.code == "UNKNOWN_OPERATOR"


def test_run_operator_rejects_a_table_operator_that_returns_something_else(sales):
    registry = OperatorRegistry([OperatorSpec("bad", TABLE, (), (), run=lambda df: {"a": 1})])
    with pytest.raises(DagError) as info:
        run_operator("bad", sales, registry=registry)
    assert info.value.code == "OPERATOR_OUTPUT"


# ---------------------------------------------------------------- 注册表

def test_registry_lookup_and_param_errors():
    registry = builtin_registry()
    assert [spec.name for spec in registry.specs()] == ["filter_sort", "groupby_agg", "missing_values", "summary_stats"]
    assert registry.has("summary_stats") and registry.get("summary_stats").kind == SUMMARY
    assert not registry.has("nope")
    with pytest.raises(DagError) as info:
        registry.get("nope")
    assert info.value.code == "UNKNOWN_OPERATOR" and info.value.rule == "V3"
    assert registry.param_errors("groupby_agg", {"group_by": ["a"]}) == ["算子 groupby_agg 缺少参数：aggs"]
    assert registry.param_errors("groupby_agg", {"aggs": {}, "extra": 1}) == ["算子 groupby_agg 不支持参数：extra"]
    assert registry.param_errors("groupby_agg", {"aggs": {}}) == []


def test_registry_register_and_reuse():
    registry = OperatorRegistry()
    registry.register(OperatorSpec("double", run=lambda df: df * 2))
    assert run_operator("double", pd.DataFrame({"a": [1]}), registry)["a"].tolist() == [2]


def test_column_names_follow_the_declaration():
    spec = OperatorSpec("x", columns_at=(("group_by", ALL), ("aggs", KEYS), ("filters", ALL, "name"), ("columns", ALL), ("sort_by", ALL, "name")))
    params = {"group_by": ["g"], "aggs": {"a": "sum"}, "filters": [{"id": "c", "name": "f"}], "columns": ["c"],
              "sort_by": [{"name": "s"}, "plain"]}
    assert column_names(spec, params) == ["g", "a", "f", "c", "s", "plain"]
    assert column_names(OperatorSpec("y"), {}) == []


def test_apply_kinds_keeps_node_identity():
    node = Node("s", "python", "t", 0, {"operator": "summary_stats", "params": {}}, ())
    plain = Node("p", "python", "t", 1, {"operator": "custom", "params": {}}, ())
    from dag_engine.model import Dag, Subtask
    dag = Dag((Subtask("t", (node, plain), False),), {n.id: n for n in (node, plain)})
    result = builtin_registry().apply_kinds(dag)
    assert result.nodes["s"].kind == SUMMARY and result.nodes["p"].kind == TABLE
    assert result.subtasks[0].last is result.nodes["p"] and dag.nodes["s"].kind == TABLE


# ---------------------------------------------------------------- python 节点的执行

def lookup_of(**values):
    return lambda ref: values[ref.node_id]


def test_run_python_merges_inputs_and_resolves_refs(sales):
    other = pd.DataFrame({"region": ["east"], "name": ["华东"]})
    params = {"filters": [{"id": "c", "name": "name", "operator": "eq", "values": ["${tag.value}"]}]}
    lookup = lookup_of(tag="华东")
    result = run_python("filter_sort", [sales, other], {"how": "inner", "on": ["region"]}, params,
                        lookup=lookup, registry=builtin_registry(), max_table_rows=100)
    assert result["amount"].tolist() == [10, 30]


def test_run_python_errors(sales):
    settings = {"lookup": lambda ref: None, "registry": builtin_registry(), "max_table_rows": 10}
    with pytest.raises(DagError) as info:
        run_python("filter_sort", [], None, {}, **settings)
    assert info.value.code == "NO_INPUT"
    with pytest.raises(DagError) as info:
        run_python("filter_sort", [sales, {"a": 1}], None, {}, **settings)
    assert info.value.code == "INPUT_KIND"
    with pytest.raises(DagError) as info:
        run_python("filter_sort", [sales, sales], None, {}, **settings)
    assert info.value.code == "MERGE"
    with pytest.raises(DagError) as info:
        run_python("filter_sort", [sales], None, {}, **{**settings, "max_table_rows": 2})
    assert info.value.code == "ROW_LIMIT"


# ---------------------------------------------------------------- 条件表达式

def test_parse_and_eval_criteria():
    tree = parse_criteria("a and (b or not c)", ["a", "b", "c"])
    assert eval_tree(tree, lambda cid: cid, lambda op, parts: f"{op}({','.join(parts)})", lambda item: f"!{item}") == "and(a,or(b,!c))"


def test_parse_criteria_defaults_and_errors():
    assert parse_criteria(None, ["a"]) == ("id", "a") and parse_criteria(None, []) is None
    assert parse_criteria("", ["a"]) == ("id", "a")
    assert parse_criteria(None, []) is None
    for text, ids in (("a b", ["a", "b"]), ("a and z", ["a"]), ("a and", ["a"]), ("(a", ["a"]), ("a)", ["a"]), ("a and or", ["a"])):
        with pytest.raises(DagError) as info:
            parse_criteria(text, ids)
        assert info.value.code == "DSL_CRITERIA"


# ---------------------------------------------------------------- 多个输入的合并

def test_merge_tables():
    left = pd.DataFrame({"k": [1, 2], "a": [1, 2]})
    right = pd.DataFrame({"k": [2, 3], "b": [2, 3]})
    assert merge_tables([left], None) is left
    assert merge_tables([left, right], {"how": "inner", "on": ["k"]})["b"].tolist() == [2]
    assert len(merge_tables([left, right], {"how": "left", "on": ["k"]})) == 2
    assert len(merge_tables([left, right], {"how": "right", "on": ["k"]})) == 2
    assert len(merge_tables([left, right], {"how": "outer", "on": ["k"]})) == 3
    assert len(merge_tables([left, right], {"how": "cross"})) == 4
    assert len(merge_tables([left, right], {"how": "concat"})) == 4
    with pytest.raises(DagError):
        merge_tables([], None)
    with pytest.raises(DagError):
        merge_tables([left, right], None)
    with pytest.raises(DagError) as info:
        merge_tables([left, right], {"how": "inner", "on": ["missing"]})
    assert info.value.code == "MISSING_COLUMN" and info.value.rule == "V4"


def test_ref_paths():
    assert Ref("a").output_name == "data" and Ref("a", ("x", "y")).output_name == "y" and str(Ref("a", ("x",))) == "${a.x}"
