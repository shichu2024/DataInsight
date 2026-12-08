from __future__ import annotations

import pytest

from conftest import base_dag, mutate, rules_of
from dag_engine.errors import DslError
from dag_engine.dsl.parser import parse_dsl
from dag_engine.dsl.refs import find_refs, parse_ref, resolve_value
from dag_engine.model import TABLE
from dag_engine.model import Ref


# ---------------------------------------------------------------- 引用占位符

@pytest.mark.parametrize("text, expected", [
    ("${sales}", ("sales", ())),
    ("${kpi.data.users}", ("kpi", ("data", "users"))),
    (" ${a} ", ("a", ())),
])
def test_parse_ref(text, expected):
    assert parse_ref(text) == Ref(*expected)


@pytest.mark.parametrize("text", ["sales", "$sales", "${}", "${1a}", "${a..b}", "$a", 3])
def test_parse_ref_rejects_bad_syntax(text):
    with pytest.raises(DslError) as exc:
        parse_ref(text)
    assert exc.value.code == "DSL_REF_SYNTAX"


def test_find_refs_walks_nested_values():
    value = {"range": "${kpi.data.users}", "list": ["x", "${a}"], "n": 1, "inner": {"q": "prefix ${b.c}"}}
    assert [(r.node_id, r.path) for r in find_refs(value)] == [("kpi", ("data", "users")), ("a", ()), ("b", ("c",))]


def test_resolve_whole_placeholder_returns_object():
    table = object()
    assert resolve_value("${sales}", lambda ref: table if ref.node_id == "sales" else None) is table


def test_resolve_embedded_placeholder_returns_text():
    out = resolve_value({"q": "top ${n} of ${name}", "list": ["${n}"]}, lambda ref: {"n": 5, "name": "x"}[ref.node_id])
    assert out == {"q": "top 5 of x", "list": [5]}


def test_resolve_without_placeholders_is_identity():
    assert resolve_value({"a": [1, "two", None, True]}, lambda ref: pytest.fail("不应调用")) == {"a": [1, "two", None, True]}


# ---------------------------------------------------------------- 解析器

def test_parse_full_example():
    dag = parse_dsl(base_dag())
    assert [s.name for s in dag.subtasks] == ["subTask1", "subTask2"]
    assert dag.sink.id == "out"
    assert dag.nodes["by_region"].inputs[0].node_id == "sales"
    assert dag.nodes["sales"].kind == TABLE


def test_parse_pipeline_subtask():
    dag = parse_dsl({"p": {"pipeline": True, "nodes": [{"id": "a", "type": "file", "params": {"path": "data/a.csv"}}]},
                     "s": [{"id": "o", "type": "sink", "outputs": ["data"], "inputs": [{"ref": "${a}"}]}]})
    assert dag.subtasks[0].pipeline is True
    assert dag.subtasks[1].pipeline is False


@pytest.mark.parametrize("source", ["not json", "", "[1, 2]", '{"a": {}}', '{"a": {"pipeline": "yes", "nodes": []}}',
                                      '{"a": []}', '{"": []}', '{"a": [{"id": "x"}]}'])
def test_parse_rejects_bad_structure(source):
    with pytest.raises(DslError):
        parse_dsl(source)


@pytest.mark.parametrize("path, value, rule", [
    (("subTask1", 0, "type"), "view", "V2"),                      # V2
    (("subTask2", 1, "id"), "sales", "V1"),                       # V1
    (("subTask1", 0, "extra"), 1, "STRUCT"),
    (("subTask1", 0, "params"), ..., "STRUCT"),
    (("subTask1", 0, "params", "columns"), "region", "STRUCT"),
    (("subTask1", 0, "params", "timeRange", "start"), ..., "STRUCT"),
    (("subTask1", 0, "params", "table"), "", "STRUCT"),
    (("subTask1", 0, "inputs"), [], "STRUCT"),
    (("subTask2", 0, "operator"), "", "STRUCT"),
    (("subTask2", 0, "inputs"), [{"ref": "sales"}], "V16"),
    (("subTask2", 0, "inputs"), ["${sales}"], "V16"),
    (("subTask2", 0, "inputs"), [{"ref": "${sales}", "x": 1}], "V16"),
    (("subTask2", 2, "outputs"), ["data", "data"], "STRUCT"),
])
def test_parse_rejects_bad_nodes(path, value, rule):
    assert rules_of(mutate(base_dag(), path, value)) == [rule]


@pytest.mark.parametrize("params", [
    {"path": "x.csv", "format": "xlsx"}, {"path": "x.csv", "limit": 0}, {"path": "x.csv", "limit": "5"}, {"path": " "},
])
def test_parse_rejects_bad_file_params(params):
    with pytest.raises(DslError):
        parse_dsl({"a": [{"id": "f", "type": "file", "params": params}]})


@pytest.mark.parametrize("params", [
    {"url": "/x", "method": "DELETE"}, {"url": "/x"}, {"url": "/x", "method": "GET", "body": "text"},
    {"url": "/x", "method": "GET", "columns": ["a", 2]},
])
def test_parse_rejects_bad_api_params(params):
    with pytest.raises(DslError):
        parse_dsl({"a": [{"id": "k", "type": "api", "params": params}]})


def test_error_points_to_node():
    with pytest.raises(DslError) as exc:
        parse_dsl(mutate(base_dag(), ("subTask2", 0, "params"), []))
    assert (exc.value.subtask, exc.value.node_id) == ("subTask2", "by_region")


def test_parse_accepts_string_input_and_keeps_raw():
    import json
    dag = parse_dsl(json.dumps(base_dag()))
    assert dag.nodes["sales"].raw["params"]["table"] == "tbl_sales"
