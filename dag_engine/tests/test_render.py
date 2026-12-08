"""字符 DAG 图、引擎结构图、执行上下文、事件、错误对象（R5、R8）。"""

import time

import pandas as pd
import pytest

from dag_engine.dsl.parser import parse_dsl
from dag_engine.errors import DagError, ExecutionError, NodeError, RouteError, UnsupportedNode, ValidationError
from dag_engine.model import Ref
from dag_engine.render.architecture import render_architecture
from dag_engine.render.ascii import STATUS_MARKS, _DIRS, _GLYPHS, _merge, display_width, layout, render_ascii
from dag_engine.runtime.context import (EventEmitter, ExecutionContext, check_size, deref, elapsed_ms, merge_tables, new_run_id,
                                        summarize, temp_name)

from conftest import base_dag, local_dsl

BOX_CHARS = "─│┌┐└┘►╔╗╚╝═║├┤┬┴┼"


def branch_dag():
    """两个数据源合并到一个节点：节点分占两行，连线要跨行。"""
    return {"t": [{"id": "a", "type": "sql", "params": {"table": "tbl_sales"}},
                  {"id": "b", "type": "file", "params": {"path": "data/a.csv"}},
                  {"id": "m", "type": "python", "operator": "filter_sort", "inputs": [{"ref": "${a}"}, {"ref": "${b}"}],
                   "merge": {"how": "concat"}, "params": {"limit": 5}},
                  {"id": "out", "type": "sink", "outputs": ["data"], "inputs": [{"ref": "${m}"}]}]}


# ---------------------------------------------------------------- 字符 DAG 图

def test_layout_puts_each_node_in_a_column_and_a_row():
    lay = layout(parse_dsl(base_dag()))
    assert lay.positions["sales"].layer == 0 and lay.positions["by_region"].layer == 1
    assert lay.positions["stats"].layer == 2 and lay.positions["out"].layer == 3
    assert {position.row for position in lay.positions.values()} == {0}
    assert lay.edges == (("sales", "by_region", ""), ("by_region", "stats", ""), ("by_region", "out", ""), ("stats", "out", "chart"))
    lay = layout(parse_dsl(branch_dag()))
    assert [(lay.positions[name].layer, lay.positions[name].row) for name in ("a", "b", "m", "out")] == [(0, 0), (0, 1), (1, 0), (2, 0)]


def test_graph_lists_nodes_subtasks_and_references():
    graph = render_ascii(parse_dsl(base_dag()), title="销售")
    lines = graph.split("\n")
    assert lines[0] == "DAG「销售」：4 个节点，4 条引用，2 个子任务"
    assert lines[1:3] == ["  T1 subTask1：sales", "  T2 subTask2：by_region → stats → out"]
    assert lines[-1] == "  引用：sales → by_region；by_region → stats；by_region → out；stats.chart → out"
    body = "\n".join(lines[3:-1])
    assert "T1 sales" in body and "T2 by_region" in body and "groupby_agg" in body and "sql" in body
    assert "╔" in body and "T2 out" in body            # sink 用双线框
    assert ".." in body and "状态：" not in graph      # 没有给出状态时不显示图例


def test_graph_marks_status_on_each_node():
    dag = parse_dsl(local_dsl())
    graph = render_ascii(dag, statuses={"sales": "ok", "by_region": "running", "out": "failed"}, engine="local", title="实时")
    assert "OK" in graph and ">>" in graph and "!!" in graph
    assert graph.split("\n")[0].endswith("，执行器 local") and "状态：.. 未开始" in graph
    assert set(STATUS_MARKS) == {"pending", "running", "ok", "failed", "skipped"}
    unknown = render_ascii(dag, statuses={"sales": "unknown"}).split("\n  状态")[0]   # 未知的状态按未开始处理
    assert "T1 sales" in unknown and ".." in unknown


def test_graph_draws_wires_across_rows_and_supports_ascii():
    graph = render_ascii(parse_dsl(branch_dag()))
    assert graph.count("►") == 2 and "┐" in graph and "└" in graph     # 两条进入 m 的连线共用一个箭头
    ascii_graph = render_ascii(parse_dsl(branch_dag()), style="ascii")
    assert not any(ch in ascii_graph for ch in BOX_CHARS) and ascii_graph.count(">") == 2
    assert "T1 a" in ascii_graph and "T1 b" in ascii_graph


@pytest.mark.parametrize("text, width", [("abc", 3), ("中文", 4), ("a中", 3), ("é", 1), ("", 0)])
def test_display_width(text, width):
    assert display_width(text) == width


def test_merge_combines_wire_directions():
    assert _merge(" ", "│") == "│" and _merge("│", " ") == "│" and _merge("─", "─") == "─"
    assert _merge("─", "│") == "┼" and _merge("│", "─") == "┼"
    assert _merge("┌", "│") == "├" and _merge("─", "►") == "►" and _merge("►", "─") == "►"
    assert _merge("┌", "┐") == "┬" and _merge("┐", "┘") == "┤" and _merge("└", "┘") == "┴"


def test_every_wire_glyph_has_its_own_directions():
    # 两个字符对应同一组方向时，查表结果取决于字典遍历顺序，画出来的连线会时对时错。
    directions = [_DIRS[glyph] for glyph in "┼├┤┴┬│─┌┐└┘"]
    assert len(set(directions)) == len(directions)
    assert all(_GLYPHS[_DIRS[glyph]] == glyph for glyph in "┼├┤┴┬│─┌┐└┘")


def test_architecture_diagram():
    diagram = render_architecture()
    assert diagram.startswith("逻辑 DAG 引擎") and "QE 执行器" in diagram and "Spark 执行器" in diagram
    ascii_diagram = render_architecture("ascii")
    assert "▼" not in ascii_diagram and "v" in ascii_diagram and "─" not in ascii_diagram


# ---------------------------------------------------------------- 执行上下文

def test_context_releases_outputs_nobody_needs():
    dag = parse_dsl(base_dag())
    ctx = ExecutionContext(dag)
    for node_id in ("sales", "by_region", "stats"):
        ctx.put(node_id, {"value": node_id})
    assert len(ctx) == 3 and "sales" in ctx
    ctx.consume("by_region")                 # by_region 取用了 sales，sales 再没有下游
    assert "sales" not in ctx and len(ctx) == 2
    ctx.consume("out")
    assert "stats" not in ctx                 # out 取用了 by_region 和 stats.chart
    assert ctx.get(Ref("by_region")) == {"value": "by_region"}
    ctx.consume("stats")
    assert len(ctx) == 0                      # by_region 的下游都取用过了
    ctx.consume("stats")                      # 重复调用不会出错
    assert len(ctx) == 0
    with pytest.raises(DagError) as info:
        ctx.get(Ref("sales"))
    assert info.value.code == "REF_UNAVAILABLE"


def test_deref_walks_the_path():
    assert deref(Ref("a"), 5) == 5
    assert deref(Ref("a", ("chart", "type")), {"chart": {"type": "bar"}}) == "bar"
    frame = pd.DataFrame({"a": [1]})
    assert deref(Ref("a", ("data",)), frame) is frame       # 表的 data 路径被跳过
    with pytest.raises(DagError) as info:
        deref(Ref("a", ("chart", "nope")), {"chart": {}})
    assert info.value.code == "REF_PATH" and "'nope'" in info.value.message
    for value, path in ((5, ("x",)), (frame, ("x",))):
        with pytest.raises(DagError) as info:
            deref(Ref("a", path), value)
        assert "'x'" in info.value.message and "DataFrame" in info.value.message or type(value).__name__ in info.value.message


def test_check_size_and_summary():
    check_size(pd.DataFrame({"a": [1]}), 1)
    check_size({"a": 1}, 0)
    with pytest.raises(DagError) as info:
        check_size(pd.DataFrame({"a": [1, 2]}), 1)
    assert info.value.code == "ROW_LIMIT"
    assert summarize(pd.DataFrame({"a": [1]})) == {"rows": 1, "columns": ["a"]}
    assert summarize({"a": 1}) == {"keys": ["a"]} and summarize(5) == {"type": "int"}


def test_event_emitter_numbers_events_and_survives_bad_listeners():
    seen = []

    def listener(event):
        seen.append(event.type)
        if event.type == "boom":
            raise ValueError("listener")
    emitter = EventEmitter(on_event=listener)
    first = emitter.emit("node_start", subtask="s", node_id="n")
    second = emitter.emit("boom")
    assert (first.seq, second.seq) == (0, 1) and seen == ["node_start", "boom"]
    assert first.to_dict() == {"seq": 0, "type": "node_start", "time": first.time, "subtask": "s", "node_id": "n", "data": {}}
    assert second.subtask is None and EventEmitter().emit("x").data == {}


def test_small_helpers():
    first, second = new_run_id(), new_run_id()
    assert first.startswith("run_") and first != second and len(first.split("_")) == 5   # run、日期、时间、进程号、序号
    assert temp_name("t") != temp_name("t") and elapsed_ms(time.perf_counter() - 1) >= 900


def test_merge_tables_rejects_bad_requests():
    left = pd.DataFrame({"k": [1]})
    with pytest.raises(DagError) as info:
        merge_tables([left, left], {"how": "inner", "on": ["nope"]})
    assert info.value.code == "MISSING_COLUMN"
    with pytest.raises(DagError) as info:
        merge_tables([left, left], {"how": "sideways"})
    assert info.value.code == "MERGE"
    with pytest.raises(DagError) as info:
        merge_tables([], None)
    assert info.value.code == "MERGE"


# ---------------------------------------------------------------- 错误对象

def test_error_objects():
    error = DagError("出错了", code="X", node_id="n", subtask="s", rule="V4")
    assert str(error) == "[X] (s, n, V4) 出错了" and DagError("x").where() == "" and DagError("x").code == "DAG_ERROR"
    assert error.to_dict() == {"code": "X", "message": "出错了", "subtask": "s", "node_id": "n", "rule": "V4"}
    violations = [{"rule": f"V{index}", "message": f"m{index}", "node_id": None, "subtask": None} for index in range(1, 8)]
    failed = ValidationError(violations)
    assert failed.violations == violations and "等共 7 项" in failed.message and failed.to_dict()["violations"] == violations
    cause = ValueError("root")
    node = NodeError("boom", node_id="n", subtask="s", cause=cause)
    assert node.__cause__ is cause and node.code == "NODE_FAILED"
    assert UnsupportedNode("no").code == "UNSUPPORTED_NODE" and RouteError("no").code == "NO_EXECUTOR"
    wrapped = ExecutionError(node)
    assert (wrapped.code, wrapped.node_id, wrapped.subtask, wrapped.violations) == ("NODE_FAILED", "n", "s", [])
    assert ExecutionError(failed).violations == violations and ExecutionError(failed).code == "DSL_VALIDATION_FAILED"
