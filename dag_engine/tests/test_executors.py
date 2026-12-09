"""三个执行器的执行流程、事件，以及失败时报告的位置（R9、R10）。"""

import pytest

from dag_engine.clients.pipeline_manager import NullSync
from dag_engine.errors import DagError, ExecutionError
from dag_engine.executors.local import LocalExecutor
from dag_engine.executors.qe import QeExecutor
from dag_engine.executors.spark import SparkExecutor
from dag_engine.dsl.parser import parse_dsl
from dag_engine.runtime.context import EventEmitter

from conftest import local_dsl, make_config, mutate, sales_dsl, spark_dsl

SINK = {"id": "out", "type": "sink", "outputs": ["data"], "inputs": [{"ref": "${NODE}"}]}


def execute(dsl, config, executor, emitter=None):
    """用指定的执行器执行一个 DSL，返回 sink 的输出和事件。"""
    emitter = emitter if emitter is not None else EventEmitter()
    return executor(config).run(parse_dsl(dsl), emitter, run_id="run_test"), emitter


def types(emitter):
    return [(event.type, event.node_id) for event in emitter.events]


def test_qe_executor_writes_to_the_hdfs_store(workspace):
    outputs, emitter = execute(sales_dsl(), make_config(workspace), QeExecutor)
    assert types(emitter) == [
        ("subtask_start", None), ("node_start", "sales"), ("node_detail", "sales"), ("node_ok", "sales"), ("subtask_end", None),
        ("subtask_start", None), ("node_start", "out"), ("node_ok", "out"), ("subtask_end", None)]
    assert outputs["data"].location == "run_test/data.csv" and outputs["data"].rows == 3
    assert (workspace / "out" / "hdfs" / "run_test" / "data.csv").is_file()
    assert emitter.events[2].data["sql"] == 'SELECT * FROM "fact"' and emitter.events[2].subtask == "load"


def test_local_executor_runs_every_node_in_order(workspace):
    outputs, emitter = execute(local_dsl(), make_config(workspace), LocalExecutor)
    assert types(emitter) == [
        ("subtask_start", None), ("node_start", "sales"), ("node_detail", "sales"), ("node_ok", "sales"), ("subtask_end", None),
        ("subtask_start", None), ("node_start", "by_region"), ("node_ok", "by_region"),
        ("node_start", "out"), ("node_ok", "out"), ("subtask_end", None)]
    subtasks = [(event.subtask, event.data) for event in emitter.events if event.type == "subtask_start"]
    assert [name for name, _ in subtasks] == ["load", "analyze"] and subtasks[0][1] == {"pipeline": False}
    data = outputs["data"]
    assert (data.name, data.kind, data.location, data.rows, data.columns) == ("data", "table", "run_test/data.csv", 2, ["region", "amount"])
    assert data.preview == [{"region": "east", "amount": 40}, {"region": "west", "amount": 20}]
    assert (workspace / "out" / "hofs" / "run_test" / "data.csv").is_file()
    assert set(data.to_dict()) == {"name", "kind", "location", "rows", "columns", "preview"}
    assert [event.data.get("rows") for event in emitter.events if event.type == "node_ok"] == [3, 2, None]
    assert all("elapsed_ms" in event.data for event in emitter.events if event.type in ("node_ok", "node_error"))


def test_sql_node_reports_warnings_and_sql(workspace):
    dsl = mutate(local_dsl(), ("load", 0, "params"),
                 {"table": "tbl_sales", "dataGranularity": "15m",
                  "timeRange": {"timestamp": "time_id", "start": "2026-12-08", "end": "2026-12-01"}})
    _, emitter = execute(dsl, make_config(workspace), LocalExecutor)
    warnings = [event.data["message"] for event in emitter.events if event.type == "node_warning"]
    assert len(warnings) == 2 and any("对调" in text for text in warnings)
    detail = next(event for event in emitter.events if event.type == "node_detail")
    assert detail.subtask == "load" and '"time_id" BETWEEN \'2026-12-01\' AND \'2026-12-08\'' in detail.data["sql"]


def test_sql_nodes_tell_qe_the_data_source_and_granularity(workspace):
    """sql 节点取数时把逻辑表名和数据粒度作为 routingPolicy 交给 QE；多表关联的节点每张表各交一次。"""
    calls = []
    inner = make_config(workspace).qe

    class Recording:
        name = "recording"

        def execute(self, sql, *, max_rows, routing=None):
            calls.append(routing)
            return inner.execute(sql, max_rows=max_rows)

        def estimate(self, sql):
            return 0

    dsl = mutate(local_dsl(), ("load", 0, "params"), {"table": "tbl_sales", "dataGranularity": "15m"})
    execute(dsl, make_config(workspace, qe=Recording()), LocalExecutor)
    execute(spark_dsl(), make_config(workspace, qe=Recording()), SparkExecutor)
    assert calls == [[{"dataSourceName": "tbl_sales", "dataGranularity": "15m"}], [{"dataSourceName": "tbl_sales"}],
                     [{"dataSourceName": "dim_region"}]]


def test_missing_clients_are_reported_at_the_node(workspace):
    file_dsl = {"s": [{"id": "f", "type": "file", "params": {"path": "data/input.csv"}}, dict(SINK, inputs=[{"ref": "${f}"}])]}
    with pytest.raises(ExecutionError) as info:
        execute(file_dsl, make_config(workspace, files=None), LocalExecutor)
    assert (info.value.code, info.value.node_id, info.value.subtask) == ("FILE_UNAVAILABLE", "f", "s")
    assert isinstance(info.value.__cause__, DagError)
    api_dsl = {"s": [{"id": "a", "type": "api", "params": {"url": "/api/demo/rows", "method": "GET"}}, dict(SINK, inputs=[{"ref": "${a}"}])]}
    with pytest.raises(ExecutionError) as info:
        execute(api_dsl, make_config(workspace, api=None), LocalExecutor)
    assert (info.value.code, info.value.node_id) == ("API_UNAVAILABLE", "a")


def test_file_and_api_nodes_read_tables(workspace):
    dsl = {"s": [{"id": "f", "type": "file", "params": {"path": "data/input.csv"}},
                 {"id": "a", "type": "api", "params": {"url": "/api/demo/rows", "method": "GET", "columns": ["region", "amount"]}},
                 {"id": "m", "type": "python", "operator": "filter_sort", "inputs": [{"ref": "${f}"}, {"ref": "${a}"}],
                  "merge": {"how": "concat"}, "params": {"limit": 10}},
                 dict(SINK, inputs=[{"ref": "${m}"}])]}
    outputs, _ = execute(dsl, make_config(workspace), LocalExecutor)
    assert outputs["data"].rows == 3 and outputs["data"].preview[2] == {"region": "east", "amount": 7}


def test_sink_writes_table_and_object_outputs(workspace):
    dsl = {"t": [{"id": "src", "type": "sql", "params": {"table": "tbl_sales"}},
                 {"id": "s", "type": "python", "operator": "summary_stats", "inputs": [{"ref": "${src}"}], "params": {"columns": ["amount"]}},
                 {"id": "out", "type": "sink", "outputs": ["data", "chart", "text"],
                  "inputs": [{"ref": "${src}"}, {"ref": "${s.chart}"}, {"ref": "${s.text}"}]}]}
    outputs, _ = execute(dsl, make_config(workspace), LocalExecutor)
    assert [(output.name, output.kind) for output in outputs.values()] == [("data", "table"), ("chart", "object"), ("text", "object")]
    assert outputs["chart"].location == "run_test/chart.json" and outputs["chart"].preview is None
    assert outputs["text"].value.startswith("共统计") and outputs["data"].rows == 3
    assert (workspace / "out" / "hofs" / "run_test" / "text.json").is_file()


def test_unsupported_nodes_report_which_node_failed(workspace):
    config = make_config(workspace)
    for dsl, executor, node_id in ((local_dsl(), QeExecutor, "by_region"), (spark_dsl(), LocalExecutor, "joined")):
        with pytest.raises(ExecutionError) as info:
            execute(dsl, config, executor)
        assert (info.value.code, info.value.node_id) == ("UNSUPPORTED_NODE", node_id)
    join = {"id": "j", "type": "sql", "params": {"table": ["tbl_sales", "dim_region"], "joins": [{"on": [["tbl_sales.region", "dim_region.region"]]}]}}
    with pytest.raises(ExecutionError) as info:
        execute({"s": [join, dict(SINK, inputs=[{"ref": "${j}"}])]}, config, LocalExecutor)
    assert info.value.code == "UNSUPPORTED_NODE" and "多张逻辑表" in info.value.message


def test_a_failing_node_stops_the_run_with_its_position(workspace):
    bad = mutate(sales_dsl(), ("load", 0, "params"), {"table": "no_such_table"})
    emitter = EventEmitter()
    with pytest.raises(ExecutionError) as info:
        execute(bad, make_config(workspace), QeExecutor, emitter)
    assert (info.value.code, info.value.node_id, info.value.subtask) == ("QE_FAILED", "sales", "load")
    assert "no such table" in info.value.message and str(info.value).startswith("[QE_FAILED] (load, sales)")
    error = emitter.events[-1]
    assert (error.type, error.node_id, error.data["code"]) == ("node_error", "sales", "QE_FAILED")
    assert not (workspace / "out" / "hdfs").exists()


def test_row_limit_and_unexpected_errors(workspace):
    with pytest.raises(ExecutionError) as info:
        execute(sales_dsl(), make_config(workspace, max_table_rows=2), QeExecutor)
    assert (info.value.code, info.value.node_id) == ("ROW_LIMIT", "sales")

    class Broken:
        name = "broken"

        def execute(self, sql, *, max_rows, routing=None):
            raise RuntimeError("disk on fire")

        def estimate(self, sql):
            return 0
    config = make_config(workspace, qe=Broken())
    emitter = EventEmitter()
    with pytest.raises(ExecutionError) as info:
        execute(sales_dsl(), config, LocalExecutor, emitter)
    assert info.value.code == "NODE_FAILED" and info.value.message == "RuntimeError: disk on fire"
    assert isinstance(info.value.__cause__, RuntimeError)
    assert emitter.events[-1].data["code"] == "NODE_FAILED"


# ---------------------------------------------------------------- Spark 执行器

def test_spark_executor_prepares_datasets_and_runs_the_pipeline(workspace):
    config = make_config(workspace)
    outputs, emitter = execute(spark_dsl(), config, SparkExecutor)
    uploads = [(event.data["dataset"], event.data["rows"]) for event in emitter.events if event.type == "dataset_upload"]
    assert uploads == [("joined__1", 3), ("joined__2", 2), ("api", 1), ("file", 2)]
    assert config.datasets.names() == ["api", "file", "joined__1", "joined__2"]
    submitted = next(event for event in emitter.events if event.type == "pipeline_submit").data["pipeline"]
    assert submitted["name"] == "dag"
    assert [step["id"] for step in submitted["steps"]] == ["joined", "big", "merged"]
    sql_step = submitted["steps"][0]
    assert sql_step["kind"] == "sql" and sql_step["tables"] == ["joined__1", "joined__2"]
    assert sql_step["sql"] == ('SELECT "t0"."region", "t0"."amount", "t1"."name" FROM "t0" INNER JOIN "t1" '
                               'ON "t0"."region" = "t1"."region"')
    assert submitted["steps"][1]["inputs"] == ["${joined}"] and submitted["steps"][1]["kind"] == "operator"
    assert submitted["steps"][2]["merge"] == {"how": "concat"}
    started = [event.node_id for event in emitter.events if event.type == "node_start"]
    # joined 先作为数据源取数，再作为 pipeline 中的 SQL 步骤执行，所以开始两次
    assert started == ["joined", "api", "file", "joined", "big", "merged", "out"]
    assert types(emitter)[-2:] == [("node_ok", "out"), ("subtask_end", None)]
    assert [event.subtask for event in emitter.events if event.type == "subtask_end"] == ["join", "collect"]
    sync = next(event for event in emitter.events if event.type == "sync_done")
    assert sync.data == {"synced": ["data"], "location": str(workspace / "sync" / "run_test")}
    assert outputs["data"].rows == 5 and outputs["data"].location == "run_test/data.csv"
    assert (workspace / "sync" / "run_test" / "data.csv").is_file()
    assert emitter.events[0].data == {"pipeline": True}


def test_spark_executor_needs_pipeline_manager_and_sync(workspace):
    with pytest.raises(DagError) as info:
        execute(spark_dsl(), make_config(workspace, pipelines=None), SparkExecutor)
    assert info.value.code == "PIPELINE_UNAVAILABLE"
    with pytest.raises(ExecutionError) as info:
        execute(spark_dsl(), make_config(workspace, sync=None), SparkExecutor)
    assert (info.value.code, info.value.node_id) == ("SYNC_UNAVAILABLE", "out")
    outputs, emitter = execute(spark_dsl(), make_config(workspace, sync=NullSync()), SparkExecutor)
    assert outputs["data"].rows == 5
    assert next(event for event in emitter.events if event.type == "sync_done").data == {"synced": [], "location": None}


def test_a_failing_pipeline_step_keeps_its_node(workspace):
    dsl = mutate(spark_dsl(), ("join", "nodes", 1, "params"),
                 {"filters": [{"id": "c1", "name": "nope", "operator": "gt", "values": [1]}]})
    emitter = EventEmitter()
    with pytest.raises(ExecutionError) as info:
        execute(dsl, make_config(workspace), SparkExecutor, emitter)
    assert (info.value.code, info.value.node_id, info.value.subtask) == ("MISSING_COLUMN", "big", "join")
    assert emitter.events[-1].type == "node_error" and info.value.rule == "V4"
