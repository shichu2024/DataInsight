"""规划器：判断数据来源、识别分析步骤、生成可被引擎校验的 DSL；总结：只根据运行结果下结论。"""

from __future__ import annotations

import re

import pytest

from agent.insight_planner import MAX_STEPS, Step, detect_source, plan_analyses, plan_insight, score_complexity, validate
from agent.insight_summarizer import summarize


# ------------------------------------------------------------------ 数据来源

def test_source_defaults_to_the_warehouse_table():
    source = detect_source("按地区统计销售额")
    assert source == {"type": "sql", "params": {"table": "retail_sales"}}
    assert detect_source("看订单", {"table": "device_kpi"})["params"] == {"table": "device_kpi"}


def test_sql_source_takes_filters_and_time_range_from_context():
    source = detect_source("巡检指标", {"table": "device_kpi", "time_column": "ts", "filters": [{"name": "metric", "operator": "eq", "values": ["in_bps"]}],
                                         "time_range": {"start": "2026-10-01", "end": "2026-10-31"}})
    assert source["params"] == {"table": "device_kpi", "filter": {"conditions": [{"name": "metric", "operator": "eq", "values": ["in_bps"], "id": "c1"}]},
                                "timeRange": {"start": "2026-10-01", "end": "2026-10-31", "timestamp": "ts"}}


def test_recent_words_in_the_question_become_a_time_range():
    params = detect_source("最近30天的订单趋势")["params"]
    assert params["timeRange"]["timestamp"] == "order_date" and set(params["timeRange"]) == {"timestamp", "start"}
    assert re.fullmatch(r"\d{4}-\d{2}-\d{2}", params["timeRange"]["start"])
    assert "timeRange" not in detect_source("按地区统计销售额")["params"]


def test_api_and_file_sources_are_detected_from_the_question_or_context():
    assert detect_source("读取 https://example.com/kpi 后分析") == {"type": "api", "params": {"url": "https://example.com/kpi", "method": "GET"}}
    assert detect_source("分析这个接口", {"url": "/api/demo/device_kpi", "method": "post"})["params"] == {"url": "/api/demo/device_kpi", "method": "POST"}
    assert detect_source("看看 data/demo/kpi.csv 里的异常") == {"type": "file", "params": {"path": "data/demo/kpi.csv"}}
    assert detect_source("分析", {"file_path": "demo/kpi.csv"}) == {"type": "file", "params": {"path": "demo/kpi.csv"}}
    # context 里的来源优先于问题中的线索。
    assert detect_source("读取 https://example.com/kpi", {"file_path": "demo/kpi.csv"})["type"] == "file"


def test_existing_results_are_read_as_a_file():
    assert detect_source("对刚才的结果做下钻") == {"type": "result", "params": {"path": "dag_inputs/latest_result.json"}}
    assert detect_source("分析", {"result_id": "r1", "file_path": "dag_inputs/r1.json"})["params"] == {"path": "dag_inputs/r1.json"}


# ------------------------------------------------------------------ 分析步骤

def test_analyses_keep_their_written_order_and_are_capped():
    assert plan_analyses("巡检一下趋势，再对比上周，找出最高的") == ["proactive_scan", "trend_analyze", "period_compare", "record_extremes"]
    assert plan_analyses("异常 趋势 同比 下钻 关联 预测") == ["anomaly_detect", "trend_analyze", "period_compare", "drilldown", "correlation"]
    assert len(plan_analyses("异常 趋势 同比 下钻 关联 预测")) == MAX_STEPS
    assert plan_analyses("今天天气怎么样") == []


@pytest.mark.parametrize("question, level", [("按地区统计", "L0"), ("趋势和同比", "L1"), ("为什么趋势异常", "L2"), ("为什么趋势异常，对比上周", "L3")])
def test_complexity_level(question, level):
    assert score_complexity(question, plan_analyses(question), "sql")[1] == level


# ------------------------------------------------------------------ 规划结果与 DSL

def test_plan_builds_a_dsl_the_engine_accepts(engine):
    plan = plan_insight("按地区统计销售额并找出最高的地区")
    assert plan.level == "L0" and plan.source["type"] == "sql" and plan.validation == []
    assert [step.operator for step in plan.steps] == ["groupby_agg", "filter_sort"]
    assert plan.steps[0].params == {"group_by": ["region"], "aggs": {"revenue": "sum"}}
    assert plan.steps[1].params["limit"] == 10 and plan.steps[1].params["sort_by"] == [{"name": "revenue", "desc": True}]
    assert set(plan.dsl) == {"取数", "分析"} and plan.dsl["取数"][0]["id"] == "src"
    nodes = {node["id"]: node for node in plan.dsl["分析"]}
    # 取极值接在分组之后，取的是汇总后的最高地区，而不是订单明细里的某一行。
    assert nodes["s1"]["inputs"] == [{"ref": "${src}"}] and nodes["s2"]["inputs"] == [{"ref": "${s1}"}]
    assert nodes["out"]["outputs"] == ["data"] and nodes["out"]["inputs"] == [{"ref": "${s2}"}]
    assert engine.validate(plan.dsl, name=plan.task_id)["ok"] is True
    result = engine.run(plan.dsl, name=plan.task_id)
    assert result["status"] == "succeeded" and result["outputs"]["data"]["rows"] == 3


def test_plan_uses_context_columns_and_filters(engine):
    plan = plan_insight("巡检设备指标", {"table": "device_kpi", "value_column": "value", "time_column": "ts",
                                             "dimension": "device_id", "filters": [{"name": "metric", "operator": "eq", "values": ["in_bps"]}],
                                             "time_range": {"start": "2026-10-01", "end": "2026-10-31"}})
    assert plan.source["params"]["filter"]["conditions"][0]["values"] == ["in_bps"]
    assert plan.source["params"]["timeRange"] == {"start": "2026-10-01", "end": "2026-10-31", "timestamp": "ts"}
    assert [step.operator for step in plan.steps] == ["summary_stats"]
    assert plan.steps[0].params == {"columns": ["value"]}
    assert engine.validate(plan.dsl, name=plan.task_id)["ok"] is True


@pytest.mark.parametrize("question, dimension", [("按渠道汇总销售额", "channel"), ("各品类的利润占比", "category"), ("每个负责人的销售额", "manager"),
                                                 ("销售额分布", "region")])
def test_dimension_is_read_from_the_question(question, dimension):
    plan = plan_insight(question)
    assert plan.steps[0].params["group_by"] == [dimension]


def test_time_based_steps_group_by_the_time_column():
    plan = plan_insight("订单金额的月度趋势", {"value_column": "profit"})
    step = plan.steps[0]
    assert step.operator == "groupby_agg" and step.params == {"group_by": ["order_date"], "aggs": {"profit": ["sum", "mean"]}}


def test_steps_without_a_table_output_still_produce_outputs(engine):
    plan = plan_insight("巡检设备指标")
    assert [step.operator for step in plan.steps] == ["summary_stats"]
    assert plan.dsl["分析"][-1]["outputs"] == ["chart", "text"]
    assert plan.dsl["分析"][-1]["inputs"] == [{"ref": "${s1.chart}"}, {"ref": "${s1.text}"}]
    assert engine.run(plan.dsl)["outputs"].keys() == {"chart", "text"}


def test_unknown_question_only_reads_the_source_and_says_so(engine):
    plan = plan_insight("今天天气怎么样")
    assert plan.steps == [] and plan.dsl["分析"][-1]["inputs"] == [{"ref": "${src}"}]
    assert plan.validation == ["没有识别出要做的分析，规划只读取数据源"]
    assert engine.run(plan.dsl)["status"] == "succeeded"


def test_validation_names_what_is_missing(engine):
    assert validate(plan_insight("巡检", {"result_id": "r1"}))[0].startswith("已有的查询结果需要先通过 /api/dag/inputs 保存")
    assert validate(plan_insight("看看这个文件", {"file_path": "demo/kpi.csv"})) == ["没有识别出要做的分析，规划只读取数据源"]


def test_task_ids_are_unique_and_the_plan_serialises():
    first, second = plan_insight("趋势"), plan_insight("趋势")
    assert first.task_id != second.task_id and re.fullmatch(r"ins_\d{8}_\d{6}_[0-9a-f]{4}", first.task_id)
    data = first.to_dict()
    assert data["steps"][0] == {"id": "s1", "goal": "按时间汇总指标，观察它的变化", "operator": "groupby_agg", "params": data["steps"][0]["params"]}
    assert "DAG 引擎校验" in data["rationale"] and Step("s1", "g", "groupby_agg").params == {}


# ------------------------------------------------------------------ 总结

def _result(**changes) -> dict:
    result = {"status": "succeeded", "run_id": "run_1", "elapsed_ms": 12, "route": {"engine": "local"}, "error": None,
              "outputs": {"data": {"kind": "table", "name": "data", "rows": 2, "location": "run_1/data.csv",
                                   "preview": [{"region": "华东", "revenue": 300.0, "is_refund": 0}, {"region": "华北", "revenue": 200.0, "is_refund": 1}]},
                          "text": {"kind": "object", "name": "text", "location": "run_1/text.json", "value": "华东最高"}}}
    return {**result, **changes}


def test_summary_reports_the_top_row_by_the_measure_not_by_a_flag_column():
    summary = summarize({"level": "L1", "steps": [1, 2], "source": {"type": "sql"}}, _result())
    assert summary["headline"] == "L1 分析完成：基于 sql 数据执行 2 个分析步骤，返回 2 行结果。"
    assert summary["confidence"] == 0.8
    assert summary["findings"][0] == {"title": "华东 的 revenue 最高", "summary": "华东 的 revenue 为 300.00",
                                      "evidence": ["region=华东", "revenue=300.0"], "severity": "info"}
    assert summary["findings"][1]["summary"] == "华东最高"
    assert summary["evidence"][0] == {"type": "output", "name": "data", "kind": "table", "rows": 2, "location": "run_1/data.csv"}
    assert summary["execution"] == {"status": "succeeded", "engine": "local", "run_id": "run_1", "row_count": 2, "elapsed_ms": 12, "error": None}


def test_summary_explains_failures_and_empty_results():
    error = {"code": "MISSING_COLUMN", "node_id": "s1", "message": "列不存在"}
    failed = summarize(None, _result(status="failed", error=error, outputs={}))
    assert failed["headline"] == "分析没有完成：列不存在" and failed["confidence"] == 0.2
    assert failed["evidence"] == [{"type": "error", "code": "MISSING_COLUMN", "node": "s1", "message": "列不存在"}]
    assert failed["recommendations"] == ["按错误提示修正 DSL 中对应的节点后重新运行。"]

    empty = summarize({}, _result(outputs={"data": {"kind": "table", "rows": 0, "preview": []}}))
    assert "结果为空" in empty["headline"] and empty["confidence"] == 0.3 and "过滤条件" in empty["recommendations"][0]

    stats_only = summarize({}, _result(outputs={"text": {"kind": "object", "location": "l"}}))
    assert "不含表格" in stats_only["headline"] and stats_only["confidence"] == 0.7
    assert summarize({}, _result())["recommendations"] == ["结合业务口径核对占比最大的对象，再决定是否下钻。"]
