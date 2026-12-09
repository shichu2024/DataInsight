"""QE 查询接口的本地替身：按接口的约定校验请求、执行查询、返回结果，以及引擎通过这个接口取数。"""

from __future__ import annotations

import json
import urllib.error
import urllib.request

import pytest

import config
from server import qe_mock
from server.qe_mock import QeMock

SOURCES = frozenset({"retail_sales", "fact_orders"})


@pytest.fixture
def mock(tmp_data) -> QeMock:
    return QeMock(config.WAREHOUSE_DB, SOURCES)


def post(base_url: str, payload) -> tuple[int, dict]:
    query = urllib.request.Request(base_url + qe_mock.URI, data=json.dumps(payload).encode("utf-8"), method="POST",
                                   headers={"Content-Type": "Application/json", "Accept": "Application/json"})
    try:
        with urllib.request.urlopen(query, timeout=10) as response:
            return response.status, json.loads(response.read())
    except urllib.error.HTTPError as error:  # 请求异常时接口返回 500，正文里是 ResponseInfo
        with error:
            return error.code, json.loads(error.read())


# ------------------------------------------------------------------ 正常查询

def test_query_returns_the_documented_shape(mock):
    status, body = mock.handle({"query": "SELECT order_id, revenue FROM fact_orders WHERE revenue > ? ORDER BY order_id",
                                "args": [200], "routingPolicy": [{"dataSourceName": "retail_sales", "dataGranularity": "15m"}],
                                "context": {"limit": 100}})
    assert status == 200 and body["retCode"] == 0 and body["retInfo"] == "SUCCESS" and body["i18nKey"] is None
    data = body["data"]
    assert (data["severity"], data["suggestion"]) == ("NOT_ANALYSED", "Not analysed")
    assert data["columns"] == {"order_id": {"type": "STRING"}, "revenue": {"type": "DOUBLE"}}
    assert data["results"] == [{"order_id": "SO0001", "revenue": 300.0}, {"order_id": "SO0004", "revenue": 300.0},
                               {"order_id": "SO0007", "revenue": 300.0}]
    assert len(data["queryId"]) == 36 and data["marker"] is None


def test_columns_take_their_type_from_the_first_value(mock):
    _, body = mock.handle({"query": "SELECT 1 AS n, 1.5 AS f, 'x' AS s, NULL AS blank, order_id FROM fact_orders LIMIT 1"})
    assert body["data"]["columns"] == {"n": {"type": "BIGINT"}, "f": {"type": "DOUBLE"}, "s": {"type": "STRING"},
                                       "blank": {"type": "NULL"}, "order_id": {"type": "STRING"}}
    assert body["data"]["results"] == [{"n": 1, "f": 1.5, "s": "x", "blank": None, "order_id": "SO0001"}]


def test_results_are_paged_by_limit_and_marker(mock):
    first = mock.handle({"query": "SELECT order_id FROM fact_orders ORDER BY order_id", "context": {"limit": 4}})[1]["data"]
    assert [row["order_id"] for row in first["results"]] == ["SO0001", "SO0002", "SO0003", "SO0004"]
    marker = first["marker"]
    assert len(marker) == 32
    second = mock.handle({"query": "SELECT order_id FROM fact_orders ORDER BY order_id",
                          "context": {"limit": 4, "marker": marker, "queryId": first["queryId"]}})[1]["data"]
    assert [row["order_id"] for row in second["results"]] == ["SO0005", "SO0006", "SO0007", "SO0008"]
    assert second["marker"] != marker and second["queryId"] == first["queryId"]
    last = mock.handle({"query": "SELECT order_id FROM fact_orders ORDER BY order_id",
                        "context": {"limit": 4, "marker": second["marker"]}})[1]["data"]
    assert [row["order_id"] for row in last["results"]] == ["SO0009", "SO9999"] and last["marker"] is None


def test_limit_defaults_to_the_app_setting(mock):
    mock.max_rows = 3
    assert len(mock.handle({"query": "SELECT order_id FROM fact_orders"})[1]["data"]["results"]) == 3
    empty = mock.handle({"query": "SELECT 1 WHERE 1 = 0"})[1]["data"]
    assert empty["results"] == [] and empty["columns"] == {"1": {"type": "NULL"}} and empty["marker"] is None and empty["queryId"]


# ------------------------------------------------------------------ 校验

@pytest.mark.parametrize("payload, ret_code, message", [
    (None, 1001, "JSON 对象"),
    ({}, 1001, "query 是必填的"),
    ({"query": 1}, 1001, "query 是必填的"),
    ({"query": "DELETE FROM fact_orders"}, 1001, "只支持 SELECT"),
    ({"query": "PRAGMA table_info(fact_orders)"}, 1001, "只支持 SELECT"),
    ({"query": "SELECT 1", "context": {"limit": 0}}, 1001, "context.limit 必须是"),
    ({"query": "SELECT 1", "context": {"limit": "10"}}, 1001, "context.limit 必须是"),
    ({"query": "SELECT 1", "context": {"limit": 10 ** 20}}, 1001, "context.limit 必须是"),
    ({"query": "SELECT 1", "context": {"marker": "not-a-marker"}}, 1001, "context.marker"),
    ({"query": "SELECT 1", "args": [1] * 101}, 1001, "args 最多有 100 个成员"),
    ({"query": "SELECT 1", "routingPolicy": {}}, 1001, "routingPolicy 必须是数组"),
    ({"query": "SELECT 1", "routingPolicy": ["x"]}, 1001, "routingPolicy[0] 必须是对象"),
    ({"query": "SELECT 1", "routingPolicy": [{"dataSourceName": "9abc"}]}, 1001, "dataSourceName 不满足规则"),
    ({"query": "SELECT 1", "routingPolicy": [{"dataSourceName": "a" * 129}]}, 1001, "dataSourceName 最多 128 个字符"),
    ({"query": "SELECT 1", "routingPolicy": [{"dataGranularity": "5-min"}]}, 1001, "dataGranularity 不满足规则"),
    ({"query": "SELECT 1", "routingPolicy": [{"timeGranularity": "x" * 8001}]}, 1001, "timeGranularity 最多 8000"),
    ({"query": "SELECT 1", "routingPolicy": [{"routingKey": None, "datasetType": None}]}, 0, ""),
    ({"query": "SELECT 1", "dataSourceVariables": [{"dataSourceName": "retail_sales", "dynamicVariables": {}}] * 51}, 1001,
     "dataSourceVariables 最多有 50 个成员"),
    ({"query": "SELECT 1", "dataSourceVariables": [{"dynamicVariables": {}}]}, 1001, "dataSourceName 是必填的"),
    ({"query": "SELECT 1", "dataSourceVariables": [{"dataSourceName": "retail_sales", "dynamicVariables": "x"}]}, 1001,
     "dynamicVariables 必须是最多 50 个键的对象"),
    ({"query": "SELECT 1", "partitions": [{"dataSourceName": "a b", "partitionSpec": {}}]}, 1001, "不满足规则"),
    ({"query": "SELECT 1", "partitions": [{"dataSourceName": "ds-1", "partitionSpec": {"k": "v"}}]}, 0, ""),
])
def test_requests_are_validated_against_the_documented_rules(mock, payload, ret_code, message):
    status, body = mock.handle(payload)
    assert status == (200 if ret_code == 0 else 500)
    assert body["retCode"] == ret_code and message in body["retInfo"]
    assert body["i18nKey"] == (None if ret_code == 0 else f"qe.mock.{ret_code}")


def test_unknown_data_sources_and_sql_errors_are_reported(mock):
    status, body = mock.handle({"query": "SELECT 1", "routingPolicy": [{"dataSourceName": "no_such_source"}]})
    assert status == 500 and body["retCode"] == 2002 and "no_such_source" in body["retInfo"] and body["data"] is None
    status, body = mock.handle({"query": "SELECT nope FROM fact_orders"})
    assert status == 500 and body["retCode"] == 2001 and "SQL 执行失败" in body["retInfo"]
    status, body = mock.handle({"query": "SELECT * FROM fact_orders", "args": [{"x": 1}]})
    assert status == 500 and body["retCode"] == 2001


def test_a_missing_warehouse_is_a_query_failure(tmp_path):
    status, body = QeMock(tmp_path / "nope.db").handle({"query": "SELECT 1"})
    assert status == 500 and body["retCode"] == 2001 and "数仓文件不存在" in body["retInfo"]


def test_a_broken_request_body_is_reported_in_the_response(mock):
    status, body = mock.handle(None, error="JSON 解析失败")
    assert status == 500 and body["retCode"] == 1001 and body["retInfo"] == "JSON 解析失败"


def test_the_app_service_uses_the_warehouse_and_the_registered_tables(tmp_data):
    service = qe_mock.service()
    assert service.db_path == config.WAREHOUSE_DB and service.max_rows == config.MAX_SQL_ROWS
    assert {"retail_sales", "fact_orders", "customers", "dim_customer", "device_kpi"} <= service.sources
    assert qe_mock.service() is service


# ------------------------------------------------------------------ 通过 HTTP 调用

def test_the_mock_is_served_at_the_documented_uri(base_url):
    status, body = post(base_url, {"query": "SELECT region, channel FROM fact_orders WHERE revenue > ? ORDER BY order_id",
                                   "args": [200], "routingPolicy": [{"dataSourceName": "retail_sales"}], "context": {"limit": 2}})
    assert status == 200 and body["retCode"] == 0
    assert body["data"]["results"] == [{"region": "华东", "channel": "京东"}, {"region": "华北", "channel": "京东"}]
    assert body["data"]["marker"]


def post_raw(base_url: str) -> tuple[int, dict]:
    """发一个正文不是 JSON 的请求。"""
    query = urllib.request.Request(base_url + qe_mock.URI, data=b"{not json", method="POST")
    try:
        with urllib.request.urlopen(query, timeout=10) as response:
            return response.status, json.loads(response.read())
    except urllib.error.HTTPError as error:
        with error:
            return error.code, json.loads(error.read())


def test_errors_over_http_use_status_500_and_response_info(base_url):
    status, body = post(base_url, {"query": "DROP TABLE fact_orders"})
    assert status == 500 and body["retCode"] == 1001 and body["data"] is None
    status, body = post_raw(base_url)
    assert status == 500 and body["retCode"] == 1001 and "JSON" in body["retInfo"]


def test_the_engine_reads_sql_nodes_through_the_qe_interface(base_url, monkeypatch):
    """引擎的 sql 节点通过 QE 接口取数：请求里带着数据源；路由到 Local 时先用一次计数查询估计规模；超过行数上限时报错。"""
    from server import dag_service

    seen = []
    original = qe_mock.QeMock.handle

    def spy(self, payload, *, error=None):
        seen.append(payload)
        return original(self, payload, error=error)

    monkeypatch.setattr(qe_mock.QeMock, "handle", spy)
    engine = dag_service.get_engine()
    assert engine.config.qe.base_url == base_url
    sql = {"id": "sales", "type": "sql", "params": {"table": "retail_sales", "columns": ["region", "revenue"],
                                                    "dataGranularity": "15m"}}
    run_sql = 'SELECT "region", "revenue" FROM "fact_orders"'
    count_sql = f"SELECT COUNT(*) FROM ({run_sql})"

    routed_to_local = {"取数": [sql],
                       "分析": [{"id": "by_region", "type": "python", "operator": "groupby_agg", "inputs": [{"ref": "${sales}"}],
                                "params": {"group_by": ["region"], "aggs": {"revenue": "sum"}}},
                               {"id": "out", "type": "sink", "outputs": ["data"], "inputs": [{"ref": "${by_region}"}]}]}
    result = engine.run(routed_to_local, name="通过 QE 接口取数")
    assert result["status"] == "succeeded", result["error"]
    assert result["route"]["engine"] == "local" and result["outputs"]["data"]["rows"] == 3
    assert seen == [{"query": count_sql, "context": {"limit": 1}},
                    {"query": run_sql, "routingPolicy": [{"dataSourceName": "retail_sales", "dataGranularity": "15m"}],
                     "context": {"limit": config.DAG_MAX_TABLE_ROWS + 1}}]

    seen.clear()
    result = engine.run({"取数": [sql], "输出": [{"id": "out", "type": "sink", "outputs": ["data"], "inputs": [{"ref": "${sales}"}]}]})
    assert result["status"] == "succeeded" and result["route"]["engine"] == "qe" and result["outputs"]["data"]["rows"] == 10
    # 只有 Local 和 Spark 都可选时才需要判断规模，所以这次没有计数查询。
    assert [item["query"] for item in seen] == [run_sql]

    monkeypatch.setattr(config, "DAG_MAX_TABLE_ROWS", 4)
    dag_service.reset_engine()
    result = dag_service.get_engine().run(routed_to_local)
    assert result["status"] == "failed" and result["error"]["code"] == "ROW_LIMIT" and result["error"]["node_id"] == "sales"
