"""应用接入：通过真实的 HTTP 服务访问 /api/dag/*，并确认旧 DAG 的接口已经移除。"""

from __future__ import annotations

import json

import pytest
from dag_engine.engine import examples

import config
from tests.conftest import request

SALES_DSL = {
    "取数": [{"id": "sales", "type": "sql", "params": {"table": "retail_sales", "columns": ["region", "revenue"]}}],
    "分析": [{"id": "by_region", "type": "python", "operator": "groupby_agg", "inputs": [{"ref": "${sales}"}],
              "params": {"group_by": ["region"], "aggs": {"revenue": "sum"}}},
             {"id": "out", "type": "sink", "outputs": ["data"], "inputs": [{"ref": "${by_region}"}]}],
}


# ------------------------------------------------------------------ 启动与静态页面

def test_health_and_bootstrap_report_the_engine(base_url):
    status, health, _ = request(base_url, "GET", "/api/health")
    assert status == 200 and health["ok"] is True
    status, bootstrap, _ = request(base_url, "GET", "/api/bootstrap")
    assert status == 200 and bootstrap["dag"] == {"examples": 5, "output_dir": str(config.DAG_OUTPUT_DIR), "status": "已接入"}
    assert "layers" not in bootstrap


def test_the_dag_page_and_its_assets_are_served(base_url):
    status, body, headers = request(base_url, "GET", "/dag.html")
    assert status == 200 and "text/html" in headers["Content-Type"] and "DAG 工作台" in body.decode("utf-8")
    for asset, kind in (("/css/dag.css", "text/css"), ("/js/dag.js", "javascript"), ("/js/charts.js", "javascript")):
        status, _, headers = request(base_url, "GET", asset)
        assert status == 200 and kind in headers["Content-Type"], asset
    status, body, _ = request(base_url, "GET", "/")
    assert status == 200 and b"/dag.html" in body


# ------------------------------------------------------------------ DAG 接口走真实的服务

def test_catalog_validate_run_and_download_over_http(base_url):
    status, catalog, _ = request(base_url, "GET", "/api/dag/catalog")
    assert status == 200 and catalog["operators"] and catalog["allowed_api_prefixes"] == ["/api/demo/"]
    status, check, _ = request(base_url, "POST", "/api/dag/validate", {"dsl": SALES_DSL, "name": "销售"})
    assert status == 200 and check["ok"] is True and "DAG「销售」" in check["graph"]
    status, record, _ = request(base_url, "POST", "/api/dag/run", {"dsl": SALES_DSL, "name": "销售"})
    assert status == 200 and record["status"] == "succeeded"
    status, table, headers = request(base_url, "GET", f"/api/dag/runs/{record['run_id']}/outputs/data")
    assert status == 200 and table.decode("utf-8").splitlines()[0] == "region,revenue"
    assert "attachment" in headers["Content-Disposition"]


def test_api_node_reads_the_application_through_the_live_port(base_url):
    """多数据源示例：api 节点访问应用自己的 /api/demo/，file 节点读取文件，两者合并后统计。"""
    example = next(item for item in examples() if item["name"] == "multi_source")
    (reader,) = example["dsl"]["文件采集"]
    dsl = {**example["dsl"], "文件采集": [{**reader, "params": {"path": "demo/kpi.csv"}}]}
    status, record, _ = request(base_url, "POST", "/api/dag/run", {"dsl": dsl, "name": "多数据源"})
    assert status == 200 and record["status"] == "succeeded", record["error"]
    # 接口给出 SW-01 的两条 in_bps 记录，文件补充 SW-01 的一条和 SW-02 的一条；合并、过滤后按设备求平均，得到 2 台设备。
    rows = record["outputs"]["data"]["preview"]
    assert record["route"]["engine"] == "local" and record["outputs"]["data"]["rows"] == 2
    assert [(row["device_id"], round(row["value"], 2)) for row in rows] == [("SW-01", 130.17), ("SW-02", 90.5)]


def test_plan_run_over_http(base_url):
    status, payload, _ = request(base_url, "POST", "/api/dag/plan/run", {"question": "按地区统计销售额并找出最高的地区"})
    assert status == 200 and payload["result"]["status"] == "succeeded"
    assert payload["summary"]["execution"]["run_id"] == payload["result"]["run_id"] and payload["summary"]["findings"]


def test_stream_pushes_events_as_ndjson(base_url):
    status, body, headers = request(base_url, "POST", "/api/dag/stream", {"dsl": SALES_DSL, "name": "销售"})
    assert status == 200 and headers["Content-Type"].startswith("application/x-ndjson")
    events = [json.loads(line) for line in body.decode("utf-8").splitlines() if line]
    assert events[0]["type"] == "run_start" and events[-1]["type"] == "result" and events[-1]["status"] == "succeeded"


def test_inputs_are_saved_for_file_nodes(base_url):
    status, saved, _ = request(base_url, "POST", "/api/dag/inputs", {"rows": [{"region": "华东", "revenue": 3}], "name": "http"})
    assert status == 201 and saved["file_path"] == "dag_inputs/http.json"
    dsl = {"取数": [{"id": "src", "type": "file", "params": {"path": saved["file_path"]}}],
           "输出": [{"id": "out", "type": "sink", "outputs": ["data"], "inputs": [{"ref": "${src}"}]}]}
    status, record, _ = request(base_url, "POST", "/api/dag/run", {"dsl": dsl})
    assert record["status"] == "succeeded" and record["outputs"]["data"]["rows"] == 1


def test_unusable_requests_are_bad_requests(base_url):
    status, payload, _ = request(base_url, "POST", "/api/dag/run", {"dsl": " {bad"})
    assert status == 400 and payload["error"]["code"] == "BAD_REQUEST"
    status, payload, _ = request(base_url, "GET", "/api/dag/nothing")
    assert status == 404 and payload["error"]["code"] == "NOT_FOUND"


# ------------------------------------------------------------------ 旧 DAG 的接口已经移除

@pytest.mark.parametrize("method, path", [
    ("GET", "/api/layers/health"), ("POST", "/api/layers/run"), ("GET", "/api/layers/config"),
    ("POST", "/api/insight/plan"), ("POST", "/api/insight/run"), ("GET", "/api/insight/result/a"),
])
def test_old_dag_endpoints_are_gone(base_url, method, path):
    status, _, _ = request(base_url, method, path, {} if method == "POST" else None)
    assert status == 404
