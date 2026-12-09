"""外部组件的接口和进程内替身：QE、接口服务、文件、结果存储、数据集、pipeline、结果同步。"""

import json
import sys
import threading
import urllib.error
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pandas as pd
import pytest

from dag_engine.clients.api_client import DEFAULT_MAX_BYTES, HttpApiClient
from dag_engine.clients.file_reader import LocalFileReader
from dag_engine.clients.pipeline_manager import (CopySync, InMemoryDatasetStore, InProcessPipelineManager, LocalDatasetStore,
                                                 NullSync, pipeline_text)
from dag_engine.clients.qe_client import DEFAULT_MAX_BYTES as DEFAULT_QE_MAX_BYTES, HttpQEClient, SqliteQEClient, empty_client
from dag_engine.clients.result_store import InMemoryResultStore, LocalResultStore, check_name, preview, to_json_text
from dag_engine.config import EngineConfig
from dag_engine.errors import DagError
from dag_engine.operators.builtin import builtin_registry

from conftest import TABLE_MAP, FakeOpener


def raises_code(action, code, rule=None):
    with pytest.raises(DagError) as info:
        action()
    assert info.value.code == code
    if rule:
        assert info.value.rule == rule


# ---------------------------------------------------------------- QE

def test_sqlite_qe_reads_through_the_table_map(workspace):
    qe = SqliteQEClient(workspace / "warehouse.db", TABLE_MAP)
    assert qe.resolve_table("tbl_sales") == "fact" and qe.resolve_table("other") == "other"
    assert qe.tables() == ["dim", "fact"]
    assert qe.execute('SELECT * FROM "fact"', max_rows=10)["amount"].tolist() == [10, 20, 30]
    assert qe.estimate('SELECT * FROM "fact" WHERE amount > 15') == 2


def test_sqlite_qe_errors(workspace):
    qe = SqliteQEClient(workspace / "warehouse.db")
    raises_code(lambda: qe.execute('SELECT * FROM "fact"', max_rows=2), "ROW_LIMIT")
    raises_code(lambda: qe.execute("SELECT nope FROM fact", max_rows=5), "QE_FAILED")
    raises_code(lambda: qe.estimate("SELECT nope FROM fact"), "QE_FAILED")
    missing = SqliteQEClient(workspace / "nope.db")
    for action in (lambda: missing.execute("SELECT 1", max_rows=1), lambda: missing.estimate("SELECT 1"), missing.tables):
        raises_code(action, "QE_UNAVAILABLE")
    assert SqliteQEClient(workspace / "warehouse.db").table_map == {}


def test_empty_qe_client_refuses_every_call():
    qe = empty_client()
    raises_code(lambda: qe.execute("SELECT 1", max_rows=1), "QE_UNAVAILABLE")
    raises_code(lambda: qe.estimate("SELECT 1"), "QE_UNAVAILABLE")


# ---------------------------------------------------------------- 通过接口调用 QE

QE_URI = "/rest/dte/v1/queryengine/query/sql"
QE_DATA = {"severity": "NOT_ANALYSED", "suggestion": "Not analysed",
           "columns": {"id": {"type": "BIGINT"}, "name": {"type": "string"}},
           "results": [{"id": 101, "name": "Mill"}, {"id": 102, "name": None}], "queryId": "q1", "marker": None}


def qe_opener(**response):
    """QE 接口的替身：把预设的内容包成 ResponseInfo。默认是成功的一次响应。"""
    status = response.pop("status", 200)
    opener = FakeOpener()
    opener.status, opener.payload = status, json.dumps(
        {"retCode": 0, "retInfo": "SUCCESS", "i18nKey": None, "data": QE_DATA, **response}).encode("utf-8")
    return opener


def test_http_qe_posts_the_query_in_the_documented_shape():
    opener = qe_opener()
    client = HttpQEClient("http://qe.example/", token="secret", opener=opener, timeout=3)
    frame = client.execute("select id,name from t where id > ?", max_rows=10, routing=[{"dataSourceName": "t"}])
    assert frame["id"].tolist() == [101, 102] and frame["name"].tolist()[:1] == ["Mill"] and pd.isna(frame["name"][1])
    assert frame.columns.tolist() == ["id", "name"] and client.name == "http" and client.timeout == 3
    request = opener.requests[0]
    assert request.full_url == "http://qe.example" + QE_URI and request.get_method() == "POST"
    assert json.loads(request.data) == {"query": "select id,name from t where id > ?", "routingPolicy": [{"dataSourceName": "t"}],
                                        "context": {"limit": 11}}
    assert request.get_header("Content-type") == "application/json" and request.get_header("Accept") == "application/json"
    assert request.get_header("Authorization") == "Bearer secret"
    client.execute("SELECT 1", max_rows=5)
    assert json.loads(opener.requests[1].data) == {"query": "SELECT 1", "routingPolicy": [], "context": {"limit": 6}}


def test_http_qe_estimates_the_size_with_a_count_query():
    client = HttpQEClient("http://qe.example", opener=qe_opener(data={"results": [{"count": 7}]}))
    assert client.estimate('SELECT * FROM "fact"') == 7
    assert json.loads(client._open.requests[0].data) == {"query": 'SELECT COUNT(*) FROM (SELECT * FROM "fact")', "context": {"limit": 1}}
    assert HttpQEClient("http://qe.example", opener=qe_opener(data={"results": []})).estimate("SELECT 1") == 0


def test_http_qe_refuses_results_over_the_limit():
    client = HttpQEClient("http://qe.example", opener=qe_opener(data={**QE_DATA, "results": QE_DATA["results"] * 2}))
    raises_code(lambda: client.execute("SELECT 1", max_rows=2), "ROW_LIMIT")
    # 多取一行用来判断是否超限，所以请求的行数是上限加一。
    assert json.loads(client._open.requests[0].data)["context"] == {"limit": 3}


@pytest.mark.parametrize("opener, detail", [
    (qe_opener(status=500, retCode=2001, retInfo="bad sql", i18nKey="qe.sql", data=None), "状态码 500，retCode=2001，retInfo='bad sql'"),
    (qe_opener(retCode=1, retInfo="denied"), "状态码 200，retCode=1，retInfo='denied'"),
    (FakeOpener(status=502, payload=b"<html>"), "状态码是 502，响应不是 JSON"),
    (FakeOpener(payload=json.dumps([1]).encode("utf-8")), "不是 ResponseInfo"),
    (qe_opener(data=None), "没有 data"),
    (FakeOpener(payload=b"x" * (DEFAULT_QE_MAX_BYTES + 1)), "超过"),
])
def test_http_qe_reports_what_qe_returned(opener, detail):
    client = HttpQEClient("http://qe.example", opener=opener)
    with pytest.raises(DagError) as info:
        client.execute("SELECT 1", max_rows=1)
    assert info.value.code == "QE_FAILED" and detail in info.value.message


@pytest.mark.parametrize("error, code", [
    (urllib.error.HTTPError("http://qe.example/x", 503, "unavailable", {}, None), "QE_FAILED"),
    (urllib.error.URLError("refused"), "QE_UNAVAILABLE"), (OSError("boom"), "QE_UNAVAILABLE"),
])
def test_http_qe_reports_an_unreachable_service(error, code):
    def opener(request, timeout):
        raise error
    client = HttpQEClient("http://qe.example", opener=opener)
    raises_code(lambda: client.estimate("SELECT 1"), code)


def test_http_qe_keeps_the_column_order_and_reports_bad_shapes():
    to_frame = HttpQEClient.to_frame
    frame = to_frame({"columns": {"b": {"type": "string"}, "a": {"type": "BIGINT"}}, "results": [{"a": 1, "b": "x", "extra": True}]})
    assert frame.columns.tolist() == ["b", "a", "extra"] and frame["a"].tolist() == [1] and frame["extra"].tolist() == [True]
    assert to_frame({"columns": {"a": {}}, "results": []}).columns.tolist() == ["a"]
    raises_code(lambda: to_frame({"results": []}), "QE_FAILED")
    raises_code(lambda: to_frame({"columns": {"a": {}}, "results": [[1]]}), "QE_FAILED")


def test_engine_config_chooses_between_the_http_client_and_the_sqlite_stand_in(workspace):
    via_http = EngineConfig.create(output_dir=workspace / "o", db_path=workspace / "warehouse.db", qe_base_url="http://qe.example")
    assert isinstance(via_http.qe, HttpQEClient) and via_http.qe.base_url == "http://qe.example"
    assert isinstance(EngineConfig.create(output_dir=workspace / "o", db_path=workspace / "warehouse.db").qe, SqliteQEClient)


# ---------------------------------------------------------------- 接口服务

def test_api_client_sends_the_request_and_flattens_the_response():
    opener = FakeOpener()
    client = HttpApiClient("http://product.example/", token="secret", allowed_prefixes=("/api/demo/",), opener=opener)
    frame = client.read("get", "/api/demo/rows", columns=["region", "amount", "meta.kind"])
    assert frame.to_dict("records") == [{"region": "east", "amount": 7, "meta.kind": "a"}]
    request = opener.requests[0]
    assert request.full_url == "http://product.example/api/demo/rows" and request.get_method() == "GET"
    assert request.get_header("Authorization") == "Bearer secret" and request.data is None
    assert client.is_allowed("/api/demo/x?k=1")
    assert not client.is_allowed("/api/other") and not client.is_allowed("http://x/api/demo") and not client.is_allowed("//x/y")


def test_api_client_posts_a_json_body():
    opener = FakeOpener(payload={"x": [1, 2], "y": ["a", "b"]})
    client = HttpApiClient("http://product.example", allowed_prefixes=("/api/demo/",), opener=opener)
    assert client.read("POST", "/api/demo/query", body={"k": "v"})["y"].tolist() == ["a", "b"]
    request = opener.requests[0]
    assert request.get_method() == "POST" and json.loads(request.data) == {"k": "v"}
    assert request.get_header("Content-type") == "application/json" and request.get_header("Authorization") is None


@pytest.mark.parametrize("opener, code", [
    (FakeOpener(status=500), "API_HTTP"), (FakeOpener(payload=b"<html>"), "API_NOT_JSON"),
    (FakeOpener(payload=b"x" * (DEFAULT_MAX_BYTES + 1)), "API_SIZE"),
])
def test_api_client_reports_bad_responses(opener, code):
    client = HttpApiClient("http://x", allowed_prefixes=("/api/demo/",), opener=opener)
    raises_code(lambda: client.fetch("GET", "/api/demo/rows"), code)


@pytest.mark.parametrize("error, code", [
    (urllib.error.HTTPError("http://x/a", 404, "not found", {}, None), "API_HTTP"),
    (urllib.error.URLError("refused"), "API_UNREACHABLE"), (OSError("boom"), "API_UNREACHABLE"),
])
def test_api_client_reports_unreachable_services(error, code):
    def opener(request, timeout):
        raise error
    client = HttpApiClient("http://x", allowed_prefixes=("/api/demo/",), opener=opener, timeout=3)
    assert client.timeout == 3
    raises_code(lambda: client.fetch("GET", "/api/demo/rows"), code)


def test_api_client_rejects_unknown_methods_and_urls():
    client = HttpApiClient("http://x", allowed_prefixes=("/api/demo/",), opener=FakeOpener())
    raises_code(lambda: client.fetch("DELETE", "/api/demo/rows"), "API_METHOD")
    raises_code(lambda: client.fetch("GET", "/api/other"), "API_URL", "V15")
    assert client.allowed_prefixes == ("/api/demo/",)


def test_to_frame_accepts_columns_or_records():
    client = HttpApiClient(opener=FakeOpener())
    assert client.to_frame({"x": [1, 2], "y": [3, 4]})["y"].tolist() == [3, 4]
    assert client.to_frame([{"a": 1, "b": {"c": 2, "d": {"e": 3}}}]).columns.tolist() == ["a", "b.c", "b.d.e"]
    raises_code(lambda: client.to_frame("plain"), "API_SHAPE")
    raises_code(lambda: client.to_frame({"data": [{"a": 1}]}, columns=["a", "b"]), "MISSING_COLUMN", "V4")
    assert client.to_frame({"data": [{"a": 1, "b": 2}]}, columns=["b"])["b"].tolist() == [2]


class _Handler(BaseHTTPRequestHandler):
    def log_message(self, *args) -> None:
        pass

    def do_GET(self):
        if self.path == "/api/demo/redirect":
            self.send_response(302)
            self.send_header("Location", "/api/demo/rows")
            self.end_headers()
            return
        body = json.dumps({"data": [{"k": 1}]}).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


def test_http_client_against_a_real_server_and_does_not_follow_redirects():
    server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        client = HttpApiClient(f"http://127.0.0.1:{server.server_port}", allowed_prefixes=("/api/demo/",))
        assert client.read("GET", "/api/demo/rows")["k"].tolist() == [1]
        raises_code(lambda: client.fetch("GET", "/api/demo/redirect"), "API_HTTP")
    finally:
        server.shutdown()
        server.server_close()


# ---------------------------------------------------------------- 文件

def test_file_reader_reads_the_allowed_formats(workspace):
    reader = LocalFileReader(workspace, allowed_dirs=("data",))
    assert reader.is_allowed("data/input.csv") and not reader.is_allowed("outside.txt")
    assert reader.read("data/input.csv")["amount"].tolist() == [5, 6]
    assert reader.read("data/rows.json")["region"].tolist() == ["south"]
    (workspace / "data" / "lines.jsonl").write_text('{"a": 1}\n{"a": 2}\n', encoding="utf-8")
    (workspace / "data" / "cols.json").write_text('{"data": {"a": [1], "b": [2]}}', encoding="utf-8")
    (workspace / "data" / "table.txt").write_text("a,b\n1,2\n", encoding="utf-8")
    assert reader.read("data/lines.jsonl")["a"].tolist() == [1, 2]
    assert reader.read("data/cols.json")["b"].tolist() == [2]
    assert reader.read("data/table.txt", format="csv")["b"].tolist() == [2]
    assert reader.size("data/input.csv") == (workspace / "data" / "input.csv").stat().st_size


@pytest.mark.parametrize("path", ["outside.txt", "data/../outside.txt", "/etc/passwd", "C:/Windows/win.ini", ""])
def test_file_reader_rejects_paths_outside_the_allowed_dirs(workspace, path):
    reader = LocalFileReader(workspace, allowed_dirs=("data",))
    raises_code(lambda: reader.read(path), "FILE_PATH", "V14")
    raises_code(lambda: reader.size(path), "FILE_PATH", "V14")


def test_file_reader_reports_missing_files_and_bad_formats(workspace):
    reader = LocalFileReader(workspace)
    raises_code(lambda: reader.read("data/nope.csv"), "FILE_NOT_FOUND")
    raises_code(lambda: reader.size("data/nope.csv"), "FILE_NOT_FOUND")
    (workspace / "data" / "bad.csv").write_text("a,b\n1\n", encoding="utf-8")
    assert len(reader.read("data/bad.csv")) == 1                 # 缺列的行补空值，由 pandas 处理
    (workspace / "data" / "bad.json").write_text("{not json", encoding="utf-8")
    raises_code(lambda: reader.read("data/bad.json"), "FILE_READ")
    (workspace / "data" / "scalar.json").write_text("42", encoding="utf-8")
    raises_code(lambda: reader.read("data/scalar.json"), "FILE_FORMAT")
    (workspace / "data" / "notes.txt").write_text("x", encoding="utf-8")
    raises_code(lambda: reader.read("data/notes.txt"), "FILE_FORMAT")
def test_file_reader_needs_pyarrow_for_parquet(workspace, monkeypatch):
    monkeypatch.setitem(sys.modules, "pyarrow", None)
    reader = LocalFileReader(workspace)
    with pytest.raises(DagError) as info:
        reader.read("data/input.csv", format="parquet")
    assert info.value.code == "FILE_FORMAT" and "pyarrow" in info.value.message


def test_file_reader_limit_is_not_truncated(workspace):
    reader = LocalFileReader(workspace, default_limit=2)
    assert len(reader.read("data/input.csv")) == 2
    raises_code(lambda: reader.read("data/input.csv", limit=1), "ROW_LIMIT")


# ---------------------------------------------------------------- 结果存储

def test_local_result_store_writes_tables_and_objects(tmp_path):
    store = LocalResultStore(tmp_path)
    frame = pd.DataFrame({"a": [1, 2]})
    assert store.write("run_1", "data", frame) == "run_1/data.csv"
    assert store.write("run_1", "chart", {"type": "bar", "n": frame["a"].mean()}) == "run_1/chart.json"
    assert store.list("run_1") == ["run_1/chart.json", "run_1/data.csv"] and store.list("run_2") == []
    assert store.read("run_1/data.csv")["a"].tolist() == [1, 2]
    assert store.read("run_1/chart.json") == {"type": "bar", "n": 1.5}


def test_result_store_errors(tmp_path, monkeypatch):
    store = LocalResultStore(tmp_path)
    raises_code(lambda: store.read("run_1/data.csv"), "STORE_NOT_FOUND")
    raises_code(lambda: store.read("data.csv"), "STORE_LOCATION")
    raises_code(lambda: store.read("../x/data.csv"), "STORE_NAME")
    for run_id, name in (("run/1", "data"), ("run_1", "a b")):
        raises_code(lambda: store.write(run_id, name, {"a": 1}), "STORE_NAME")

    def broken(*args, **kwargs):
        raise OSError("disk full")
    monkeypatch.setattr(pd.DataFrame, "to_csv", broken)
    raises_code(lambda: store.write("run_1", "data", pd.DataFrame({"a": [1]})), "STORE_WRITE")
    assert check_name("run_1-abc", "运行编号") == "run_1-abc"


def test_in_memory_result_store_keeps_copies():
    store = InMemoryResultStore()
    frame = pd.DataFrame({"a": [1]})
    assert store.write("run_1", "data", frame) == "run_1/data.table"
    assert store.write("run_1", "chart", {"a": 1}) == "run_1/chart.object"
    frame.loc[0, "a"] = 9
    assert store.read("run_1/data.table")["a"].tolist() == [1]
    assert store.read("run_1/chart.object") == {"a": 1}
    assert store.list("run_1") == ["run_1/chart.object", "run_1/data.table"]
    assert dict(store.items())["run_1/chart.object"] == {"a": 1} and store.list("run_2") == []
    raises_code(lambda: store.read("run_1/nope.table"), "STORE_NOT_FOUND")


def test_preview_and_json_text():
    frame = pd.DataFrame({"a": [1, None], "b": ["x", "y"]})
    assert preview(frame) == [{"a": 1, "b": "x"}, {"a": None, "b": "y"}]
    assert preview(frame, limit=1) == [{"a": 1, "b": "x"}]
    assert preview(frame, limit=0) == [] and preview({"a": 1}) is None
    assert json.loads(to_json_text({"s": {1}, "n": frame["a"].mean()})) == {"s": "{1}", "n": 1.0}


# ---------------------------------------------------------------- 数据集

def test_dataset_stores(tmp_path):
    frame = pd.DataFrame({"a": [1]})
    memory = InMemoryDatasetStore()
    assert memory.put("x", frame) == "x" and memory.get("x")["a"].tolist() == [1] and memory.names() == ["x"]
    raises_code(lambda: memory.put("y", [1]), "DATASET_KIND")
    raises_code(lambda: memory.get("z"), "DATASET_NOT_FOUND")
    local = LocalDatasetStore(tmp_path / "sets")
    assert local.names() == []
    local.put("x", frame)
    assert local.names() == ["x"] and local.get("x")["a"].tolist() == [1] and local.path("x").is_file()
    raises_code(lambda: local.get("z"), "DATASET_NOT_FOUND")
    raises_code(lambda: local.put("a b", frame), "STORE_NAME")


# ---------------------------------------------------------------- pipeline 的替身

def test_in_process_pipeline_runs_operator_and_sql_steps():
    manager = InProcessPipelineManager(builtin_registry(), max_table_rows=10)
    frames = {"x": pd.DataFrame({"k": [1, 2], "a": [10, 20]}), "y": pd.DataFrame({"k": [2, 3], "b": [2, 3]})}

    def lookup(ref):
        return frames[ref.node_id]
    pipeline = {"name": "p", "steps": [
        {"id": "s1", "kind": "operator", "operator": "filter_sort", "inputs": ["${x}"],
         "params": {"filters": [{"id": "c", "name": "a", "operator": "ge", "values": [15]}]}},
        {"id": "s2", "kind": "sql", "tables": ["x", "y"], "sql": "SELECT t0.k, t0.a, t1.b FROM t0 JOIN t1 ON t0.k = t1.k"},
        {"id": "s3", "kind": "operator", "operator": "groupby_agg", "inputs": ["${s2}"], "params": {"aggs": {"a": "sum"}}},
    ]}
    seen = []
    results = manager.run(pipeline, lookup, on_step=lambda step, run: seen.append(step["id"]) or run())
    assert seen == ["s1", "s2", "s3"] and manager.name == "in_process"
    assert results["s1"]["a"].tolist() == [20]
    assert results["s2"].to_dict("records") == [{"k": 2, "a": 20, "b": 2}]
    assert results["s3"]["a"].tolist() == [20]
    assert manager.run({"steps": []}, lookup) == {} and "steps" in pipeline_text(pipeline)


def test_pipeline_step_errors():
    manager = InProcessPipelineManager(builtin_registry())
    table = lambda name: (lambda ref: pd.DataFrame({"a": [1]}))  # noqa: E731
    with pytest.raises(DagError) as info:
        manager.run({"steps": [{"id": "s", "kind": "magic"}]}, table("x"))
    assert (info.value.code, info.value.node_id) == ("PIPELINE_STEP", "s")
    with pytest.raises(DagError) as info:
        manager.run({"steps": [{"id": "s", "kind": "operator", "operator": "nope", "inputs": ["${x}"]}]}, table("x"))
    assert (info.value.code, info.value.node_id) == ("UNKNOWN_OPERATOR", "s")
    bad_sql = {"steps": [{"id": "q", "kind": "sql", "tables": ["x"], "sql": "SELECT nope FROM t0"}]}
    with pytest.raises(DagError) as info:
        manager.run(bad_sql, table("x"))
    assert (info.value.code, info.value.node_id) == ("QE_FAILED", "q")
    raises_code(lambda: InProcessPipelineManager().run(bad_sql, table("x")), "PIPELINE_CONFIG")
    raises_code(lambda: manager.run({"steps": [{"id": "q", "kind": "sql", "tables": ["x"], "sql": "SELECT 1"}]},
                                    lambda ref: [1]), "DATASET_KIND")
    small = InProcessPipelineManager(builtin_registry(), max_table_rows=1)
    with pytest.raises(DagError) as info:
        small.run({"steps": [{"id": "q", "kind": "sql", "tables": ["x"], "sql": "SELECT * FROM t0"}]},
                  lambda ref: pd.DataFrame({"a": [1, 2]}))
    assert (info.value.code, info.value.node_id) == ("ROW_LIMIT", "q")


# ---------------------------------------------------------------- 结果同步的替身

def test_sync_copies_outputs_and_reports(tmp_path, monkeypatch):
    sync = CopySync(tmp_path / "sync")
    report = sync.sync({"data": pd.DataFrame({"a": [1]}), "chart": {"type": "bar"}}, "run_1")
    assert report == {"synced": ["data", "chart"], "location": str(tmp_path / "sync" / "run_1")}
    assert sorted(path.name for path in (tmp_path / "sync" / "run_1").iterdir()) == ["chart.json", "data.csv"]
    raises_code(lambda: sync.sync({}, "run 1"), "STORE_NAME")

    def broken(*args, **kwargs):
        raise OSError("disk full")
    monkeypatch.setattr(pd.DataFrame, "to_csv", broken)
    raises_code(lambda: sync.sync({"data": pd.DataFrame({"a": [1]})}, "run_2"), "SYNC_FAILED")
    assert NullSync().sync({}, "run_1") == {"synced": [], "location": None}
