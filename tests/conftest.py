"""应用层测试共用：把数据目录换成一个临时的目录，里面放一个小型数仓和一份示例文件。"""

from __future__ import annotations

import io
import json
import socket
import sqlite3
import threading
import urllib.error
import urllib.request
from contextlib import closing
from http.server import ThreadingHTTPServer
from pathlib import Path

import pytest

import app
import config
from server import dag_service
from server import warehouse as warehouse_module

WAREHOUSE = """
CREATE TABLE fact_orders (
    order_id TEXT, order_date TEXT, customer_id TEXT, product_id TEXT, product_name TEXT, category TEXT,
    region TEXT, channel TEXT, quantity INTEGER, unit_price REAL, discount REAL, revenue REAL, cost REAL,
    profit REAL, status TEXT, is_refund INTEGER
);
CREATE TABLE dim_region (region TEXT, manager TEXT, tier TEXT, warehouse TEXT);
CREATE TABLE device_kpi (ts TEXT, device_id TEXT, device_name TEXT, site TEXT, region TEXT, metric TEXT, value REAL, unit TEXT);
INSERT INTO dim_region VALUES ('华东', '张敏', 'A', 'SH-01'), ('华北', '李强', 'B', 'BJ-01'), ('华南', '黄伟', 'A', 'GZ-01');
"""

REGIONS = (("华东", "张敏", "A"), ("华北", "李强", "B"), ("华南", "黄伟", "A"))
KPI_ROWS = [("2026-10-01 00:00:00", "SW-01", "交换机1", "站点A", "华东", "in_bps", 120.5, "Mbps"),
            ("2026-10-01 01:00:00", "SW-01", "交换机1", "站点A", "华东", "in_bps", 130.0, "Mbps"),
            ("2026-10-01 00:00:00", "SW-02", "交换机2", "站点B", "华北", "out_bps", 80.0, "Mbps")]


def _orders() -> str:
    """9 张订单：3 个地区 × 3 个渠道，日期都在 2026 年 10 月，另有 1 张在 9 月（用来验证时间范围）。"""
    rows = []
    number = 0
    for region, _manager, _tier in REGIONS:
        for channel, revenue, profit in (("京东", 300.0, 60.0), ("天猫", 200.0, 30.0), ("线下门店", 100.0, 10.0)):
            number += 1
            rows.append(f"('SO{number:04d}', '2026-10-{number:02d}', 'C{number}', 'P{number}', '商品{number}', '数码', "
                        f"'{region}', '{channel}', 2, {revenue / 2}, 0, {revenue}, {revenue - profit}, {profit}, '已完成', 0)")
    rows.append("('SO9999', '2026-09-15', 'C9', 'P9', '商品9', '数码', '华东', '京东', 1, 50, 0, 50, 40, 10, '已完成', 0)")
    return "INSERT INTO fact_orders VALUES " + ", ".join(rows)


@pytest.fixture
def tmp_data(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    data = tmp_path / "data"
    for folder in ("demo", "dag_outputs", "dag_inputs"):
        (data / folder).mkdir(parents=True)
    warehouse = data / "warehouse.db"
    # sqlite3 的 with 只提交或回滚事务，不会关闭连接；这里先提交再关闭。
    with closing(sqlite3.connect(warehouse)) as conn:
        conn.executescript(WAREHOUSE)
        conn.execute(_orders())
        conn.executemany("INSERT INTO device_kpi VALUES (?, ?, ?, ?, ?, ?, ?, ?)", KPI_ROWS)
        conn.commit()
    (data / "demo" / "kpi.csv").write_text(
        "ts,device_id,device_name,metric,value\n2026-10-02 00:00:00,SW-01,交换机1,in_bps,140.0\n"
        "2026-10-02 01:00:00,SW-02,交换机2,in_bps,90.5\n", encoding="utf-8")
    monkeypatch.setattr(config, "DATA_DIR", data)
    monkeypatch.setattr(config, "DAG_OUTPUT_DIR", data / "dag_outputs")
    monkeypatch.setattr(config, "DAG_INPUT_DIR", data / "dag_inputs")
    monkeypatch.setattr(config, "DAG_ROUTING_FILE", "")
    monkeypatch.setattr(config, "WAREHOUSE_DB", warehouse)
    # server.warehouse 在导入时记下了数仓的位置，/api/demo/* 接口走它，所以也要换掉。
    monkeypatch.setattr(warehouse_module, "WAREHOUSE_DB", warehouse)
    dag_service.reset_engine()
    yield data
    dag_service.reset_engine()


@pytest.fixture
def engine(base_url):
    """指向临时数据目录的引擎。sql 节点通过 HTTP 调用 QE 的本地替身，所以要有正在运行的应用服务。"""
    return dag_service.get_engine()


# ------------------------------------------------------------------ 真实的 HTTP 服务

@pytest.fixture
def base_url(tmp_data) -> str:
    """在临时数据目录上启动应用自带的 HTTP 服务（包括 QE 的本地替身），端口由系统分配。"""
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    dag_service.set_port(port)
    server = ThreadingHTTPServer(("127.0.0.1", port), app.Handler)
    # 缩短关闭时的等待时间：每个用例都要启动和关闭一次服务。
    threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True).start()
    try:
        yield f"http://127.0.0.1:{port}"
    finally:
        server.shutdown()
        server.server_close()
        dag_service.set_port(None)


def request(base_url: str, method: str, path: str, payload: dict | None = None) -> tuple[int, object, dict]:
    """发一个请求，返回状态码、正文（JSON 已解析，其余是字节）和响应头。4xx、5xx 不抛异常。"""
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    query = urllib.request.Request(base_url + path, data=data, method=method, headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(query, timeout=30) as response:
            return response.status, _body(response), dict(response.headers)
    except urllib.error.HTTPError as error:
        with error:
            return error.code, _body(error), dict(error.headers)


def _body(response) -> object:
    body = response.read()
    return json.loads(body) if response.headers.get_content_type() == "application/json" else body

class FakeHandler:
    """接口测试用的替身：记录状态码和响应内容，不建立网络连接。"""

    def __init__(self, body: dict | None = None) -> None:
        self.body = body if body is not None else {}
        self.status: int | None = None
        self.payload: object = None
        self.headers: dict[str, str] = {}
        self.wfile = io.BytesIO()

    def _json(self, payload, status: int = 200, extra_headers: dict | None = None) -> None:
        self.status, self.payload = status, payload

    def _error(self, message: str, status: int = 400, code: str = "BAD_REQUEST") -> None:
        self._json({"error": {"code": code, "message": message}}, status)

    def _read_json(self) -> dict:
        return self.body

    def send_response(self, status: int) -> None:
        self.status = status

    def send_header(self, key: str, value: str) -> None:
        self.headers[key] = value

    def end_headers(self) -> None:
        pass


@pytest.fixture
def handler() -> FakeHandler:
    return FakeHandler()
