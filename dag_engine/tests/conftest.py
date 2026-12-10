"""测试共用：示例 DSL 和校验辅助函数。"""

from __future__ import annotations

import copy
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from dag_engine.dsl.parser import parse_dsl  # noqa: E402
from dag_engine.dsl.validator import validate  # noqa: E402
from dag_engine.operators.builtin import builtin_registry  # noqa: E402


def base_dag() -> dict:
    """01_DSL.md 第 9 节的完整示例。"""
    return {
        "subTask1": [{"id": "sales", "type": "sql",
                      "params": {"table": "tbl_sales", "columns": ["region", "amount"],
                                 "timeRange": {"timestamp": "time_id", "start": "now-7days", "end": "now"}}}],
        "subTask2": [
            {"id": "by_region", "type": "python", "operator": "groupby_agg",
             "inputs": [{"ref": "${sales}"}], "params": {"group_by": ["region"], "aggs": {"amount": "sum"}}},
            {"id": "stats", "type": "python", "operator": "summary_stats",
             "inputs": [{"ref": "${by_region}"}], "params": {"columns": ["amount"]}},
            {"id": "out", "type": "sink", "outputs": ["data", "chart"],
             "inputs": [{"ref": "${by_region}"}, {"ref": "${stats.chart}"}]},
        ],
    }


def rules_of(dsl: dict, **options) -> list[str]:
    """解析并校验，返回违规的规则编号。解析阶段的错误按错误的 rule 编号返回。"""
    from dag_engine.errors import DslError
    try:
        dag = parse_dsl(dsl)
    except DslError as exc:
        return [exc.rule or "STRUCT"]
    return sorted({v.rule for v in validate(dag, builtin_registry()) if _matches(v, options)})


def _matches(violation, options) -> bool:
    return all(getattr(violation, key) == value for key, value in options.items())


def mutate(dsl: dict, path: tuple, value) -> dict:
    """返回把 path 指向的位置改成 value 之后的副本，不修改原对象。"""
    result = copy.deepcopy(dsl)
    target = result
    for key in path[:-1]:
        target = target[key]
    if value is ...:
        del target[path[-1]]
    else:
        target[path[-1]] = value
    return result


@pytest.fixture
def registry():
    return builtin_registry()


# ---------------------------------------------------------------- 执行阶段共用的资源

import json  # noqa: E402
import sqlite3  # noqa: E402
from contextlib import closing  # noqa: E402
from dataclasses import replace  # noqa: E402

import pandas as pd  # noqa: E402

from dag_engine.clients.api_client import HttpApiClient  # noqa: E402
from dag_engine.clients.pipeline_manager import CopySync  # noqa: E402
from dag_engine.config import EngineConfig  # noqa: E402

TABLE_MAP = {"tbl_sales": "fact", "dim_region": "dim"}
SALES = pd.DataFrame({"region": ["east", "west", "east"], "amount": [10, 20, 30],
                      "time_id": ["2026-12-01 08:00:00", "2026-12-02 08:00:00", "2026-12-03 08:00:00"]})
REGIONS = pd.DataFrame({"region": ["east", "west"], "name": ["华东", "西部"]})
API_ROWS = [{"region": "east", "amount": 7, "meta": {"kind": "a"}}]


class FakeOpener:
    """接口客户端的替身：不发请求，返回预设的响应，并记下收到的请求。"""

    def __init__(self, status: int = 200, payload=API_ROWS) -> None:
        self.status, self.payload, self.requests = status, payload, []

    def __call__(self, request, timeout):
        self.requests.append(request)
        body = self.payload if isinstance(self.payload, bytes) else json.dumps({"data": self.payload}).encode("utf-8")
        return self.status, body


@pytest.fixture
def workspace(tmp_path):
    """一个临时目录：本地数仓、允许读取的文件目录、输出目录。"""
    # sqlite3 的 with 只提交或回滚事务，不会关闭连接；这里先提交再关闭。
    with closing(sqlite3.connect(tmp_path / "warehouse.db")) as conn:
        SALES.to_sql("fact", conn, index=False)
        REGIONS.to_sql("dim", conn, index=False)
        conn.commit()
    (tmp_path / "data").mkdir()
    (tmp_path / "data" / "input.csv").write_text("region,amount\neast,5\nwest,6\n", encoding="utf-8")
    (tmp_path / "data" / "rows.json").write_text(json.dumps([{"region": "south", "amount": 1}]), encoding="utf-8")
    (tmp_path / "outside.txt").write_text("secret", encoding="utf-8")
    return tmp_path


def make_config(tmp_path, **overrides):
    """基于临时目录生成引擎配置。接口服务用替身，同步用复制到目录的替身。

    `executors` 是从外部注册的执行器，`builtin_executors` 为 False 时关闭自带的执行器。
    """
    executors = overrides.pop("executors", None)
    builtin = overrides.pop("builtin_executors", True)
    config = EngineConfig.create(
        output_dir=tmp_path / "out", db_path=tmp_path / "warehouse.db", table_map=TABLE_MAP, file_root=tmp_path,
        allowed_file_dirs=("data",), allowed_api_prefixes=("/api/demo/",), executors=executors, builtin_executors=builtin)
    opener = overrides.pop("opener", None) or FakeOpener()
    config = replace(config, api=HttpApiClient("http://product.example", allowed_prefixes=("/api/demo/",), opener=opener),
                     sync=CopySync(tmp_path / "sync"))
    return replace(config, **overrides)


def sales_dsl():
    """只用 sql 和 sink 的 DAG：路由到 QE 执行器。"""
    return {"load": [{"id": "sales", "type": "sql", "params": {"table": "tbl_sales"}}],
            "save": [{"id": "out", "type": "sink", "outputs": ["data"], "inputs": [{"ref": "${sales}"}]}]}


def local_dsl():
    """带算子的 DAG：路由到 Local 执行器。"""
    return {"load": [{"id": "sales", "type": "sql", "params": {"table": "tbl_sales"}}],
            "analyze": [{"id": "by_region", "type": "python", "operator": "groupby_agg",
                         "inputs": [{"ref": "${sales}"}], "params": {"group_by": ["region"], "aggs": {"amount": "sum"}}},
                        {"id": "out", "type": "sink", "outputs": ["data"], "inputs": [{"ref": "${by_region}"}]}]}


def spark_dsl():
    """含 pipeline 子任务、多表关联和三类数据源的 DAG：路由到 Spark 执行器。"""
    return {"join": {"pipeline": True, "nodes": [
        {"id": "joined", "type": "sql", "params": {"table": ["tbl_sales", "dim_region"],
                                                    "joins": [{"on": [["tbl_sales.region", "dim_region.region"]]}],
                                                    "columns": ["region", "amount", "name"]}},
        {"id": "big", "type": "python", "operator": "filter_sort", "inputs": [{"ref": "${joined}"}],
         "params": {"filters": [{"id": "c1", "name": "amount", "operator": "gt", "values": [15]}], "limit": 5}}]},
        "collect": [
            {"id": "api", "type": "api", "params": {"url": "/api/demo/rows", "method": "GET",
                                                     "columns": ["region", "amount", "meta.kind"]}},
            {"id": "file", "type": "file", "params": {"path": "data/input.csv"}},
            {"id": "merged", "type": "python", "operator": "filter_sort",
             "inputs": [{"ref": "${api}"}, {"ref": "${file}"}, {"ref": "${big}"}],
             "merge": {"how": "concat"}, "params": {"limit": 10}},
            {"id": "out", "type": "sink", "outputs": ["data"], "inputs": [{"ref": "${merged}"}]}]}
