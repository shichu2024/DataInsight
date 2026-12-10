"""应用与逻辑 DAG 引擎之间的适配层（D2、D8）。

应用中只有这个模块、server/dag_routing.py 和 agent/insight_operators.py 引用 dag_engine：第一个把应用的数据目录、数仓、接口地址交给引擎，
dag_routing 把路由规则的配置文件交给引擎，insight_operators 把应用自己的分析算子登记到引擎的算子注册表；
这里另外为接口层提供运行记录、输出下载、保存输入文件几项应用自己负责的能力。
"""

from __future__ import annotations

import dataclasses
import json
import re
import threading
from collections import OrderedDict
from datetime import datetime
from typing import Any

import config
from agent import insight_operators
from server import dag_routing
from dag_engine.clients.pipeline_manager import CopySync
from dag_engine.clients.qe_client import QE_URI
from dag_engine.config import EngineConfig
from dag_engine.engine import DagEngine, examples
from dag_engine.operators.builtin import builtin_registry
from server.logging_setup import get_logger

log = get_logger("dag")

# 逻辑表名 → 数仓中的物理表名
LOGICAL_TABLE_MAP = {
    "retail_sales": "fact_orders",
    "retail_monthly": "fact_orders",
    "customers": "dim_customer",
    "customer": "dim_customer",
    "products": "dim_product",
    "product": "dim_product",
    "fact_orders": "fact_orders",
    "dim_customer": "dim_customer",
    "dim_product": "dim_product",
    "dim_region": "dim_region",
    "marketing_spend": "marketing_spend",
}
FILE_DIRS = ("dag_inputs", "pipeline_inputs", "demo")      # file 节点可以读取的目录（在数据目录之下）
API_PREFIXES = ("/api/demo/",)                             # api 节点可以访问的接口前缀（应用自己的接口）
RUN_HISTORY = 50

_engines: dict[int, DagEngine] = {}
_port: int | None = None


def qe_base_url(port: int | None = None) -> str:
    """QE 的地址：配置了真实的 QE 就用它，否则是应用自己带的本地的替身（server/qe_mock.py）。"""
    return config.QE_BASE_URL or f"http://127.0.0.1:{port or config.PORT}"


def build_engine(port: int | None = None) -> DagEngine:
    """按应用的配置生成一个引擎。QE 走它的查询接口，本地目录是各类存储的替身，
    执行器用引擎自带的 QE、Local 和 Spark，路由规则由应用提供。"""
    base = EngineConfig.create(
        output_dir=config.DAG_OUTPUT_DIR,
        table_map=LOGICAL_TABLE_MAP,
        file_root=config.DATA_DIR,
        allowed_file_dirs=FILE_DIRS,
        api_base_url=f"http://127.0.0.1:{port or config.PORT}",
        allowed_api_prefixes=API_PREFIXES,
        max_table_rows=config.DAG_MAX_TABLE_ROWS,
        registry=insight_operators.register(builtin_registry()),
        qe_base_url=qe_base_url(port),
        qe_token=config.QE_TOKEN or None,
        routing=dag_routing.load_rules(),
    )
    return DagEngine(dataclasses.replace(base, sync=CopySync(config.DAG_OUTPUT_DIR / "sync")), log=log)


def set_port(port: int | None) -> None:
    """记下应用实际监听的端口，api 节点通过它访问应用自己的接口。换了端口就换一个引擎。"""
    global _port
    _port = port


def get_engine() -> DagEngine:
    engine = _engines.get(_port)
    if engine is None:
        engine = _engines.setdefault(_port, build_engine(_port))
    return engine


def reset_engine() -> None:
    """配置变化之后调用，下次使用时重新生成引擎。"""
    _engines.clear()


def start() -> None:
    """应用启动时调用：引擎在初始化日志中打印结构图，这里再打印一份示例 DAG 的字符图。"""
    engine = get_engine()
    for example in examples():
        log.info("示例 DAG「%s」：\n%s", example["title"], engine.graph(example["dsl"], name=example["name"]))
    log.info("逻辑 DAG 引擎已接入：%d 个示例，结果目录 %s，QE 地址 %s", len(examples()), config.DAG_OUTPUT_DIR,
             qe_base_url(_port) + QE_URI)


def summary() -> dict:
    """界面概况里的一段：引擎是否可用、示例数量、结果目录。"""
    try:
        return {"examples": len(examples()), "output_dir": str(config.DAG_OUTPUT_DIR), "status": "已接入"}
    except Exception as exc:  # noqa: BLE001
        return {"examples": 0, "output_dir": str(config.DAG_OUTPUT_DIR), "status": f"不可用: {exc}"}


def dsl_of(payload: dict) -> dict:
    """从请求中取出 DSL。可以直接是 JSON 对象，也可以是一段 JSON 文本（界面上的编辑框）。"""
    dsl = payload.get("dsl")
    if isinstance(dsl, str):
        if not dsl.strip():
            raise ValueError("dsl 不能为空")
        try:
            dsl = json.loads(dsl)
        except json.JSONDecodeError as exc:
            raise ValueError(f"DSL 不是合法的 JSON：{exc}") from exc
    if not isinstance(dsl, dict) or not dsl:
        raise ValueError("dsl 必须是一个非空的 JSON 对象，每个键是一个子任务名")
    return dsl


class RunHistory:
    """最近若干次运行的结果：界面据此回看一次运行、下载它的输出。"""

    def __init__(self, size: int = RUN_HISTORY) -> None:
        self._items: OrderedDict[str, dict] = OrderedDict()
        self._size = size
        self._lock = threading.Lock()

    def add(self, result: dict, dsl: Any) -> dict:
        record = {key: value for key, value in result.items() if key != "events"}
        record["dsl"] = dsl
        record["finished_at"] = datetime.now().isoformat(timespec="seconds")
        with self._lock:
            self._items[record["run_id"]] = record
            self._items.move_to_end(record["run_id"])
            while len(self._items) > self._size:
                self._items.popitem(last=False)
        return record

    def get(self, run_id: str) -> dict | None:
        with self._lock:
            return self._items.get(run_id)

    def list(self) -> list[dict]:
        """最近的运行排前面。列表不带 DSL 和数据预览，完整内容用 get 取。"""
        with self._lock:
            return [{**{key: value for key, value in record.items() if key not in {"dsl", "outputs", "events"}},
                     "outputs": {name: {"kind": output.get("kind"), "rows": output.get("rows")}
                                 for name, output in (record.get("outputs") or {}).items()}}
                    for record in reversed(self._items.values())]


HISTORY = RunHistory()


def read_output(record: dict, name: str) -> tuple[Any, str]:
    """读取一次运行中的一项输出。返回内容和它在结果存储中的位置。"""
    output = (record.get("outputs") or {}).get(name)
    if not output:
        raise LookupError(f"输出 {name!r} 不存在")
    store = get_engine().config.store((record.get("route") or {}).get("engine", "default"))
    return store.read(output["location"]), output["location"]


def save_input(rows: list, name: str) -> dict:
    """把一组查询结果保存成文件，file 节点可以通过 dag_inputs/<文件名> 读取它。"""
    if not isinstance(rows, list) or not rows or not all(isinstance(row, dict) for row in rows):
        raise ValueError("rows 必须是由对象组成的非空数组")
    name = re.sub(r"[^\w.-]+", "_", str(name or "result"))[:60] or "result"
    if not name.endswith(".json"):
        name += ".json"
    config.DAG_INPUT_DIR.mkdir(parents=True, exist_ok=True)
    target = (config.DAG_INPUT_DIR / name).resolve()
    if config.DAG_INPUT_DIR.resolve() not in target.parents:
        raise ValueError("非法文件名")
    target.write_text(json.dumps({"data": rows}, ensure_ascii=False), encoding="utf-8")
    return {"file_path": f"dag_inputs/{name}", "filename": name, "rows": len(rows),
            "columns": [str(key) for key in rows[0]]}


__all__ = ["LOGICAL_TABLE_MAP", "FILE_DIRS", "API_PREFIXES", "HISTORY", "build_engine", "qe_base_url", "get_engine",
           "reset_engine", "set_port", "start", "summary", "dsl_of", "RunHistory", "read_output", "save_input"]
