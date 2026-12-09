"""QE 查询接口的本地替身（Q47）。

按 QE 的接口约定提供 `POST /rest/dte/v1/queryengine/query/sql`：校验请求体，用本地的 SQLite 数仓执行查询，
按约定的格式返回。它挂在应用自己的 HTTP 服务上，地址是 `http://<应用地址>/rest/dte/v1/queryengine/query/sql`。
对接真实的 QE 时不改这里，把环境变量 `DATAINSIGHT_QE_BASE_URL` 指向真实的 QE 即可。

接口文档没有说明、这里是本地约定的几处（见 dag_engine/docs/00_QUESTIONS.md 的 Q47）：
- 返回码：0 成功，1001 请求不合法，2001 SQL 执行失败，2002 数据源不存在。
- `context.limit` 是本次最多返回的行数，不填时最多 `config.MAX_SQL_ROWS` 行；还有下一页时返回 `marker`，
  把 `marker` 原样放进下一次请求的 `context.marker` 就从下一页继续取。
- `args` 按顺序绑定到查询语句里的 `?` 占位符；只执行 SELECT 或 WITH 开头的查询，数仓只读打开。
- 视图的 `@{参数}` 动态变量、`SEARCH_AFTER` 翻页、分区查询只校验格式，不在本地模拟。
"""

from __future__ import annotations

import math
import re
import sqlite3
import time
import uuid
from contextlib import closing
from pathlib import Path
from typing import Any

import config
from server.logging_setup import get_logger

log = get_logger("qe")

URI = "/rest/dte/v1/queryengine/query/sql"

# 返回码。接口文档没有给出取值，这里是本地约定的值。
OK = 0
INVALID_REQUEST = 1001
QUERY_FAILED = 2001
UNKNOWN_SOURCE = 2002

NAME = re.compile(r"^[a-zA-Z][0-9A-Za-z_]{1,127}$")               # 数据源名称、数据集名称
GRANULARITY = re.compile(r"^[a-zA-Z0-9][0-9A-Za-z_]{1,63}$")      # 数据粒度
PARTITION_SOURCE = re.compile(r"^[a-zA-Z][0-9A-Za-z_-]{1,127}$")  # 分区查询里的数据源名称
QUERY = re.compile(r"^\s*(?:(?:/\*.*?\*/|--[^\n]*(?:\n|$))\s*)*(?:SELECT|WITH)\b", re.IGNORECASE | re.DOTALL)
MARKER_OFFSET = 6                                               # marker 末尾这几位十六进制数是下一页的起点
MAX_LIMIT = 2 ** 63 - 2                                         # limit 加 1 之后仍能作为整数交给 SQLite

# routingPolicy 中各个字段：名称、最大长度、要满足的正则（None 表示只看长度）
POLICY_FIELDS = (("dataSourceName", 128, NAME), ("routingKey", 128, None), ("datasetType", 64, None),
                 ("timeGranularity", 8000, None), ("dataGranularity", 64, GRANULARITY), ("format", 32, None),
                 ("datasetName", 128, NAME))


class QeError(Exception):
    """请求无法完成。code 是返回给调用方的 retCode。"""

    def __init__(self, code: int, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message


class QeMock:
    """QE 查询接口的本地替身。每次请求单独打开一个只读连接。"""

    def __init__(self, db_path: str | Path, sources: set[str] | frozenset[str] = frozenset(), max_rows: int = 5000) -> None:
        self.db_path = Path(db_path)
        self.sources = frozenset(sources)
        self.max_rows = max_rows

    # ----------------------------------------------------------------- 入口

    def handle(self, payload: Any, *, error: str | None = None) -> tuple[int, dict]:
        """处理一次请求，返回状态码和 ResponseInfo。`error` 是请求体本身的问题（例如不是合法的 JSON）。"""
        timer = time.perf_counter()
        try:
            if error:
                raise QeError(INVALID_REQUEST, error)
            data = self.query(payload)
        except QeError as exc:
            return self._failure(exc.code, exc.message, timer)
        except sqlite3.Error as exc:
            return self._failure(QUERY_FAILED, f"SQL 执行失败：{exc}", timer)
        log.info("QE 查询返回 %d 行，用时 %d 毫秒", len(data["results"]), (time.perf_counter() - timer) * 1000)
        return 200, {"retCode": OK, "retInfo": "SUCCESS", "i18nKey": None, "data": data}

    @staticmethod
    def _failure(code: int, message: str, timer: float) -> tuple[int, dict]:
        log.warning("QE 查询失败（%s）：%s", code, message)
        return 500, {"retCode": code, "retInfo": message, "i18nKey": f"qe.mock.{code}", "data": None}

    # ----------------------------------------------------------------- 校验

    def _validate(self, payload: Any) -> None:
        if not isinstance(payload, dict):
            raise QeError(INVALID_REQUEST, "请求体必须是一个 JSON 对象")
        query = payload.get("query")
        if not isinstance(query, str):
            raise QeError(INVALID_REQUEST, "query 是必填的，类型是 string")
        if not QUERY.match(query):
            raise QeError(INVALID_REQUEST, "query 只支持 SELECT 或 WITH 开头的查询")
        _check_list(payload, "args", 100)
        for index, policy in enumerate(_check_list(payload, "routingPolicy", 100)):
            _check_object(policy, f"routingPolicy[{index}]")
            for name, limit, pattern in POLICY_FIELDS:
                _check_field(policy, f"routingPolicy[{index}]", name, limit, pattern)
            source = policy.get("dataSourceName")
            if source is not None and source not in self.sources:
                raise QeError(UNKNOWN_SOURCE, f"routingPolicy[{index}] 的数据源 {source} 不存在")
        context = payload.get("context")
        if context is not None and (not isinstance(context, dict) or len(context) > 100):
            raise QeError(INVALID_REQUEST, "context 必须是最多 100 个键的对象")
        for index, variable in enumerate(_check_list(payload, "dataSourceVariables", 50)):
            _check_object(variable, f"dataSourceVariables[{index}]")
            _check_field(variable, f"dataSourceVariables[{index}]", "dataSourceName", 128, NAME, required=True)
            _check_mapping(variable, "dynamicVariables", f"dataSourceVariables[{index}]", 50)
        for index, partition in enumerate(_check_list(payload, "partitions", 100)):
            _check_object(partition, f"partitions[{index}]")
            _check_field(partition, f"partitions[{index}]", "dataSourceName", 128, PARTITION_SOURCE)
            _check_mapping(partition, "partitionSpec", f"partitions[{index}]", 100)

    # ----------------------------------------------------------------- 执行

    def query(self, payload: dict) -> dict:
        """执行一次查询，返回 ResponseInfo 的 data。"""
        self._validate(payload)
        context = payload.get("context") or {}
        limit = context.get("limit", self.max_rows)
        if isinstance(limit, bool) or not isinstance(limit, int) or not 1 <= limit <= MAX_LIMIT:
            raise QeError(INVALID_REQUEST, f"context.limit 必须是 1 到 {MAX_LIMIT} 之间的整数")
        offset = _offset_of(context.get("marker"))
        query_id = context.get("queryId") if isinstance(context.get("queryId"), str) else str(uuid.uuid4())
        if not self.db_path.exists():
            raise QeError(QUERY_FAILED, f"数仓文件不存在：{self.db_path}")
        with closing(self._connect()) as conn:
            cursor = conn.execute(f"SELECT * FROM ({payload['query']}) LIMIT ? OFFSET ?",
                                  [*(payload.get("args") or []), limit + 1, offset])
            names = [column[0] for column in cursor.description]
            rows = cursor.fetchall()
        return _result(rows[:limit], names, more=len(rows) > limit, offset=offset, query_id=query_id)

    def _connect(self) -> sqlite3.Connection:
        return _connect(self.db_path)


def _connect(db_path: Path) -> sqlite3.Connection:
    return sqlite3.connect(f"{db_path.resolve().as_uri()}?mode=ro", uri=True, timeout=30)


def _warehouse_tables(db_path: Path) -> set[str]:
    """数仓里实际有的表。没有登记映射的表（例如 device_kpi）也可以作为数据源。"""
    if not db_path.exists():
        return set()
    with closing(_connect(db_path)) as conn:
        return {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}


def _result(rows: list[tuple], names: list[str], *, more: bool, offset: int, query_id: str) -> dict:
    """把查询结果整理成接口约定的 data：列的类型取自该列第一个非空的值。"""
    values = [[_clean(row[index]) for row in rows] for index in range(len(names))]
    marker = f"{uuid.uuid4().hex[:32 - MARKER_OFFSET]}{offset + len(rows):0{MARKER_OFFSET}x}" if more else None
    return {"severity": "NOT_ANALYSED", "suggestion": "Not analysed",
            "columns": {name: {"type": _type_of(column)} for name, column in zip(names, values)},
            "results": [dict(zip(names, row)) for row in zip(*values)] if rows else [],
            "queryId": query_id, "marker": marker}


def _clean(value: Any) -> Any:
    if isinstance(value, float) and not math.isfinite(value):
        return None
    return value


def _type_of(values: list[Any]) -> str:
    for value in values:
        if value is None:
            continue
        if isinstance(value, bool):
            return "BOOLEAN"
        if isinstance(value, int):
            return "BIGINT"
        if isinstance(value, float):
            return "DOUBLE"
        if isinstance(value, bytes):
            return "BINARY"
        return "STRING"
    return "NULL"


def _offset_of(marker: Any) -> int:
    """marker 的末尾是下一页的起点（十六进制）。没有 marker 时从头开始。"""
    if marker is None:
        return 0
    try:
        return int(marker[-MARKER_OFFSET:], 16)
    except (TypeError, ValueError) as exc:
        raise QeError(INVALID_REQUEST, f"context.marker 不是上次查询返回的 marker：{marker!r}") from exc


def _check_list(payload: dict, name: str, limit: int) -> list:
    items = payload.get(name)
    if items is None:
        return []
    if not isinstance(items, list):
        raise QeError(INVALID_REQUEST, f"{name} 必须是数组")
    if len(items) > limit:
        raise QeError(INVALID_REQUEST, f"{name} 最多有 {limit} 个成员，实际 {len(items)} 个")
    return items


def _check_object(item: Any, where: str) -> None:
    if not isinstance(item, dict):
        raise QeError(INVALID_REQUEST, f"{where} 必须是对象")


def _check_mapping(item: dict, name: str, where: str, limit: int) -> None:
    value = item.get(name)
    if value is not None and (not isinstance(value, dict) or len(value) > limit):
        raise QeError(INVALID_REQUEST, f"{where}.{name} 必须是最多 {limit} 个键的对象")


def _check_field(item: dict, where: str, name: str, limit: int, pattern: re.Pattern | None = None,
                 required: bool = False) -> None:
    """校验一个字段：类型、长度、正则。值为 null 时按没有填处理。"""
    value = item.get(name)
    if value is None:
        if required:
            raise QeError(INVALID_REQUEST, f"{where}.{name} 是必填的")
        return
    if not isinstance(value, str):
        raise QeError(INVALID_REQUEST, f"{where}.{name} 的类型必须是 string")
    if len(value) > limit:
        raise QeError(INVALID_REQUEST, f"{where}.{name} 最多 {limit} 个字符，实际 {len(value)} 个")
    if pattern is not None and not pattern.match(value):
        raise QeError(INVALID_REQUEST, f"{where}.{name} 不满足规则 {pattern.pattern}")


_services: dict[tuple[str, int], QeMock] = {}


def service() -> QeMock:
    """应用使用的替身：数仓是 config.WAREHOUSE_DB，数据源是登记过的逻辑表、物理表和数仓里实际的表。"""
    key = (str(config.WAREHOUSE_DB), config.MAX_SQL_ROWS)
    if key not in _services:
        from server import dag_service  # 延迟导入：dag_service 在导入时不依赖本模块
        sources = (set(dag_service.LOGICAL_TABLE_MAP) | set(dag_service.LOGICAL_TABLE_MAP.values())
                   | _warehouse_tables(config.WAREHOUSE_DB))
        _services[key] = QeMock(config.WAREHOUSE_DB, sources, config.MAX_SQL_ROWS)
    return _services[key]


__all__ = ["URI", "QeMock", "QeError", "service", "OK", "INVALID_REQUEST", "QUERY_FAILED", "UNKNOWN_SOURCE"]
