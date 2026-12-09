"""QE 客户端的接口和两个实现（Q47、D4）。

引擎只依赖 `QEClient` 接口，通过 `EngineConfig` 传入实现：
- `HttpQEClient`：按 QE 的接口约定 `POST /rest/dte/v1/queryengine/query/sql` 调用，对接真实的 QE 时使用，
  测试时可以替换成应用的本地替身。
- `SqliteQEClient`：进程内的替身，直接读本地的一个 SQLite 数据文件，引擎自己的单元测试使用。
"""

from __future__ import annotations

import json
import sqlite3
import urllib.error
import urllib.request
from contextlib import closing
from pathlib import Path
from typing import Any, Mapping, Protocol

import pandas as pd

from dag_engine.clients.api_client import Opener, _NoRedirect
from dag_engine.errors import DagError

QE_URI = "/rest/dte/v1/queryengine/query/sql"
DEFAULT_TIMEOUT = 60.0
DEFAULT_MAX_BYTES = 256 * 1024 * 1024


class QEClient(Protocol):
    """执行 SQL 的查询引擎。`routing` 是 sql 节点的数据源和粒度，对应 QE 的 routingPolicy。"""

    def execute(self, sql: str, *, max_rows: int, routing: list[Mapping[str, Any]] | None = None) -> pd.DataFrame: ...

    def estimate(self, sql: str) -> int: ...


def _open(request: urllib.request.Request, timeout: float) -> tuple[int, bytes]:
    """发送请求。状态码不是 2xx 时也返回状态码和正文，由调用方按 ResponseInfo 判断。"""
    try:
        with urllib.request.build_opener(_NoRedirect).open(request, timeout=timeout) as response:
            return response.status, response.read(DEFAULT_MAX_BYTES + 1)
    except urllib.error.HTTPError as error:
        with error:
            return error.code, error.read(DEFAULT_MAX_BYTES + 1)


class HttpQEClient:
    """按 QE 的接口约定调用 QE。`opener` 可以替换，测试时不发真实的请求。"""

    name = "http"

    def __init__(self, base_url: str = "", *, token: str | None = None, timeout: float = DEFAULT_TIMEOUT,
                 opener: Opener = _open) -> None:
        self.base_url = base_url.rstrip("/")
        self.token = token
        self.timeout = timeout
        self._open = opener

    def _post(self, body: dict) -> dict:
        """发送一次查询，返回 ResponseInfo 的 data。请求失败时报错，错误信息里带上 QE 给出的返回码和说明。"""
        headers = {"Content-Type": "application/json", "Accept": "application/json"}
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"
        request = urllib.request.Request(self.base_url + QE_URI, data=json.dumps(body, ensure_ascii=False).encode("utf-8"),
                                         headers=headers, method="POST")
        try:
            status, payload = self._open(request, self.timeout)
        except urllib.error.HTTPError as exc:
            raise DagError(f"QE 返回状态码 {exc.code}", code="QE_FAILED") from exc
        except (urllib.error.URLError, OSError) as exc:
            raise DagError(f"QE 无法访问：{getattr(exc, 'reason', exc)}", code="QE_UNAVAILABLE") from exc
        if len(payload) > DEFAULT_MAX_BYTES:
            raise DagError(f"QE 的响应超过 {DEFAULT_MAX_BYTES} 字节", code="QE_FAILED")
        try:
            info = json.loads(payload.decode("utf-8"))
        except (UnicodeDecodeError, ValueError) as exc:
            raise DagError(f"QE 返回的状态码是 {status}，响应不是 JSON", code="QE_FAILED") from exc
        if not isinstance(info, dict):
            raise DagError("QE 的响应不是 ResponseInfo 对象", code="QE_FAILED")
        code = info.get("retCode") or 0
        if code != 0 or not 200 <= status < 300:
            detail = f"retCode={code}，retInfo={info.get('retInfo')!r}，i18nKey={info.get('i18nKey')!r}"
            raise DagError(f"QE 查询失败（状态码 {status}，{detail}）", code="QE_FAILED")
        data = info.get("data")
        if not isinstance(data, dict):
            raise DagError("QE 的响应里没有 data", code="QE_FAILED")
        return data

    def execute(self, sql: str, *, max_rows: int, routing: list[Mapping[str, Any]] | None = None) -> pd.DataFrame:
        """执行一条查询。结果的行数超过 max_rows 时报错，不截断，所以多取一行来判断。"""
        data = self._post({"query": sql, "routingPolicy": [dict(policy) for policy in routing or []],
                           "context": {"limit": int(max_rows) + 1}})
        frame = self.to_frame(data)
        if len(frame) > max_rows:
            raise DagError(f"查询结果有 {len(frame)} 行以上，超过上限 {max_rows}", code="ROW_LIMIT")
        return frame

    def estimate(self, sql: str) -> int:
        """估计一条查询的行数，用于路由时的规模判定。接口没有单独的 explain，这里用一次计数查询来估计。"""
        data = self._post({"query": f"SELECT COUNT(*) FROM ({sql})", "context": {"limit": 1}})
        rows = data.get("results")
        first = rows[0] if isinstance(rows, list) and rows and isinstance(rows[0], dict) else {}
        return int(next(iter(first.values()), 0))

    @staticmethod
    def to_frame(data: dict) -> pd.DataFrame:
        """把接口返回的 data 转成表。列的顺序按 columns，每行是一个以列名为键的对象。"""
        columns, results = data.get("columns"), data.get("results")
        if not isinstance(columns, dict) or not isinstance(results, list):
            raise DagError("QE 返回的 data 里没有 columns 或 results", code="QE_FAILED")
        names = list(columns) + [key for row in results if isinstance(row, dict) for key in row if key not in columns]
        if not all(isinstance(row, dict) for row in results):
            raise DagError("QE 返回的 results 必须是由对象组成的数组", code="QE_FAILED")
        return pd.DataFrame(results, columns=names).reset_index(drop=True)


class SqliteQEClient:
    """QE 的替身：用本地的一个 SQLite 数据文件按 SQL 取数。只读打开，不会修改数据。"""

    name = "sqlite"

    def __init__(self, db_path: str | Path, table_map: Mapping[str, str] | None = None) -> None:
        self.db_path = Path(db_path)
        self.table_map = dict(table_map or {})

    def _connect(self) -> sqlite3.Connection:
        if not self.db_path.exists():
            raise DagError(f"数仓文件不存在：{self.db_path}", code="QE_UNAVAILABLE")
        return sqlite3.connect(f"{self.db_path.resolve().as_uri()}?mode=ro", uri=True)

    def resolve_table(self, name: str) -> str:
        """逻辑表名转成物理表名。没有登记映射的表名按物理表名使用。"""
        return self.table_map.get(name, name)

    def tables(self) -> list[str]:
        with closing(self._connect()) as conn:
            rows = conn.execute("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name").fetchall()
        return [row[0] for row in rows]

    def execute(self, sql: str, *, max_rows: int, routing: list[Mapping[str, Any]] | None = None) -> pd.DataFrame:
        """执行一条查询。结果的行数超过 max_rows 时报错，不截断。`routing` 在进程内用不到。"""
        try:
            with closing(self._connect()) as conn:
                cursor = conn.execute(f"SELECT * FROM ({sql}) LIMIT ?", (int(max_rows) + 1,))
                frame = pd.DataFrame(cursor.fetchall(), columns=[column[0] for column in cursor.description])
        except sqlite3.Error as exc:
            raise DagError(f"QE 执行 SQL 失败：{exc}", code="QE_FAILED") from exc
        if len(frame) > max_rows:
            raise DagError(f"查询结果有 {len(frame)} 行以上，超过上限 {max_rows}", code="ROW_LIMIT")
        return frame

    def estimate(self, sql: str) -> int:
        """估计一条查询的行数。用于路由时的规模判定。"""
        try:
            with closing(self._connect()) as conn:
                row = conn.execute(f"SELECT COUNT(*) FROM ({sql})").fetchone()
        except sqlite3.Error as exc:
            raise DagError(f"QE 估计查询规模失败：{exc}", code="QE_FAILED") from exc
        return int(row[0]) if row else 0


def empty_client() -> QEClient:
    """没有配置 QE 时使用的空实现：一旦被调用就报错，说明这个 DAG 需要配置 QE。"""

    class _Empty:
        def execute(self, sql: str, *, max_rows: int, routing=None) -> pd.DataFrame:
            raise DagError("没有配置 QE，无法执行 sql 节点", code="QE_UNAVAILABLE")

        def estimate(self, sql: str) -> int:
            raise DagError("没有配置 QE，无法估计查询规模", code="QE_UNAVAILABLE")

    return _Empty()


__all__ = ["QEClient", "HttpQEClient", "SqliteQEClient", "empty_client", "QE_URI"]
