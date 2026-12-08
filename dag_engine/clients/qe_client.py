"""QE 客户端的接口和当前项目的替身（Q47、D4）。

引擎只依赖 `QEClient` 接口。对接真实的查询引擎时，再增加一个实现类，通过 EngineConfig 传入。
"""

from __future__ import annotations

import sqlite3
from contextlib import closing
from pathlib import Path
from typing import Mapping, Protocol

import pandas as pd

from dag_engine.errors import DagError


class QEClient(Protocol):
    """执行 SQL 的查询引擎。"""

    def execute(self, sql: str, *, max_rows: int) -> pd.DataFrame: ...

    def estimate(self, sql: str) -> int: ...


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

    def execute(self, sql: str, *, max_rows: int) -> pd.DataFrame:
        """执行一条查询。结果的行数超过 max_rows 时报错，不截断。"""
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
        def execute(self, sql: str, *, max_rows: int) -> pd.DataFrame:
            raise DagError("没有配置 QE，无法执行 sql 节点", code="QE_UNAVAILABLE")

        def estimate(self, sql: str) -> int:
            raise DagError("没有配置 QE，无法估计查询规模", code="QE_UNAVAILABLE")

    return _Empty()


__all__ = ["QEClient", "SqliteQEClient", "empty_client"]
