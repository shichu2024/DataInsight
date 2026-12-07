"""Read-only access to the demo retail warehouse."""
from __future__ import annotations

import sqlite3
import time
from contextlib import contextmanager
from pathlib import Path

from config import MAX_SQL_ROWS, WAREHOUSE_DB
from server.logging_setup import get_logger
from server.schema import TABLE_META, dataset_profile

log = get_logger("warehouse")


def ensure_database() -> None:
    if WAREHOUSE_DB.exists():
        return
    from scripts.seed_data import build

    build(force=False)


@contextmanager
def connection():
    ensure_database()
    con = sqlite3.connect(f"file:{WAREHOUSE_DB.as_posix()}?mode=ro", uri=True, timeout=30)
    con.row_factory = sqlite3.Row
    try:
        con.execute("PRAGMA query_only=ON")
        yield con
    finally:
        con.close()


def query(sql: str, params: tuple = (), max_rows: int = MAX_SQL_ROWS) -> dict:
    started = time.perf_counter()
    with connection() as con:
        cur = con.execute(sql, params)
        rows = cur.fetchmany(max_rows + 1)
        columns = [d[0] for d in cur.description] if cur.description else []
        truncated = len(rows) > max_rows
        rows = rows[:max_rows]
        elapsed = (time.perf_counter() - started) * 1000
    if elapsed > 800:
        log.warning("slow query ms=%.1f rows=%d sql=%s", elapsed, len(rows), " ".join(sql.split())[:240])
    return {
        "columns": columns,
        "rows": [dict(r) for r in rows],
        "row_count": len(rows),
        "truncated": truncated,
        "elapsed_ms": round(elapsed, 1),
        "sql": sql,
    }


def scalar(sql: str, params: tuple = ()):
    with connection() as con:
        row = con.execute(sql, params).fetchone()
        return row[0] if row else None


def table_counts() -> dict[str, int]:
    counts = {}
    with connection() as con:
        for table in TABLE_META:
            try:
                counts[table] = int(con.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0])
            except sqlite3.Error:
                counts[table] = 0
    return counts


def profile() -> dict:
    base = dataset_profile()
    try:
        counts = table_counts()
        for table in base["tables"]:
            table["rows"] = counts.get(table["name"], table["rows"])
        base["total_rows"] = sum(counts.values())
        base["size_mb"] = round(Path(WAREHOUSE_DB).stat().st_size / 1024 / 1024, 1)
        base["engine"] = "SQLite · 本地镜像"
        base["status"] = "已连接"
    except Exception as exc:  # pragma: no cover - defensive
        base["status"] = f"不可用: {exc}"
    return base


def latest_month() -> str:
    return str(scalar("SELECT MAX(order_month) FROM fact_orders") or "2026-10")


def order_date_range() -> tuple[str, str]:
    with connection() as con:
        row = con.execute("SELECT MIN(order_date), MAX(order_date) FROM fact_orders").fetchone()
    return (row[0], row[1]) if row else ("", "")


def estimate_scan(start: str | None = None, end: str | None = None) -> dict:
    where = []
    params: list = []
    if start:
        where.append("order_date >= ?")
        params.append(start)
    if end:
        where.append("order_date <= ?")
        params.append(end)
    clause = (" WHERE " + " AND ".join(where)) if where else ""
    rows = scalar(f"SELECT COUNT(*) FROM fact_orders{clause}", tuple(params)) or 0
    # Approximate the physical bytes touched; 312 bytes per order row.
    return {"rows": int(rows), "bytes": int(rows) * 312, "where": clause, "params": params}
