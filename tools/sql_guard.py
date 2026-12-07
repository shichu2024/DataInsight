"""Read-only SQL guard.

The warehouse connection is already opened in SQLite read-only/query_only mode;
this is the second line of defence and the user-facing validation artifact.
"""
from __future__ import annotations

import re

FORBIDDEN = re.compile(
    r"\b(insert|update|delete|drop|alter|create|attach|detach|pragma|vacuum|reindex|replace|trigger)\b",
    re.I,
)
SUSPICIOUS = re.compile(r"\bsqlite_(master|schema|temp_master)\b", re.I)


class SQLRejected(ValueError):
    pass


def validate(sql: str, max_rows: int = 5000) -> str:
    cleaned = sql.strip()
    if not cleaned:
        raise SQLRejected("SQL 为空")
    if "--" in cleaned or "/*" in cleaned:
        raise SQLRejected("不允许 SQL 注释")
    if cleaned.endswith(";"):
        cleaned = cleaned[:-1].strip()
    if ";" in cleaned:
        raise SQLRejected("只允许单条语句")
    if not re.match(r"^(select|with)\b", cleaned, re.I):
        raise SQLRejected("只允许 SELECT / WITH 查询")
    if FORBIDDEN.search(cleaned):
        raise SQLRejected("检测到写操作或危险关键字")
    if SUSPICIOUS.search(cleaned):
        raise SQLRejected("不允许访问 SQLite 元数据")
    if not re.search(r"\blimit\b", cleaned, re.I):
        cleaned = f"{cleaned}\nLIMIT {max_rows}"
    return cleaned


def summary(sql: str) -> dict:
    checks = [
        {"label": "单条语句", "pass": ";" not in sql.strip().rstrip(";")},
        {"label": "只读 SELECT", "pass": bool(re.match(r"^(select|with)\b", sql.strip(), re.I))},
        {"label": "无写操作", "pass": not bool(FORBIDDEN.search(sql))},
        {"label": "行数上限", "pass": bool(re.search(r"\blimit\b", sql, re.I))},
    ]
    return {"checks": checks, "passed": all(c["pass"] for c in checks), "dialect": "SQLite 3"}
