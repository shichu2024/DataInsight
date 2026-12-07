"""Standard source inference.

Given a natural-language question and optional context hints, decide which
source plugin should feed the insight DAG:

* result_source: existing query/skill result
* api_source: REST endpoint mentioned in the question
* file_source: CSV/JSON/Parquet path or result file
* sql_source: default database read

The module only produces a logical source node; physical read/rewrite is done
by OneQuery / Compute Engine.
"""
from __future__ import annotations

import re

SOURCE_PLUGINS = {
    "result": "result_source",
    "api": "api_source",
    "file": "file_source",
    "sql": "sql_source",
}


def _has(question: str, pattern: str) -> bool:
    return bool(re.search(pattern, question, re.I))


def detect_source(question: str, context: dict | None = None) -> dict:
    context = context or {}
    if context.get("result_id") or _has(question, r"刚才|上面|已有结果|这张表|选中的|结果集|部分数据"):
        return {
            "type": "result",
            "plugin": "result_source",
            "params": {
                "result_id": context.get("result_id") or "latest_result",
                "version": int(context.get("result_version") or 1),
                "selection": context.get("selection") or {"type": "all"},
            },
        }
    url = re.search(r"https?://[^\s，。]+", question)
    if url:
        return {
            "type": "api",
            "plugin": "api_source",
            "params": {
                "url": url.group(0),
                "method": str(context.get("method") or "GET").upper(),
                "headers": context.get("headers") or {},
                "query": context.get("query") or {},
                "body": context.get("body") or {},
                "data_path": context.get("data_path", ""),
                "columns": context.get("columns", []),
            },
        }
    file_match = re.search(r"([\w./\\-]+\.(?:csv|json|jsonl|parquet))", question, re.I)
    if file_match or _has(question, r"文件|本地数据|临时文件"):
        path = str(context.get("file_path") or (file_match.group(1) if file_match else ""))
        return {
            "type": "file",
            "plugin": "file_source",
            "params": {
                "path": path,
                "format": str(context.get("format") or ""),
                "data_path": context.get("data_path", ""),
                "columns": context.get("columns", []),
            },
        }
    entity_match = re.search(r"\b[A-Z]{2,}-\d+\b", question)
    sql = str(context.get("sql") or "")
    if entity_match and "device_id" in sql.lower() and entity_match.group(0) not in sql:
        sql = f"SELECT * FROM ({sql}) WHERE device_id = '{entity_match.group(0)}'"
    return {
        "type": "sql",
        "plugin": "sql_source",
        "params": {
            "datasource": context.get("datasource") or "DTE",
            "sql": sql,
            "table": context.get("table") or "retail_sales",
        },
    }
