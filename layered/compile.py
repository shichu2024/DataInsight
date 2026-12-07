"""Logical DAG → standard pipeline, physical rewrite and estimation."""
from __future__ import annotations

import copy
import json
import re
from typing import Any

from layered.operators import OPERATOR_SCOPE
from server import warehouse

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

AI_OPERATORS = list(OPERATOR_SCOPE["ai"])
SQL_OPERATORS = list(OPERATOR_SCOPE["sql"])


def logical_to_pipeline(dag: dict, pipeline_id: str = "pipeline") -> dict:
    """Convert a logical DAG (source/transform/analysis/sink) to a pipeline."""
    nodes = []
    for node in dag.get("nodes") or []:
        kind = str(node.get("kind") or "")
        node_id = str(node.get("id") or "")
        inputs = [str(x) for x in (node.get("inputs") or [])]
        params = dict(node.get("params") or {})
        if kind == "source":
            plugin = str(node.get("plugin") or "")
            if plugin == "result_source":
                nodes.append(
                    {
                        "id": node_id,
                        "kind": "source",
                        "type": "rows",
                        "params": params,
                    }
                )
                continue
            if plugin == "api_source":
                nodes.append(
                    {
                        "id": node_id,
                        "kind": "source",
                        "type": "api",
                        "params": params,
                    }
                )
                continue
            if plugin == "file_source":
                nodes.append(
                    {
                        "id": node_id,
                        "kind": "source",
                        "type": "file",
                        "params": params,
                    }
                )
                continue
            table = str(params.get("table") or "")
            sql = str(params.get("sql") or "").strip()
            if not sql:
                if not table:
                    raise ValueError(f"source {node_id} 缺少 table/sql")
                sql = f"SELECT * FROM {table}"
            nodes.append(
                {
                    "id": node_id,
                    "kind": "source",
                    "type": "sql",
                    "sql": sql,
                    "table": table,
                    "columns": params.get("columns") or [],
                }
            )
        elif kind in {"transform", "analysis"}:
            nodes.append(
                {
                    "id": node_id,
                    "kind": "operator",
                    "operator": str(node.get("plugin") or node.get("operator") or ""),
                    "inputs": inputs,
                    "params": params,
                }
            )
        elif kind == "sink":
            nodes.append(
                {
                    "id": node_id,
                    "kind": "sink",
                    "sink": {
                        "type": str(node.get("plugin") or params.get("type") or "table"),
                        "mode": str(params.get("mode") or "preview"),
                    },
                    "inputs": inputs,
                    "params": params,
                }
            )
        else:
            raise ValueError(f"未知节点类型: {kind}")
    if not nodes:
        raise ValueError("DAG 为空")
    return {
        "pipeline_version": "1.0",
        "pipeline_id": pipeline_id,
        "nodes": nodes,
    }


def _rewrite_sql(sql: str) -> str:
    text = sql.strip().rstrip(";")
    for logical, physical in LOGICAL_TABLE_MAP.items():
        text = re.sub(rf"\b{re.escape(logical)}\b", physical, text)
    return text


def rewrite_pipeline(pipeline: dict, security: dict | None = None) -> dict:
    """Rewrite source SQL to physical tables and inject row/tenant filters."""
    security = security or {}
    out = copy.deepcopy(pipeline)
    for node in out.get("nodes") or []:
        if node.get("kind") != "source":
            continue
        if node.get("type", "sql") != "sql":
            continue
        sql = _rewrite_sql(str(node.get("sql") or "SELECT 1"))
        filters = []
        row_filter = str(security.get("row_filter") or "").strip()
        if row_filter:
            filters.append(f"({row_filter})")
        tenant_filter = str(security.get("tenant_filter") or "").strip()
        if tenant_filter:
            filters.append(f"({tenant_filter})")
        domain_column = str(security.get("domain_column") or "").strip()
        domains = [str(d) for d in (security.get("domains") or []) if str(d).strip()]
        if domain_column and domains:
            quoted = ", ".join("'" + d.replace("'", "''") + "'" for d in domains)
            filters.append(f"{domain_column} IN ({quoted})")
        if filters:
            sql = f"SELECT * FROM ({sql}) AS _secured WHERE " + " AND ".join(filters)
        node["sql"] = sql
        node["physical"] = True
    return out


def estimate_pipeline(pipeline: dict) -> dict:
    rows = 0
    for node in pipeline.get("nodes") or []:
        if node.get("kind") != "source" or node.get("type", "sql") != "sql":
            continue
        sql = str(node.get("sql") or "")
        try:
            result = warehouse.query(f"SELECT COUNT(*) AS n FROM ({sql})", (), max_rows=1)
            value = result["rows"][0].get("n", 0) if result["rows"] else 0
            rows = max(rows, int(value or 0))
        except Exception:
            rows = max(rows, 0)
    return {
        "rows": rows,
        "bytes": rows * 256,
        "class": "small" if rows < 20000 else "large",
        "sources": sum(1 for n in pipeline.get("nodes") or [] if n.get("kind") == "source"),
    }


def pipeline_operators(pipeline: dict) -> list[str]:
    names = []
    for node in pipeline.get("nodes") or []:
        if node.get("kind") == "operator":
            name = str(node.get("operator") or "")
            if name:
                names.append(name)
    return names


def operators_in_onequery_scope(pipeline: dict) -> bool:
    implemented = {
        "filter", "project", "aggregate", "window", "sort", "limit", "union", "join", "sql", "query",
        *AI_OPERATORS,
    }
    return all(name in implemented for name in pipeline_operators(pipeline))
