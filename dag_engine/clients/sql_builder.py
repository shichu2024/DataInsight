"""SQL 组装：把 sql 节点的参数组装成 SQL（D40）。组装规则见 sdd/design.md 第 6 节。"""

from __future__ import annotations

import re
from datetime import datetime, timedelta
from typing import Any, Mapping

from dag_engine.criteria import eval_tree, parse_criteria
from dag_engine.errors import DagError

_IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z_][A-Za-z0-9_]*)?$")
_GRANULARITY = re.compile(r"^(\d+)(s|m|h|d|w|mo)$", re.I)
_RELATIVE = re.compile(r"^now-(\d+)(seconds?|secs?|s|minutes?|mins?|m|hours?|hrs?|h|days?|d|weeks?|w|months?|mo)$", re.I)
_LITERAL = re.compile(r"^\d{4}-\d{2}-\d{2}(?:[ T]\d{2}:\d{2}(?::\d{2})?)?$")
_UNIT_SECONDS = {"s": 1, "m": 60, "h": 3600, "d": 86400, "w": 604800}
_NUMBER = re.compile(r"^-?\d+(\.\d+)?$")


def quote(name: str) -> str:
    """给标识符加引号。只接受字母、数字、下划线，可以带一层表名前缀；其余一律报错，避免被拼进 SQL。"""
    if not isinstance(name, str) or not _IDENT.match(name):
        raise DagError(f"标识符不合法：{name!r}，只允许字母、数字、下划线，可以写成 表名.列名", code="SQL_IDENTIFIER")
    return ".".join(f'"{part}"' for part in name.split("."))


def _literal(value: Any) -> str:
    if isinstance(value, bool) or value is None:
        raise DagError(f"条件的取值不合法：{value!r}", code="SQL_VALUE")
    if isinstance(value, (int, float)) or (isinstance(value, str) and _NUMBER.match(value)):
        return str(value)
    return "'" + str(value).replace("'", "''") + "'"


def time_literal(expression: str, now: datetime) -> str:
    """把时间表达式转成 SQL 中的时间常量。"""
    text = expression.strip()
    if text == "now":
        return f"'{now.strftime('%Y-%m-%d %H:%M:%S')}'"
    relative = _RELATIVE.match(text)
    if relative:
        amount, unit = int(relative.group(1)), relative.group(2)[:2].lower()
        seconds = amount * (2592000 if unit == "mo" else _UNIT_SECONDS[unit[0]])
        return f"'{(now - timedelta(seconds=seconds)).strftime('%Y-%m-%d %H:%M:%S')}'"
    if _LITERAL.match(text):
        try:
            datetime.fromisoformat(text.replace("T", " "))
        except ValueError as exc:
            raise DagError(f"时间表达式不合法：{expression!r}，不是有效的日期时间", code="SQL_TIME") from exc
        return f"'{text.replace('T', ' ')}'"
    raise DagError(f"时间表达式不合法：{expression!r}，可以写 now、now-7days、2026-12-01 或 2026-12-01 08:00:00",
                   code="SQL_TIME")


def _column(name: str, table_map: Mapping[str, str]) -> str:
    """列名可以带表名前缀。前缀是逻辑表名时，换成对应的物理表名。"""
    table, _, column = name.partition(".")
    return f"{quote(table_map.get(table, table))}.{quote(column)}" if column else quote(name)


def _condition_sql(cond: dict, table_map: Mapping[str, str]) -> str:
    column = _column(cond["name"], table_map)
    values = cond.get("values") or []
    op = cond["operator"]
    if op == "is_null":
        return f"{column} IS NULL"
    if op == "not_null":
        return f"{column} IS NOT NULL"
    if op in ("in", "not_in"):
        if not values:
            raise DagError(f"条件 {cond.get('id', cond['name'])} 的 operator 是 {op}，需要 values", code="SQL_VALUE")
        return f"{column} {'IN' if op == 'in' else 'NOT IN'} ({', '.join(_literal(v) for v in values)})"
    if op == "between":
        if len(values) < 2:
            raise DagError(f"条件 {cond.get('id', cond['name'])} 的 operator 是 between，需要两个值", code="SQL_VALUE")
        return f"{column} BETWEEN {_literal(values[0])} AND {_literal(values[1])}"
    if len(values) < 1:
        raise DagError(f"条件 {cond.get('id', cond['name'])} 的 operator 是 {op}，需要一个值", code="SQL_VALUE")
    sql_op = {"eq": "=", "ne": "<>", "gt": ">", "ge": ">=", "lt": "<", "le": "<=",
              "like": "LIKE", "not_like": "NOT LIKE"}.get(op)
    if sql_op is None:
        raise DagError(f"不支持的 operator：{op!r}", code="SQL_OPERATOR")
    return f"{column} {sql_op} {_literal(values[0])}"


def filter_sql(flt: dict, table_map: Mapping[str, str] | None = None) -> str:
    """把 filter（conditions 和 criteria）组装成 WHERE 中的一个条件表达式。没有条件时返回空串。"""
    mapping = table_map or {}
    conditions = flt.get("conditions") or []
    if not conditions:
        return ""
    by_id = {str(c["id"]): c for c in conditions}
    tree = parse_criteria(flt.get("criteria"), [str(c["id"]) for c in conditions])
    result = eval_tree(tree, lambda cid: _condition_sql(by_id[cid], mapping), _combine, lambda item: f"NOT ({item})")
    return result or ""


def _combine(op: str, parts: list) -> str:
    return f"({(' AND ' if op == 'and' else ' OR ').join(parts)})"


def build_sql(params: Mapping[str, Any], *, table_map: Mapping[str, str] | None = None,
              now: datetime | None = None, warnings: list[str] | None = None) -> str:
    """把 sql 节点的参数组装成一条 SELECT 语句。产生的告警追加到 warnings。"""
    now = now or datetime.now()
    warnings = warnings if warnings is not None else []
    tables = params["table"] if isinstance(params["table"], list) else [params["table"]]
    mapping = table_map or {}

    def physical(name: str) -> str:
        return quote(mapping.get(name, name))

    columns = params.get("columns") or ["*"]
    select = ", ".join("*" if c == "*" else _column(c, mapping) for c in columns)
    joins = params.get("joins") or []
    if len(tables) > 1 and len(joins) != len(tables) - 1:
        raise DagError(f"关联 {len(tables)} 张表时，joins 必须有 {len(tables) - 1} 个元素", code="SQL_JOIN")
    from_clause = physical(tables[0])
    for table, join in zip(tables[1:], joins):
        on = " AND ".join(f"{_column(left, mapping)} = {_column(right, mapping)}" for left, right in join["on"])
        from_clause += f' {join.get("type", "inner").upper()} JOIN {physical(table)} ON {on}'
    where = []
    time_range = params.get("timeRange")
    if time_range:
        start, end = time_literal(time_range["start"], now), time_literal(time_range["end"], now)
        if start > end:
            start, end = end, start
            warnings.append(f"timeRange 的起点晚于终点（{time_range['start']} ~ {time_range['end']}），组装时已经对调")
        where.append(f"{_column(time_range['timestamp'], mapping)} BETWEEN {start} AND {end}")
    if "dataGranularity" in params:
        if not _GRANULARITY.match(str(params["dataGranularity"])):
            raise DagError(f"dataGranularity 的写法不合法：{params['dataGranularity']!r}，应写成 15m、1h、1d 这样",
                           code="SQL_GRANULARITY")
        warnings.append(f"dataGranularity={params['dataGranularity']} 已通过校验，当前版本不改变 SQL")
    condition = filter_sql(params.get("filter") or {}, mapping)
    if condition:
        where.append(condition)
    sql = f"SELECT {select} FROM {from_clause}"
    if where:
        sql += " WHERE " + " AND ".join(where)
    return sql


__all__ = ["build_sql", "filter_sql", "quote", "time_literal"]
