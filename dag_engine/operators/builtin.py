"""v1 的四个算子（D13）。统一入口是 run_operator(name, df, registry, **params)。"""

from __future__ import annotations

from typing import Any

import pandas as pd

from dag_engine.criteria import eval_tree, parse_criteria
from dag_engine.errors import DagError
from dag_engine.runtime.registry import ALL, KEYS, SUMMARY, TABLE, OperatorRegistry, OperatorSpec, column_names

AGG_FUNCS = ("sum", "mean", "min", "max", "count", "nunique", "std", "median")


def _column(df: pd.DataFrame, name: str) -> str:
    if name not in df.columns:
        raise DagError(f"列 {name!r} 不存在", code="MISSING_COLUMN", rule="V4")
    return name


def _column_values(df: pd.DataFrame, name: str) -> pd.Series:
    return df[_column(df, name)]


# ---------------------------------------------------------------- filter_sort

def _mask(df: pd.DataFrame, cond: dict) -> pd.Series:
    values = cond.get("values") or []
    op = cond["operator"]
    series = _column_values(df, cond["name"])

    def scalar(index: int):
        if len(values) <= index:
            raise DagError(f"条件 {cond.get('id') or cond['name']} 的 operator 是 {op}，需要第 {index + 1} 个值", code="DSL_PARAM")
        return values[index]

    if op == "is_null":
        return series.isna()
    if op == "not_null":
        return series.notna()
    if op == "in":
        return series.isin(values)
    if op == "not_in":
        return ~series.isin(values)
    if op == "between":
        return (series >= scalar(0)) & (series <= scalar(1))
    left, right = series, scalar(0)
    if op == "like":
        return series.astype(str).str.contains(str(right), regex=False)
    if op == "not_like":
        return ~series.astype(str).str.contains(str(right), regex=False)
    compare = {"eq": left.eq, "ne": left.ne, "gt": left.gt, "ge": left.ge, "lt": left.lt, "le": left.le}.get(op)
    if compare is None:
        raise DagError(f"不支持的 operator：{op!r}", code="DSL_PARAM")
    return compare(right)


def filter_sort(df: pd.DataFrame, *, filters: list | None = None, criteria: str | None = None,
                sort_by: list | None = None, limit: int | None = None) -> pd.DataFrame:
    """按条件过滤行，再排序、取前 N 行。条件的写法与 sql 节点的 conditions 相同。"""
    conditions = [c for c in (filters or []) if isinstance(c, dict)]
    unknown = [c.get("operator") for c in conditions if c.get("operator") not in _OPERATORS]
    if unknown:
        raise DagError(f"filter_sort 不支持的 operator：{', '.join(map(str, unknown))}", code="DSL_PARAM")
    tree = parse_criteria(criteria, [str(c.get("id", i)) for i, c in enumerate(conditions)])
    by_id = {str(c.get("id", i)): c for i, c in enumerate(conditions)}
    mask = eval_tree(tree, lambda cid: _mask(df, by_id[cid]), _combine, lambda m: ~m)
    result = df[mask] if mask is not None else df
    for item in sort_by or []:
        spec = {"name": item} if isinstance(item, str) else item
        result = result.sort_values(_column(result, spec["name"]), ascending=not bool(spec.get("desc")), kind="stable")
    if limit is not None:
        result = result.head(int(limit))
    return result.reset_index(drop=True)


_OPERATORS = {"eq", "ne", "gt", "ge", "lt", "le", "in", "not_in", "like", "not_like", "is_null", "not_null", "between"}


def _combine(op: str, masks: list):
    result = masks[0]
    for mask in masks[1:]:
        result = (result & mask) if op == "and" else (result | mask)
    return result


# ---------------------------------------------------------------- groupby_agg

def agg_column_name(column: str, how: str, many: bool) -> str:
    """输出列名的规则（01_DSL.md 第 4 节）：一列一种聚合时沿用原列名；多种时为 列名_聚合方式；计数一律为 列名_count。"""
    return f"{column}_{how}" if how == "count" or many else column


def groupby_agg(df: pd.DataFrame, *, group_by: list | None = None, aggs: dict | None = None) -> pd.DataFrame:
    """按 group_by 分组聚合。aggs 写成 {列: 聚合方式 或 [聚合方式]}；不写 group_by 时对整张表聚合。"""
    aggs = aggs or {}
    plan: list[tuple[str, str, str]] = []   # 输出列名, 原列名, 聚合方式
    for column, how in aggs.items():
        _column(df, column)
        hows = list(how) if isinstance(how, (list, tuple)) else [how]
        for h in hows:
            if h not in AGG_FUNCS:
                raise DagError(f"不支持的聚合方式 {h!r}，可用：{', '.join(AGG_FUNCS)}", code="DSL_PARAM")
            plan.append((agg_column_name(column, h, len(hows) > 1), column, h))
    names = [name for name, _, _ in plan]
    if len(set(names)) != len(names):
        raise DagError(f"聚合结果的列名重复：{', '.join(sorted(names))}", code="DSL_PARAM")
    keys = [_column(df, col) for col in (group_by or [])]
    if not plan:
        if not keys:
            return pd.DataFrame({"count": [len(df)]})
        return df.groupby(keys, dropna=False, sort=True).size().rename("count").reset_index()
    if not keys:                                   # 对整张表聚合，每个聚合方式得到一个数
        return pd.DataFrame({name: [getattr(df[column], how)()] for name, column, how in plan})
    grouped = df.groupby(keys, dropna=False, sort=True)
    return pd.concat([getattr(grouped[column], how)().rename(name) for name, column, how in plan], axis=1).reset_index()


# ---------------------------------------------------------------- missing_values

def missing_values(df: pd.DataFrame, *, columns: list | None = None) -> pd.DataFrame:
    """统计每一列的缺失情况，每个候选列一行。"""
    names = [_column(df, col) for col in columns] if columns else [str(c) for c in df.columns]
    total = len(df)
    counts = [int(df[name].isna().sum()) for name in names]
    return pd.DataFrame({"column": names, "missing_count": counts,
                         "missing_rate": [round(c / total, 6) if total else 0.0 for c in counts],
                         "rows": total})


# ---------------------------------------------------------------- summary_stats

def summary_stats(df: pd.DataFrame, *, columns: list[str]) -> dict:
    """数值列的统计量。输出是一个结论对象，包含图表规格、统计表和一句话结论。"""
    names = [_column(df, col) for col in columns]
    stats, values = [], {}
    for name in names:
        series = pd.to_numeric(df[name], errors="coerce")
        values[name] = series
        stats.append({"column": name, "count": int(series.count()),
                      **{key: _number(value) for key, value in
                         series.describe(percentiles=[0.25, 0.5, 0.75]).items()}})
    metrics = ("mean", "std", "min", "max")
    chart = {"type": "bar", "title": "各列的统计量", "labels": names,
             "series": [{"name": metric, "values": [_number(getattr(values[name], metric)()) for name in names]}
                        for metric in metrics]}
    top = max((n for n in names if values[n].notna().any()), key=lambda n: abs(_number(values[name].mean())), default=None)
    text = f"共统计 {len(names)} 个数值列" + (f"，均值绝对值最大的是 {top}" if top else "")
    return {"chart": chart, "stats": stats, "text": text}


def _number(value) -> float | None:
    return None if pd.isna(value) else round(float(value), 6)


BUILTIN_SPECS = (
    OperatorSpec("filter_sort", TABLE, (), ("filters", "criteria", "sort_by", "limit"),
                 columns_at=(("filters", ALL, "name"), ("sort_by", ALL, "name")),
                 description="按条件过滤行，再排序、取前 N 行", run=filter_sort),
    OperatorSpec("groupby_agg", TABLE, ("aggs",), ("group_by",), columns_at=(("group_by", ALL), ("aggs", KEYS)),
                 description="按列分组聚合", run=groupby_agg),
    OperatorSpec("missing_values", TABLE, (), ("columns",), columns_at=(("columns", ALL),),
                 description="统计每一列的缺失情况", run=missing_values),
    OperatorSpec("summary_stats", SUMMARY, ("columns",), (), output_keys=("chart", "stats", "text"),
                 columns_at=(("columns", ALL),), description="数值列的统计量", run=summary_stats),
)


def builtin_registry() -> OperatorRegistry:
    return OperatorRegistry(BUILTIN_SPECS)


def run_operator(name: str, df: pd.DataFrame, registry: OperatorRegistry | None = None, **params: Any) -> Any:
    """算子的统一入口：输入是一个 DataFrame，参数来自 python 节点的 params。"""
    registry = registry or builtin_registry()
    spec = registry.get(name)
    for message in registry.param_errors(name, params):
        raise DagError(message, code="DSL_PARAM", rule="V3")
    for column in column_names(spec, params):
        if column not in df.columns:
            raise DagError(f"参数中使用的列 {column!r} 不在上游数据中（可用的列：{', '.join(map(str, df.columns))}）",
                           code="MISSING_COLUMN", rule="V4")
    result = spec.run(df.reset_index(drop=True), **params)
    if spec.kind == TABLE and not isinstance(result, pd.DataFrame):
        raise DagError(f"表型算子 {name} 的输出必须是一张表", code="OPERATOR_OUTPUT")
    return result
