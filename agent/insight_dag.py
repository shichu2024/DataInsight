"""把智能见解的分析计划翻译成逻辑 DAG 引擎的 DSL。

一次经营分析对应一个 DAG，共四类子任务：

    取数          orders     sql 节点：按分析窗口（短窗口再往前多取一段作为基线）和过滤条件读取订单
    日指标分析    daily      按天汇总，之后接质量检查、异常检测、动态阈值（按计划选择）
    月指标分析    monthly    按月汇总，之后接趋势分析、预测（按计划选择）
    品类贡献分析  contribution  窗口前后两段的品类收入变化（按计划选择）
    结果输出      out        sink 节点：一张表（有月度数据时是月度表，否则是日度表）和各项结论

子任务只在计划用到时才出现。中间的表只在 DAG 内部传递，写出去的是最后的那张表和各个结论。
"""

from __future__ import annotations

from typing import Any, Iterable, Mapping

from agent.nlu import build_insight_sqls

NAME = "经营洞察"
TABLE = "retail_sales"
ORDER_COLUMNS = ("order_date", "category", "revenue", "profit", "is_refund", "order_id", "status")
FILTER_COLUMNS = ("region", "category", "channel", "customer_type")

# 计划中的算子 → DAG 中的 python 节点。日度算子的输入是按天汇总的表，月度算子的输入是按月汇总的表。
DAILY_OPERATORS = {"quality": "quality_check", "anomaly": "anomaly_detect", "threshold": "threshold_detect"}
MONTHLY_OPERATORS = {"trend": "trend_analyze", "forecast": "forecast_analyze"}
CONTRIBUTION = "contribution"
OPERATOR_LABELS = {"daily_summary": "按天汇总", "monthly_summary": "按月汇总", "quality_check": "数据质量检查",
                   "anomaly_detect": "异常检测", "threshold_detect": "动态阈值", "trend_analyze": "趋势分析",
                   "forecast_analyze": "走势预测", "contribution_analyze": "贡献度分析"}


def analysis_window(intent) -> dict:
    """这次分析的时间范围。与直接取数时保持一致：窗口不足 90 天时往前多取 56 天作为基线。"""
    sqls = build_insight_sqls(intent)
    return {"start": sqls["start"], "end": sqls["end"], "fetch_start": sqls["fetch_start"],
            "window_days": sqls["window_days"], "lookback_days": sqls["lookback_days"],
            "label": getattr(intent, "date_label", "") or f"{sqls['start']} → {sqls['end']}"}


def _python(node_id: str, operator: str, upstream: str, params: Mapping[str, Any] | None = None) -> dict:
    node: dict[str, Any] = {"id": node_id, "type": "python", "operator": operator, "params": dict(params or {}),
                            "inputs": [{"ref": f"${{{upstream}}}"}]}
    return node


def build_insight_dsl(operators: Iterable[str], window: Mapping[str, str], filters: Mapping[str, Any] | None = None) -> dict:
    """按计划中的算子生成 DSL。计划里没有需要分析的算子时返回空字典。"""
    wanted = [op for op in operators if op in DAILY_OPERATORS or op in MONTHLY_OPERATORS or op == CONTRIBUTION]
    if not wanted:
        return {}
    conditions = [{"id": "status", "name": "status", "operator": "ne", "values": ["cancelled"]}]
    conditions += [{"id": key, "name": key, "operator": "eq", "values": [value]}
                   for key, value in (filters or {}).items() if key in FILTER_COLUMNS]
    dsl: dict[str, list[dict]] = {"取数": [{
        "id": "orders", "type": "sql",
        "params": {"table": TABLE, "columns": list(ORDER_COLUMNS),
                   "timeRange": {"timestamp": "order_date", "start": window["fetch_start"], "end": window["end"]},
                   "filter": {"conditions": conditions}},
    }]}
    daily = [op for op in wanted if op in DAILY_OPERATORS]
    if daily:
        nodes = [_python("daily", "daily_summary", "orders")]
        nodes += [_python(op, DAILY_OPERATORS[op], "daily", {"start": window["start"]} if op != "quality" else None) for op in daily]
        dsl["日指标分析"] = nodes
    monthly = [op for op in wanted if op in MONTHLY_OPERATORS]
    if monthly:
        nodes = [_python("monthly", "monthly_summary", "orders", {"start": window["start"]})]
        nodes += [_python(op, MONTHLY_OPERATORS[op], "monthly") for op in monthly]
        dsl["月指标分析"] = nodes
    if CONTRIBUTION in wanted:
        # 只做贡献度时也写出一张表：按天汇总的日度表。
        nodes = [] if (daily or monthly) else [_python("daily", "daily_summary", "orders")]
        dsl["品类贡献分析"] = nodes + [_python(CONTRIBUTION, "contribution_analyze", "orders",
                                                 {"start": window["start"], "end": window["end"]})]
    outputs = [{"ref": "${monthly}" if monthly else "${daily}"}]
    outputs += [{"ref": f"${{{op}.{op}}}"} for op in wanted]
    names = ["data", *wanted]
    dsl["结果输出"] = [{"id": "out", "type": "sink", "inputs": outputs, "outputs": names}]
    return dsl


__all__ = ["NAME", "ORDER_COLUMNS", "DAILY_OPERATORS", "MONTHLY_OPERATORS", "analysis_window", "build_insight_dsl"]
