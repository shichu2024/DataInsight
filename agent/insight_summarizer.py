"""洞察结果的总结：结论、证据和置信度。

总结只根据 DAG 引擎的实际运行结果生成，不编造数字。以后可以换成由大模型撰写，证据的格式保持不变。
"""
from __future__ import annotations

from typing import Any


def _number(value: Any) -> float | None:
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def summarize(plan: dict | None, result: dict) -> dict:
    """根据一次运行的结果（DagEngine.run 的返回值）生成总结。"""
    plan = plan or {}
    outputs = result.get("outputs") or {}
    rows = (outputs.get("data") or {}).get("preview") or []
    error = result.get("error")
    # 有表格输出但一行都没有，和没有输出一样，都说明数据范围里没有数据。
    empty_table = any(output.get("kind") == "table" and not output.get("rows") for output in outputs.values())
    steps = plan.get("steps") or []
    level = plan.get("level") or "L1"
    source = (plan.get("source") or {}).get("type", "unknown")
    engine = (result.get("route") or {}).get("engine")
    findings: list[dict] = []
    evidence: list[dict] = []

    if error:
        headline = f"分析没有完成：{error.get('message')}"
        confidence = 0.2
    elif not outputs or empty_table:
        headline = "分析完成，但结果为空；请检查数据范围或过滤条件。"
        confidence = 0.3
    elif not rows:
        headline = f"{level} 分析完成：基于 {source} 数据执行 {len(steps)} 个分析步骤，产出 {len(outputs)} 项输出（不含表格）。"
        confidence = 0.7
    else:
        headline = f"{level} 分析完成：基于 {source} 数据执行 {len(steps)} 个分析步骤，返回 {len(rows)} 行结果。"
        confidence = 0.8

    if rows:
        numeric_keys = [key for key in rows[0] if _number(rows[0][key]) is not None]
        # 数值列里取各行绝对值之和最大的那一列作为指标列：汇总结果里它是销售额一类的度量，而不是 是否退款 这类标志位。
        value_key = max(numeric_keys, key=lambda key: sum(abs(_number(row.get(key)) or 0) for row in rows)) if numeric_keys else None
        dimension_key = next((key for key in rows[0] if key not in numeric_keys), None)
        if value_key and dimension_key:
            top = max(rows, key=lambda row: _number(row.get(value_key)) or 0)
            findings.append({
                "title": f"{top.get(dimension_key)} 的 {value_key} 最高",
                "summary": f"{top.get(dimension_key)} 的 {value_key} 为 {_number(top.get(value_key)):,.2f}",
                "evidence": [f"{dimension_key}={top.get(dimension_key)}", f"{value_key}={top.get(value_key)}"],
                "severity": "info",
            })
    text = outputs.get("text")
    if text and text.get("value"):
        findings.append({"title": "统计结论", "summary": str(text["value"]), "evidence": [], "severity": "info"})

    for name, output in outputs.items():
        evidence.append({"type": "output", "name": name, "kind": output.get("kind"), "rows": output.get("rows"),
                         "location": output.get("location")})
    if error:
        evidence.append({"type": "error", "code": error.get("code"), "node": error.get("node_id"),
                         "message": error.get("message")})

    recommendations = []
    if error:
        recommendations.append("按错误提示修正 DSL 中对应的节点后重新运行。")
    elif not outputs or empty_table:
        recommendations.append("补充数据范围或调整过滤条件后重试。")
    else:
        recommendations.append("结合业务口径核对占比最大的对象，再决定是否下钻。")

    return {
        "headline": headline,
        "findings": findings,
        "evidence": evidence,
        "recommendations": recommendations,
        "confidence": confidence,
        "execution": {
            "status": result.get("status"),
            "engine": engine,
            "run_id": result.get("run_id"),
            "row_count": (outputs.get("data") or {}).get("rows", 0),
            "elapsed_ms": result.get("elapsed_ms"),
            "error": error,
        },
    }
