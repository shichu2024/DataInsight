"""Deterministic insight summary with evidence and confidence.

The summary is generated from real execution results only; it never invents
numbers.  It is intentionally simple and can later be replaced by an LLM
narrative while keeping the same evidence contract.
"""
from __future__ import annotations

from typing import Any


def _number(value: Any) -> float | None:
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def summarize(plan: dict | None, result: dict) -> dict:
    plan = plan or {}
    rows = result.get("rows") or []
    errors = result.get("errors") or []
    stages = result.get("stages") or {}
    files = result.get("files") or []
    subtasks = plan.get("subtasks") or []
    level = plan.get("level") or "L1"
    source = (plan.get("source") or {}).get("type", "unknown")
    findings: list[dict] = []
    evidence: list[dict] = []

    if errors:
        headline = "分析完成，但存在执行错误，结论仅覆盖成功部分。"
        confidence = 0.45
    elif not rows:
        headline = "分析完成，但结果为空；请检查数据范围或过滤条件。"
        confidence = 0.3
    else:
        headline = f"{level} 分析完成：基于 {source} 数据执行 {len(subtasks)} 个子任务，返回 {len(rows)} 行结果。"
        confidence = 0.85 if subtasks else 0.7

    if rows:
        numeric_keys = [k for k in rows[0] if _number(rows[0][k]) is not None]
        delta_key = next((k for k in numeric_keys if "delta" in k.lower()), None)
        contribution_key = next((k for k in numeric_keys if "contribution" in k.lower()), None)
        value_key = next((k for k in numeric_keys if k not in {delta_key, contribution_key}), None)
        dimension_key = next((k for k in rows[0] if k not in numeric_keys), None)
        if delta_key and dimension_key:
            ordered = sorted(rows, key=lambda r: abs(_number(r.get(delta_key)) or 0), reverse=True)
            top = ordered[0]
            findings.append(
                {
                    "title": f"{top.get(dimension_key)} 的变化最大",
                    "summary": f"{top.get(dimension_key)} 的 {delta_key} 为 {_number(top.get(delta_key)):+.2f}",
                    "evidence": [f"{dimension_key}={top.get(dimension_key)}", f"{delta_key}={top.get(delta_key)}"],
                    "severity": "warning" if (_number(top.get(delta_key)) or 0) < 0 else "info",
                }
            )
        elif contribution_key and dimension_key:
            ordered = sorted(rows, key=lambda r: abs(_number(r.get(contribution_key)) or 0), reverse=True)
            top = ordered[0]
            findings.append(
                {
                    "title": f"{top.get(dimension_key)} 贡献最大",
                    "summary": f"{top.get(dimension_key)} 的贡献为 {_number(top.get(contribution_key)):+.1f}%",
                    "evidence": [f"{dimension_key}={top.get(dimension_key)}", f"{contribution_key}={top.get(contribution_key)}"],
                    "severity": "info",
                }
            )
        elif value_key and dimension_key:
            ordered = sorted(rows, key=lambda r: _number(r.get(value_key)) or 0, reverse=True)
            top = ordered[0]
            findings.append(
                {
                    "title": f"{top.get(dimension_key)} 的 {value_key} 最高",
                    "summary": f"{top.get(dimension_key)} 的 {value_key} 为 {_number(top.get(value_key)):,.2f}",
                    "evidence": [f"{dimension_key}={top.get(dimension_key)}", f"{value_key}={top.get(value_key)}"],
                    "severity": "info",
                }
            )

    for node_id, stage_rows in list(stages.items())[:5]:
        evidence.append({"type": "stage", "node": node_id, "rows": len(stage_rows), "sample": stage_rows[:3]})
    for file in files:
        evidence.append({"type": "file", "filename": file.get("filename"), "rows": file.get("rows"), "path": file.get("path")})
    if errors:
        evidence.extend({"type": "error", "message": str(e)} for e in errors[:5])

    recommendations = []
    if findings:
        recommendations.append("优先复核贡献最大的对象，并结合拓扑/事件日历确认原因。")
    if files:
        recommendations.append("结果文件已写入 data/insight_results，可用于报告或二次分析。")
    if not recommendations:
        recommendations.append("补充数据范围或调整过滤条件后重试。")

    return {
        "headline": headline,
        "findings": findings,
        "evidence": evidence,
        "recommendations": recommendations,
        "confidence": confidence,
        "execution": {
            "path": result.get("path"),
            "status": result.get("status"),
            "row_count": result.get("row_count", 0),
            "backend": result.get("backend"),
            "errors": errors,
        },
    }
