"""Local pipeline executor used by OneQuery and the local skill engine."""
from __future__ import annotations

import csv
import json
import os
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import date, datetime
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

from layered import operators as ops
from server import warehouse

ROOT = Path(__file__).resolve().parents[1]
FILE_SINK_DIR = ROOT / "data" / "insight_results"


def run_local(
    pipeline: dict,
    result_sources: dict[str, Any] | None = None,
    max_rows: int = 5000,
) -> dict:
    started = time.perf_counter()
    nodes = list(pipeline.get("nodes") or [])
    node_map = {str(n.get("id")): n for n in nodes}
    frames: dict[str, pd.DataFrame] = {}
    done: set[str] = set()
    errors: list[str] = []

    pending = [n for n in nodes if str(n.get("id")) in node_map]
    while pending:
        progressed = False
        for node in list(pending):
            node_id = str(node.get("id"))
            inputs = [str(x) for x in (node.get("inputs") or [])]
            if any(i not in done for i in inputs):
                continue
            try:
                frame = _execute_node(node, inputs, frames, result_sources or {})
                if frame is not None:
                    frames[node_id] = frame
                done.add(node_id)
            except Exception as exc:  # noqa: BLE001 - report per-node error
                errors.append(f"{node_id}: {exc}")
                frames[node_id] = pd.DataFrame()
                done.add(node_id)
            pending.remove(node)
            progressed = True
        if not progressed:
            break

    outputs: dict[str, list[dict]] = {}
    files: list[dict] = []
    sink_frames: list[pd.DataFrame] = []
    for node in nodes:
        if node.get("kind") != "sink":
            continue
        input_ids = [str(x) for x in (node.get("inputs") or [])]
        frame = frames.get(input_ids[0]) if input_ids else None
        if frame is None:
            frame = pd.DataFrame()
        sink_frames.append(frame)
        outputs[str(node.get("id"))] = _rows(frame, max_rows)
        sink = node.get("sink") or {}
        if str(sink.get("type") or "") == "file":
            files.append(_write_file(node, frame))

    if sink_frames:
        primary = sink_frames[0]
    elif frames:
        primary = list(frames.values())[-1]
    else:
        primary = pd.DataFrame()

    rows = _rows(primary, max_rows)
    stages = {
        str(node.get("id")): _rows(frames[str(node.get("id"))], 50)
        for node in nodes
        if node.get("kind") == "operator" and str(node.get("id")) in frames
    }
    return {
        "rows": rows,
        "columns": [str(c) for c in primary.columns],
        "row_count": int(len(primary)),
        "outputs": outputs,
        "stages": stages,
        "files": files,
        "errors": errors,
        "elapsed_ms": round((time.perf_counter() - started) * 1000, 1),
    }


def _execute_node(node: dict, inputs: list[str], frames: dict[str, pd.DataFrame], result_sources: dict[str, Any]) -> pd.DataFrame | None:
    kind = str(node.get("kind") or "")
    node_id = str(node.get("id") or "")
    params = dict(node.get("params") or {})

    if kind == "source":
        source_type = str(node.get("type") or "sql")
        if source_type == "sql":
            sql = str(node.get("sql") or "")
            return _frame(warehouse.query(sql, (), max_rows=200000)["rows"])
        if source_type in {"rows", "result"}:
            key = str(params.get("result_id") or node_id)
            data = result_sources.get(key)
            if data is None:
                data = result_sources.get(node_id)
            if data is None:
                raise ValueError(f"未找到结果集 {key}")
            return _frame(data)
        if source_type == "api":
            return _read_api(params)
        if source_type == "file":
            return _read_file(params)
        if source_type == "inline":
            return _frame(params.get("rows") or [])
        raise ValueError(f"不支持的 source 类型: {source_type}")

    upstream = [frames.get(i, pd.DataFrame()) for i in inputs]
    if kind == "sink":
        return upstream[0] if upstream else pd.DataFrame()

    if kind == "operator":
        operator = str(node.get("operator") or params.get("operator") or "")
        if operator == "filter":
            return ops.apply_filter(upstream[0], params)
        if operator == "project":
            return ops.apply_project(upstream[0], params)
        if operator == "limit":
            return ops.apply_limit(upstream[0], params)
        if operator == "aggregate":
            return ops.aggregate(upstream[0], params)
        if operator == "window":
            return ops.window_op(upstream[0], params)
        if operator == "sort":
            columns = [str(c) for c in (params.get("by") or []) if str(c) in upstream[0].columns]
            return upstream[0].sort_values(columns, ascending=not bool(params.get("desc")), kind="stable") if columns else upstream[0]
        if operator == "union":
            return pd.concat(upstream, ignore_index=True) if upstream else pd.DataFrame()
        if operator == "join":
            left = upstream[0] if upstream else pd.DataFrame()
            right = upstream[1] if len(upstream) > 1 else pd.DataFrame()
            on = [str(c) for c in (params.get("on") or [])]
            how = str(params.get("type") or "inner")
            return left.merge(right, on=on or None, how=how)
        if operator in {"sql", "query"} or node.get("sql"):
            sql = str(node.get("sql") or params.get("sql") or "")
            return ops.sql_query({i: f for i, f in zip(inputs, upstream)}, sql)
        if operator in ops.OPERATOR_SCOPE["ai"]:
            return ops.analyze(upstream[0], operator, params)
        if operator in {"python_plugin", "python"}:
            code = str(params.get("code") or node.get("code") or "")
            if not code:
                raise ValueError("python_plugin 需要内联 code（本地 Demo 暂未解析 code_ref）")
            from pipeline.python_plugin import run_code

            output, _metrics, _warnings = run_code(
                code,
                upstream[0] if upstream else pd.DataFrame(),
                {"params": params},
                timeout_ms=int(params.get("timeout_ms") or 8000),
            )
            return output
        # Unknown operator: pass through.
        return upstream[0] if upstream else pd.DataFrame()

    return upstream[0] if upstream else pd.DataFrame()


def _frame(rows: Any) -> pd.DataFrame:
    if isinstance(rows, pd.DataFrame):
        return rows.reset_index(drop=True)
    return pd.DataFrame(rows or [])


def _read_api(params: dict) -> pd.DataFrame:
    url = str(params.get("url") or params.get("endpoint") or "").strip()
    if not url:
        raise ValueError("api_source 缺少 url")
    method = str(params.get("method") or "GET").upper()
    query = params.get("query") or params.get("params") or {}
    if query:
        joiner = "&" if "?" in url else "?"
        url = f"{url}{joiner}{urllib.parse.urlencode(query, doseq=True)}"
    headers = {"Accept": "application/json", **(params.get("headers") or {})}
    token = params.get("token")
    if token:
        headers.setdefault("Authorization", f"Bearer {token}")
    data = None
    if method in {"POST", "PUT", "PATCH"}:
        body = params.get("body") or params.get("json") or {}
        data = json.dumps(body, ensure_ascii=False).encode("utf-8")
        headers.setdefault("Content-Type", "application/json")
    request = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(request, timeout=float(params.get("timeout") or 20)) as response:
            raw = response.read().decode("utf-8", "replace")
    except urllib.error.HTTPError as exc:
        raise ValueError(f"api_source HTTP {exc.code}: {exc.read().decode('utf-8', 'replace')[:200]}") from exc
    except urllib.error.URLError as exc:
        raise ValueError(f"api_source unavailable: {exc.reason}") from exc
    try:
        payload = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise ValueError(f"api_source 返回非 JSON: {raw[:200]}") from exc
    records = _extract_records(payload, str(params.get("data_path") or ""))
    frame = pd.json_normalize(records, sep=".") if records else pd.DataFrame()
    frame = _flatten_frame(frame)
    columns = [str(c) for c in (params.get("columns") or [])]
    if columns:
        frame = frame[[c for c in columns if c in frame.columns]] if any(c in frame.columns for c in columns) else frame
    return frame.reset_index(drop=True)


def _extract_records(payload: Any, path: str) -> list[dict]:
    value = payload
    if path:
        for part in path.split("."):
            if isinstance(value, dict):
                value = value.get(part)
            elif isinstance(value, list):
                try:
                    value = value[int(part)]
                except (ValueError, IndexError):
                    value = None
            else:
                value = None
            if value is None:
                break
    if isinstance(value, list):
        return [item if isinstance(item, dict) else {"value": item} for item in value]
    if isinstance(value, dict):
        for key in ("data", "items", "records", "rows", "result"):
            if isinstance(value.get(key), list):
                return [item if isinstance(item, dict) else {"value": item} for item in value[key]]
        return [value]
    return []


def _flatten_frame(frame: pd.DataFrame) -> pd.DataFrame:
    out = frame.copy()
    for column in out.columns:
        if out[column].dtype == object:
            out[column] = out[column].map(
                lambda value: json.dumps(value, ensure_ascii=False) if isinstance(value, (dict, list)) else value
            )
    return out


def _read_file(params: dict) -> pd.DataFrame:
    raw_path = str(params.get("path") or params.get("file") or params.get("file_path") or "").strip()
    if not raw_path:
        raise ValueError("file_source 缺少 path/file")
    path = _safe_data_path(raw_path)
    if not path.exists():
        raise ValueError(f"file_source 文件不存在: {path.name}")
    fmt = str(params.get("format") or path.suffix.lstrip(".")).lower()
    if fmt in {"json", "jsonl"}:
        text = path.read_text(encoding="utf-8")
        try:
            payload = json.loads(text)
            records = payload if isinstance(payload, list) else _extract_records(payload, str(params.get("data_path") or ""))
        except json.JSONDecodeError:
            records = [json.loads(line) for line in text.splitlines() if line.strip()]
        return _flatten_frame(pd.json_normalize(records, sep=".")) if records else pd.DataFrame()
    if fmt in {"csv", "tsv"}:
        return pd.read_csv(path, sep="\t" if fmt == "tsv" else ",", nrows=int(params.get("limit") or 200000))
    if fmt == "parquet":
        return pd.read_parquet(path)
    raise ValueError(f"不支持的 file 格式: {fmt}")


def _safe_data_path(raw: str) -> Path:
    candidate = Path(raw)
    if not candidate.is_absolute():
        candidate = ROOT / "data" / candidate
    resolved = candidate.resolve()
    allowed = [(ROOT / "data").resolve(), Path(os.environ.get("TEMP", str(ROOT))).resolve()]
    if not any(resolved == base or base in resolved.parents for base in allowed):
        raise ValueError("file 路径超出允许范围")
    return resolved


def _write_file(node: dict, frame: pd.DataFrame) -> dict:
    params = dict(node.get("params") or {})
    task_id = str(params.get("task_id") or "manual").replace("/", "_")
    fmt = str(params.get("format") or "csv").lower()
    name = str(params.get("name") or params.get("filename") or f"{node.get('id') or 'result'}_{int(time.time())}")
    if not name.endswith(f".{fmt}"):
        name = f"{name}.{fmt}"
    base = FILE_SINK_DIR / task_id
    base.mkdir(parents=True, exist_ok=True)
    path = (base / name).resolve()
    if base.resolve() not in path.parents:
        raise ValueError("file sink 路径非法")
    if fmt == "csv":
        frame.to_csv(path, index=False, encoding="utf-8-sig")
    elif fmt in {"json", "jsonl"}:
        path.write_text(json.dumps(_rows(frame, 200000), ensure_ascii=False, indent=2), encoding="utf-8")
    elif fmt == "parquet":
        frame.to_parquet(path, index=False)
    else:
        raise ValueError(f"不支持的 file sink 格式: {fmt}")
    schema = [{"name": str(c), "dtype": str(frame[c].dtype)} for c in frame.columns]
    (base / f"{name}.schema.json").write_text(json.dumps(schema, ensure_ascii=False, indent=2), encoding="utf-8")
    return {
        "filename": name,
        "path": str(path),
        "rows": int(len(frame)),
        "format": fmt,
        "schema": schema,
        "task_id": task_id,
        "source": params.get("source"),
    }


def _rows(frame: pd.DataFrame, limit: int) -> list[dict]:
    frame = frame.head(max(1, int(limit)))
    return [{str(k): _cell(v) for k, v in row.items()} for row in frame.to_dict(orient="records")]


def _cell(value: Any) -> Any:
    if value is None:
        return None
    try:
        if pd.isna(value):
            return None
    except (TypeError, ValueError):
        pass
    if isinstance(value, (np.integer,)):
        return int(value)
    if isinstance(value, (np.floating,)):
        return float(value)
    if isinstance(value, (np.bool_,)):
        return bool(value)
    if isinstance(value, (pd.Timestamp, datetime, date)):
        return value.isoformat()
    if isinstance(value, (list, dict)):
        return value
    if isinstance(value, (str, int, float, bool)):
        return value
    return str(value)
