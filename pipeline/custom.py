"""Custom Python plugins.

A custom plugin is a named, parameterised Python snippet persisted in
``data/custom_plugins.json``.  It is exposed in the plugin catalog exactly like a
built-in plugin, so designers, the UI and the LLM can select it and fill its
parameters.

The snippet receives:

    df       pandas DataFrame (upstream node output)
    params   dict of resolved parameters
    <name>   each parameter also injected as a variable
    pd, np, math, json, datetime   pre-injected modules

and must set ``result`` (or ``df``) and optionally ``metrics``.
"""
from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path

import pandas as pd

from config import CUSTOM_PLUGINS_FILE, ensure_dirs
from pipeline import registry
from pipeline.model import ParamSpec
from pipeline.python_plugin import UnsafeCode, run_code, validate_code
from pipeline.registry import PluginOutput, plugin

RESERVED = {"df", "params", "pd", "np", "math", "json", "metrics", "result", "datetime", "date", "timedelta"}

BUILTIN_CUSTOM = [
    {
        "name": "weekday_profile",
        "title": "星期分布画像",
        "description": "把日粒度数据映射到星期，计算各星期的均值与相对指数，定位周末效应。",
        "params": [
            {"name": "time_column", "label": "时间字段", "type": "string", "default": "",
             "description": "留空自动识别 day/order_date/month"},
            {"name": "value_column", "label": "数值字段", "type": "column", "default": "revenue"},
        ],
        "tags": ["custom", "seasonality", "weekday"],
        "output": "table",
        "code": (
            "df = df.copy()\n"
            "time_col = params.get('time_column') or ''\n"
            "if time_col not in df.columns:\n"
            "    time_col = next((c for c in ['day', 'order_date', 'month', 'order_month'] if c in df.columns), None)\n"
            "if time_col is None:\n"
            "    raise ValueError('找不到时间字段，可用列：' + ', '.join(map(str, df.columns)))\n"
            "value_col = params.get('value_column') or 'revenue'\n"
            "if value_col not in df.columns:\n"
            "    value_col = next((c for c in df.columns if c != time_col), None)\n"
            "if value_col is None:\n"
            "    raise ValueError('找不到数值字段')\n"
            "names = ['周一', '周二', '周三', '周四', '周五', '周六', '周日']\n"
            "dt = pd.to_datetime(df[time_col].astype(str), errors='coerce')\n"
            "df['_weekday'] = dt.dt.dayofweek\n"
            "work = df.dropna(subset=['_weekday']).copy()\n"
            "work['_name'] = work['_weekday'].map(lambda i: names[int(i)])\n"
            "agg = work.groupby('_weekday').agg(name=('_name', 'first'), avg=(value_col, 'mean'), days=(value_col, 'size'))\n"
            "agg = agg.reset_index()\n"
            "mean_avg = float(agg['avg'].mean()) or 1.0\n"
            "agg['index_vs_mean'] = (agg['avg'] / mean_avg * 100).round(1)\n"
            "agg['avg'] = agg['avg'].round(2)\n"
            "result = agg[['_weekday', 'name', 'avg', 'index_vs_mean', 'days']].rename(columns={'_weekday': 'weekday', 'name': 'weekday_name'})\n"
            "metrics = {\n"
            "    'peak_weekday': str(agg.loc[agg['index_vs_mean'].idxmax(), 'name']),\n"
            "    'peak_index': float(agg['index_vs_mean'].max()),\n"
            "    'trough_weekday': str(agg.loc[agg['index_vs_mean'].idxmin(), 'name']),\n"
            "    'trough_index': float(agg['index_vs_mean'].min()),\n"
            "}\n"
        ),
    },
    {
        "name": "concentration_hhi",
        "title": "集中度 HHI / CR3",
        "description": "计算维度结构的赫芬达尔指数与前三集中度，判断收入是否过度依赖头部。",
        "params": [
            {"name": "dimension", "label": "维度字段", "type": "string", "default": "category"},
            {"name": "value_column", "label": "数值字段", "type": "column", "default": "revenue"},
        ],
        "tags": ["custom", "concentration", "structure"],
        "output": "table",
        "code": (
            "dim = params.get('dimension') or 'category'\n"
            "if dim not in df.columns:\n"
            "    dim = next((c for c in ['category', 'region', 'channel', 'segment'] if c in df.columns), None)\n"
            "if dim is None:\n"
            "    raise ValueError('找不到维度字段')\n"
            "value = params.get('value_column') or 'revenue'\n"
            "if value not in df.columns:\n"
            "    value = next((c for c in df.columns if c != dim), None)\n"
            "agg = df.groupby(dim)[value].sum().sort_values(ascending=False)\n"
            "total = float(agg.sum()) or 1.0\n"
            "shares = agg / total\n"
            "hhi = float((shares ** 2).sum() * 10000)\n"
            "cr3 = float(shares.head(3).sum() * 100)\n"
            "result = pd.DataFrame([{\n"
            "    'dimension': dim,\n"
            "    'items': int(len(agg)),\n"
            "    'hhi': round(hhi, 1),\n"
            "    'cr3': round(cr3, 2),\n"
            "    'top_item': str(agg.index[0]),\n"
            "    'top_share': round(float(shares.iloc[0] * 100), 2),\n"
            "}])\n"
            "metrics = {\n"
            "    'hhi': round(hhi, 1),\n"
            "    'cr3': round(cr3, 2),\n"
            "    'level': '高集中' if hhi >= 2500 else ('中等集中' if hhi >= 1500 else '较分散'),\n"
            "    'top_item': str(agg.index[0]),\n"
            "}\n"
        ),
    },
]


def _load_file() -> dict:
    ensure_dirs()
    if not CUSTOM_PLUGINS_FILE.exists():
        payload = {"version": 1, "plugins": BUILTIN_CUSTOM}
        _write_file(payload)
        return payload
    try:
        payload = json.loads(CUSTOM_PLUGINS_FILE.read_text(encoding="utf-8"))
    except (json.JSONDecodeError, OSError):
        payload = {"version": 1, "plugins": BUILTIN_CUSTOM}
        _write_file(payload)
    if not isinstance(payload, dict):
        payload = {"version": 1, "plugins": []}
    payload.setdefault("plugins", [])
    return payload


def _write_file(payload: dict) -> None:
    ensure_dirs()
    payload = {**payload, "updated_at": datetime.now().astimezone().isoformat(timespec="seconds")}
    CUSTOM_PLUGINS_FILE.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")


def _normalise(spec: dict) -> dict:
    name = str(spec.get("name") or "").strip()
    if not name or not all(ch.isalnum() or ch in "_-" for ch in name):
        raise ValueError("插件 name 只能包含字母、数字、下划线和短横线")
    for reserved in RESERVED:
        if name == reserved:
            raise ValueError(f"插件名不能是保留字 {reserved}")
    params = []
    for raw in spec.get("params") or []:
        param = ParamSpec.from_dict(raw)
        if param.name in RESERVED:
            raise ValueError(f"参数名不能是保留字 {param.name}")
        params.append(param.to_dict())
    return {
        "name": name,
        "title": str(spec.get("title") or name),
        "description": str(spec.get("description") or ""),
        "params": params,
        "tags": [str(t) for t in (spec.get("tags") or ["custom"])],
        "output": str(spec.get("output") or "table"),
        "code": str(spec.get("code") or ""),
    }


def _register(spec: dict) -> None:
    code = spec["code"]
    warnings = validate_code(code)
    param_names = [p["name"] for p in spec["params"]]
    plugin_specs = [ParamSpec.from_dict(p) for p in spec["params"]]

    def handler(node, inputs, ctx, *, _code=code, _params=param_names, _title=spec["title"]):
        frame = inputs[0].frame if inputs and inputs[0].frame is not None else pd.DataFrame()
        resolved = {name: node.params.get(name) for name in _params}
        extra = dict(resolved)
        extra["params"] = resolved
        try:
            output, metrics, _warnings = run_code(_code, frame, extra=extra)
        except UnsafeCode as exc:
            return PluginOutput(error=f"自定义插件代码校验失败：{exc}")
        except Exception as exc:  # noqa: BLE001
            return PluginOutput(error=f"自定义插件执行失败：{type(exc).__name__}: {exc}")
        artifact = {
            "kind": "python_code",
            "title": f"自定义插件 · {_title}",
            "subtitle": spec["name"],
            "data": {
                "code": _code,
                "node_id": node.id,
                "plugin": spec["name"],
                "params": resolved,
                "rows_in": int(len(frame)),
                "rows_out": int(len(output)),
                "metrics": {k: v for k, v in metrics.items() if isinstance(v, (int, float, str, bool, list, dict))},
            },
        }
        return PluginOutput(
            frame=output,
            metrics={"custom_metrics": metrics, "rows_in": len(frame), "rows_out": len(output),
                     "plugin": spec["name"], "params": resolved},
            artifacts=[artifact],
            note=f"{_title} · {len(output)} 行",
        )

    registry.unregister(spec["name"])
    registry.plugin(
        name=spec["name"],
        title=spec["title"],
        kind="custom",
        description=spec["description"],
        params=plugin_specs,
        tags=spec["tags"],
        output=spec["output"],
        category="custom",
        origin="custom",
    )(handler)


def reload() -> dict:
    """(Re)load custom plugins from disk and register them."""
    payload = _load_file()
    loaded, failed = [], []
    for raw in payload.get("plugins") or []:
        try:
            spec = _normalise(raw)
            _register(spec)
            loaded.append(spec["name"])
        except Exception as exc:  # noqa: BLE001 - keep other plugins usable
            failed.append({"plugin": raw.get("name"), "error": str(exc)})
    return {"loaded": loaded, "failed": failed, "file": str(CUSTOM_PLUGINS_FILE)}


def list_specs() -> list[dict]:
    payload = _load_file()
    return [_normalise(raw) for raw in payload.get("plugins") or []]


def save(spec: dict, replace: bool = True) -> dict:
    spec = _normalise(spec)
    validate_code(spec["code"])
    payload = _load_file()
    plugins = payload.get("plugins") or []
    index = next((i for i, item in enumerate(plugins) if item.get("name") == spec["name"]), None)
    if index is None:
        plugins.append(spec)
    elif replace:
        plugins[index] = spec
    else:
        raise ValueError(f"插件 {spec['name']} 已存在")
    payload["plugins"] = plugins
    _write_file(payload)
    _register(spec)
    return spec


def delete(name: str) -> bool:
    payload = _load_file()
    plugins = [item for item in payload.get("plugins") or [] if item.get("name") != name]
    if len(plugins) == len(payload.get("plugins") or []):
        return False
    payload["plugins"] = plugins
    _write_file(payload)
    registry.unregister(name)
    return True


def load_all() -> dict:
    return reload()
