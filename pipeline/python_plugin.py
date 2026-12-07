"""Standard Python plugin.

Executes generated or authored Python against a DataFrame.  The plugin is the
execution seam for "generate code, then run it": the designer emits code, the
engine runs it here, and the UI shows both the code and the resulting data.

Security model (defence in depth, not a hard sandbox):

1. AST allow-list: no imports except pandas/numpy/math/json/re/datetime,
   no dunder access, no dangerous builtins (eval/exec/open/compile/...).
2. Restricted builtins and pre-injected modules only.
3. Wall-clock limit enforced with a trace hook, plus row/size limits.
4. Runs in the application process; for untrusted multi-tenant code, deploy a
   subprocess/container sandbox instead (documented in DESIGN.md).
"""
from __future__ import annotations

import ast
import json
import math
import sys
import threading
import time
from datetime import date, datetime, timedelta

import numpy as np
import pandas as pd

from config import PIPELINE_PYTHON_TIMEOUT_MS
from pipeline.model import ParamSpec
from pipeline.registry import PluginOutput, plugin

ALLOWED_IMPORTS = {"pandas", "numpy", "math", "json", "re", "datetime", "statistics", "itertools"}
FORBIDDEN_NAMES = {
    "eval", "exec", "compile", "open", "input", "globals", "locals", "vars",
    "getattr", "setattr", "delattr", "breakpoint", "help", "exit", "quit",
    "__import__", "memoryview", "object",
}
SAFE_BUILTINS = {
    "abs": abs, "all": all, "any": any, "bool": bool, "dict": dict, "enumerate": enumerate,
    "filter": filter, "float": float, "int": int, "isinstance": isinstance, "len": len,
    "list": list, "map": map, "max": max, "min": min, "range": range, "reversed": reversed,
    "round": round, "set": set, "sorted": sorted, "str": str, "sum": sum, "tuple": tuple,
    "zip": zip, "print": print, "ValueError": ValueError, "TypeError": TypeError,
    "KeyError": KeyError, "Exception": Exception, "True": True, "False": False, "None": None,
}


class UnsafeCode(ValueError):
    pass


def validate_code(code: str) -> list[str]:
    """Static checks. Returns warnings; raises UnsafeCode on hard violations."""
    if not code or not code.strip():
        raise UnsafeCode("代码为空")
    if len(code) > 20000:
        raise UnsafeCode("代码超过 20000 字符")
    try:
        tree = ast.parse(code, mode="exec")
    except SyntaxError as exc:
        raise UnsafeCode(f"语法错误：{exc}") from exc

    warnings: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                root = alias.name.split(".")[0]
                if root not in ALLOWED_IMPORTS:
                    raise UnsafeCode(f"不允许导入模块 {alias.name}")
                warnings.append(f"导入 {alias.name}")
        elif isinstance(node, ast.ImportFrom):
            root = (node.module or "").split(".")[0]
            if root not in ALLOWED_IMPORTS:
                raise UnsafeCode(f"不允许从 {node.module} 导入")
        elif isinstance(node, ast.Attribute):
            if node.attr.startswith("_"):
                raise UnsafeCode(f"不允许访问私有属性 .{node.attr}")
        elif isinstance(node, ast.Name):
            if node.id.startswith("__"):
                raise UnsafeCode(f"不允许使用 {node.id}")
            if node.id in FORBIDDEN_NAMES:
                raise UnsafeCode(f"不允许调用 {node.id}")
        elif isinstance(node, ast.Call):
            func = node.func
            if isinstance(func, ast.Name) and func.id in FORBIDDEN_NAMES:
                raise UnsafeCode(f"不允许调用 {func.id}")
            if isinstance(func, ast.Attribute) and func.attr in {"system", "popen", "spawn", "remove", "unlink", "rmdir"}:
                raise UnsafeCode(f"不允许调用 {func.attr}")
        elif isinstance(node, (ast.Global, ast.Nonlocal)):
            raise UnsafeCode("不允许 global/nonlocal")
        elif isinstance(node, ast.AsyncFunctionDef):
            raise UnsafeCode("不支持 async 函数")
    return warnings


def _run_with_deadline(exec_fn, deadline_ms: int):
    """Run exec_fn in a worker thread and abort it on timeout via sys.settrace."""
    result: dict = {}
    finished = threading.Event()
    deadline = time.perf_counter() + max(0.2, deadline_ms / 1000.0)

    def trace(frame, event, arg):
        if event == "line" and time.perf_counter() > deadline:
            raise TimeoutError("python 插件执行超时")
        return trace

    def worker():
        sys.settrace(trace)
        try:
            result["value"] = exec_fn()
        except BaseException as exc:  # noqa: BLE001 - surface any failure to caller
            result["error"] = exc
        finally:
            sys.settrace(None)
            finished.set()

    thread = threading.Thread(target=worker, daemon=True)
    thread.start()
    finished.wait(max(0.3, deadline_ms / 1000.0 + 0.5))
    if not finished.is_set():
        raise TimeoutError("python 插件执行超时")
    if "error" in result:
        raise result["error"]
    return result.get("value")


def build_environment(frame: pd.DataFrame, extra: dict | None = None) -> dict:
    env: dict = {
        "__builtins__": SAFE_BUILTINS,
        "pd": pd,
        "np": np,
        "math": math,
        "json": json,
        "df": frame.copy(),
        "metrics": {},
        "date": date,
        "datetime": datetime,
        "timedelta": timedelta,
    }
    if extra:
        env.update(extra)
    return env


def run_code(code: str, frame: pd.DataFrame, extra: dict | None = None, timeout_ms: int | None = None) -> tuple[pd.DataFrame, dict, list[str]]:
    warnings = validate_code(code)
    env = build_environment(frame, extra)
    compiled = compile(code, "<pipeline-python>", "exec")

    def execute():
        exec(compiled, env, env)  # noqa: S102 - sandboxed by validate_code + SAFE_BUILTINS
        output = env.get("result", env.get("df"))
        metrics = env.get("metrics") or {}
        return output, metrics

    output, metrics = _run_with_deadline(execute, timeout_ms or PIPELINE_PYTHON_TIMEOUT_MS)
    if output is None:
        raise ValueError("代码没有产生 result 或 df 输出")
    if isinstance(output, pd.Series):
        output = output.to_frame("value")
    if not isinstance(output, pd.DataFrame):
        if isinstance(output, (int, float, str, bool)):
            output = pd.DataFrame([{"value": output}])
        else:
            raise ValueError(f"输出类型不支持：{type(output).__name__}")
    if not isinstance(metrics, dict):
        metrics = {"result": metrics}
    return output.reset_index(drop=True), metrics, warnings


@plugin(
    "python_transform",
    "Python 数据变换",
    "python",
    "执行 Python 代码处理 DataFrame。代码可读写 df，设置 result/metrics 作为输出。",
    params=[
        ParamSpec("code", "代码", "code", required=True,
                  description="使用 df（pandas DataFrame）；可设置 result 覆盖输出、metrics 字典输出指标"),
        ParamSpec("description", "代码说明", "string", default="", description="这段代码做什么"),
        ParamSpec("timeout_ms", "超时(ms)", "integer", default=8000, min=200, max=30000),
        ParamSpec("max_rows", "输出行数上限", "integer", default=20000, min=1, max=200000),
    ],
    tags=["python", "generated", "transform"],
    output="table",
    category="python",
)
def python_transform(node, inputs, ctx):
    frame = None
    if inputs:
        frame = inputs[0].frame
    if frame is None:
        frame = pd.DataFrame()
    code = str(node.params.get("code") or "")
    started = time.perf_counter()
    try:
        output, metrics, warnings = run_code(
            code,
            frame,
            timeout_ms=int(node.params.get("timeout_ms") or PIPELINE_PYTHON_TIMEOUT_MS),
        )
    except UnsafeCode as exc:
        return PluginOutput(error=f"代码校验失败：{exc}")
    except TimeoutError:
        return PluginOutput(error="python 插件执行超时")
    except Exception as exc:  # noqa: BLE001 - report to the node card
        return PluginOutput(error=f"python 执行失败：{type(exc).__name__}: {exc}")
    max_rows = int(node.params.get("max_rows") or 20000)
    truncated = len(output) > max_rows
    output = output.head(max_rows)
    elapsed = (time.perf_counter() - started) * 1000
    artifact = {
        "kind": "python_code",
        "title": "Python 生成代码",
        "subtitle": str(node.params.get("description") or "") or f"{len(code.splitlines())} 行",
        "data": {
            "code": code,
            "node_id": node.id,
            "warnings": warnings,
            "rows_in": 0 if frame is None else int(len(frame)),
            "rows_out": int(len(output)),
            "elapsed_ms": round(elapsed, 1),
            "metrics": {k: v for k, v in metrics.items() if isinstance(v, (int, float, str, bool, list, dict))},
        },
    }
    return PluginOutput(
        frame=output,
        metrics={"python_metrics": metrics, "rows_in": 0 if frame is None else len(frame),
                 "rows_out": len(output), "truncated": truncated, "elapsed_ms": round(elapsed, 1)},
        artifacts=[artifact],
        note=f"python 输出 {len(output)} 行 · {elapsed:.0f} ms",
    )
