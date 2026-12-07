"""Spark execution adapter with a local pandas fallback.

The engine accepts a standard pipeline produced by ChatBI and rewritten by
OneQuery.  If PySpark is installed it runs on ``SPARK_MASTER`` (default
``local[*]``); otherwise the same pipeline runs on the local executor so the
demo remains runnable.
"""
from __future__ import annotations

import json
import os
import shlex
import shutil
import subprocess
import tempfile
import time
from pathlib import Path
from typing import Any

import pandas as pd

from layered import operators as ops
from layered import pipeline as layer_pipeline
from server import warehouse
from server.logging_setup import get_logger

log = get_logger("compute_engine")

ROOT = Path(__file__).resolve().parents[1]


def _spark_submit() -> str | None:
    explicit = os.environ.get("SPARK_SUBMIT", "").strip()
    if explicit:
        return explicit
    home = os.environ.get("SPARK_HOME", "").strip()
    if home:
        candidate = Path(home) / "bin" / ("spark-submit.cmd" if os.name == "nt" else "spark-submit")
        if candidate.exists():
            return str(candidate)
    return shutil.which("spark-submit")


def backend_info() -> dict:
    submit = _spark_submit()
    try:
        import pyspark  # noqa: F401

        return {
            "backend": "spark-submit" if submit and os.environ.get("SPARK_BACKEND") == "submit" else "spark",
            "spark_master": os.environ.get("SPARK_MASTER", "local[*]"),
            "pyspark": getattr(pyspark, "__version__", "unknown"),
            "spark_submit": submit,
        }
    except Exception:
        return {
            "backend": "spark-submit" if submit else "local-fallback",
            "spark_master": os.environ.get("SPARK_MASTER", "local[*]"),
            "pyspark": None,
            "spark_submit": submit,
            "reason": "pyspark 未安装；配置 spark-submit 可提交集群，否则使用本地 fallback",
        }


def run_pipeline(pipeline: dict, max_rows: int = 5000) -> dict:
    started = time.perf_counter()
    info = backend_info()
    backend = info["backend"]
    if backend == "spark":
        try:
            result = _run_spark(pipeline, max_rows)
            result.update({"backend": "spark", "spark_master": info["spark_master"]})
            result["elapsed_ms"] = round((time.perf_counter() - started) * 1000, 1)
            return result
        except Exception as exc:  # noqa: BLE001 - fall back to local
            log.warning("spark execution failed, falling back to local: %s", str(exc)[:300])
            result = layer_pipeline.run_local(pipeline, max_rows=max_rows)
            result.update(
                {
                    "backend": "local-fallback",
                    "spark_master": info["spark_master"],
                    "spark_error": str(exc)[:500],
                }
            )
            result["elapsed_ms"] = round((time.perf_counter() - started) * 1000, 1)
            return result
    if backend == "spark-submit":
        try:
            result = _run_submit(pipeline, max_rows)
            result.update({"backend": "spark-submit", "spark_master": info["spark_master"]})
            result["elapsed_ms"] = round((time.perf_counter() - started) * 1000, 1)
            return result
        except Exception as exc:  # noqa: BLE001
            log.warning("spark-submit failed, falling back to local: %s", str(exc)[:300])
            result = layer_pipeline.run_local(pipeline, max_rows=max_rows)
            result.update(
                {
                    "backend": "local-fallback",
                    "spark_master": info["spark_master"],
                    "spark_error": str(exc)[:500],
                }
            )
            result["elapsed_ms"] = round((time.perf_counter() - started) * 1000, 1)
            return result
    result = layer_pipeline.run_local(pipeline, max_rows=max_rows)
    result.update({"backend": "local-fallback", "spark_master": info["spark_master"]})
    result["elapsed_ms"] = round((time.perf_counter() - started) * 1000, 1)
    return result


def _run_submit(pipeline: dict, max_rows: int) -> dict:
    submit = _spark_submit()
    if not submit:
        raise RuntimeError("spark-submit 未找到")
    with tempfile.TemporaryDirectory(prefix="datainsight-spark-") as tmp:
        pipeline_path = Path(tmp) / "pipeline.json"
        result_path = Path(tmp) / "result.json"
        pipeline_path.write_text(json.dumps(pipeline, ensure_ascii=False), encoding="utf-8")
        submit_parts = [submit]
        if not Path(submit).exists() and " " in submit:
            submit_parts = shlex.split(submit)
        command = submit_parts + [
            "--master",
            os.environ.get("SPARK_MASTER", "local[*]"),
            "--name",
            os.environ.get("SPARK_APP_NAME", "DataInsight"),
            str(ROOT / "compute_engine" / "spark_job.py"),
            str(pipeline_path),
            str(result_path),
        ]
        if os.environ.get("SPARK_PY_FILES"):
            command[1:1] = ["--py-files", os.environ["SPARK_PY_FILES"]]
        completed = subprocess.run(command, cwd=str(ROOT), capture_output=True, text=True, timeout=600)
        if completed.returncode != 0 or not result_path.exists():
            raise RuntimeError((completed.stderr or completed.stdout or "spark job failed")[-800:])
        return json.loads(result_path.read_text(encoding="utf-8"))


def _read_source(spark, node: dict) -> pd.DataFrame:
    source_type = str(node.get("type") or "sql")
    if source_type == "sql":
        sql = str(node.get("sql") or "")
        rows = warehouse.query(sql, (), max_rows=200000)["rows"]
        return pd.DataFrame(rows)
    if source_type in {"rows", "result"}:
        params = node.get("params") or {}
        return pd.DataFrame(params.get("rows") or [])
    if source_type == "api":
        return layer_pipeline._read_api(node.get("params") or {})
    if source_type == "file":
        return layer_pipeline._read_file(node.get("params") or {})
    if source_type == "parquet":
        path = str(node.get("path") or node.get("params", {}).get("path") or "")
        return spark.read.parquet(path).toPandas()
    if source_type == "csv":
        path = str(node.get("path") or node.get("params", {}).get("path") or "")
        return spark.read.option("header", True).csv(path).toPandas()
    raise ValueError(f"不支持的 source 类型: {source_type}")


def _run_spark(pipeline: dict, max_rows: int) -> dict:
    from pyspark.sql import SparkSession

    master = os.environ.get("SPARK_MASTER", "local[*]")
    app_name = os.environ.get("SPARK_APP_NAME", "DataInsight")
    spark = (
        SparkSession.builder.master(master)
        .appName(app_name)
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", os.environ.get("SPARK_SHUFFLE_PARTITIONS", "8"))
        .getOrCreate()
    )
    try:
        frames: dict[str, Any] = {}
        for node in pipeline.get("nodes") or []:
            node_id = str(node.get("id"))
            kind = str(node.get("kind") or "")
            if kind == "source":
                pdf = _read_source(spark, node)
                df = spark.createDataFrame(pdf)
                df.createOrReplaceTempView(node_id)
                frames[node_id] = df
                continue
            if kind == "sink":
                continue

            inputs = [str(x) for x in (node.get("inputs") or [])]
            operator = str(node.get("operator") or "")
            if operator == "sql" or node.get("sql"):
                sql = str(node.get("sql") or (node.get("params") or {}).get("sql") or "")
                frames[node_id] = spark.sql(sql)
                continue

            upstream = frames.get(inputs[0]) if inputs else None
            if upstream is None:
                frames[node_id] = spark.createDataFrame(pd.DataFrame())
                continue
            pdf = upstream.toPandas()
            params = dict(node.get("params") or {})
            if operator == "filter":
                out = ops.apply_filter(pdf, params)
            elif operator == "project":
                out = ops.apply_project(pdf, params)
            elif operator == "limit":
                out = ops.apply_limit(pdf, params)
            elif operator == "aggregate":
                out = ops.aggregate(pdf, params)
            elif operator == "sort":
                cols = [str(c) for c in (params.get("by") or []) if str(c) in pdf.columns]
                out = pdf.sort_values(cols, ascending=not bool(params.get("desc")), kind="stable") if cols else pdf
            elif operator == "union":
                out = pd.concat([frames[i].toPandas() for i in inputs], ignore_index=True)
            elif operator in ops.OPERATOR_SCOPE["ai"]:
                out = ops.analyze(pdf, operator, params)
            elif operator in {"python_plugin", "python"}:
                from pipeline.python_plugin import run_code

                code = str(params.get("code") or node.get("code") or "")
                if not code:
                    raise ValueError("python_plugin 需要内联 code")
                out, _metrics, _warnings = run_code(
                    code, pdf, {"params": params}, timeout_ms=int(params.get("timeout_ms") or 8000)
                )
            else:
                out = pdf
            frames[node_id] = spark.createDataFrame(out)

        outputs: dict[str, list] = {}
        files: list[dict] = []
        primary = pd.DataFrame()
        for node in pipeline.get("nodes") or []:
            if node.get("kind") != "sink":
                continue
            inputs = [str(x) for x in (node.get("inputs") or [])]
            df = frames.get(inputs[0]) if inputs else None
            if df is None:
                continue
            pdf = df.limit(max_rows).toPandas()
            if primary.empty:
                primary = pdf
            rows = layer_pipeline._rows(pdf, max_rows)
            outputs[str(node.get("id"))] = rows
            sink = node.get("sink") or {}
            if str(sink.get("type") or "") == "file":
                files.append(layer_pipeline._write_file(node, pdf))
        return {
            "rows": layer_pipeline._rows(primary, max_rows),
            "columns": [str(c) for c in primary.columns],
            "row_count": int(len(primary)),
            "outputs": outputs,
            "files": files,
            "errors": [],
        }
    finally:
        spark.stop()
