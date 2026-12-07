"""Verify the spark-submit contract without a Spark installation.

Run:
    python scripts/smoke_spark_submit.py
"""
from __future__ import annotations

import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

os.environ["SPARK_BACKEND"] = "submit"
os.environ["SPARK_SUBMIT"] = f'"{sys.executable}" "{ROOT / "scripts" / "dev" / "fake_spark_submit.py"}"'
os.environ["SPARK_MASTER"] = "local[*]"

from compute_engine import runner  # noqa: E402

pipeline = {
    "pipeline_version": "1.0",
    "nodes": [
        {"id": "s1", "kind": "source", "type": "sql",
         "sql": "SELECT region, revenue FROM fact_orders WHERE status != 'cancelled'"},
        {"id": "op", "kind": "operator", "operator": "aggregate", "inputs": ["s1"],
         "params": {"group_by": ["region"], "metrics": [{"metric": "gmv", "as": "gmv"}]}},
        {"id": "out", "kind": "sink", "sink": {"type": "table", "mode": "preview"}, "inputs": ["op"]},
    ],
}

info = runner.backend_info()
print("backend:", info)
assert info["backend"] == "spark-submit", info
result = runner.run_pipeline(pipeline)
print("result:", {k: result.get(k) for k in ("backend", "row_count", "columns", "spark_error")})
assert result.get("backend") == "spark-submit", result
assert result.get("row_count", 0) > 0, result
print("PASSED")
