"""Fake spark-submit used only by scripts/smoke_spark_submit.py.

It accepts the same CLI shape as spark-submit and runs the pipeline locally so
we can verify command construction, JSON hand-off and result parsing without a
real Spark installation.
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from layered import pipeline as layer_pipeline  # noqa: E402

args = [a for a in sys.argv[1:]]
if len(args) < 2:
    print("fake spark-submit: missing pipeline/result", file=sys.stderr)
    raise SystemExit(2)
pipeline_path, result_path = args[-2], args[-1]
pipeline = json.loads(Path(pipeline_path).read_text(encoding="utf-8"))
result = layer_pipeline.run_local(pipeline, max_rows=5000)
Path(result_path).write_text(json.dumps(result, ensure_ascii=False, default=str), encoding="utf-8")
print(json.dumps({"status": "ok", "backend": "fake-spark-submit", "rows": result.get("row_count", 0)}))
