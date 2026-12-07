"""Spark driver entry used by ``spark-submit``.

python spark_job.py <pipeline.json> <result.json>
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from compute_engine import runner  # noqa: E402


def main() -> int:
    if len(sys.argv) < 3:
        print("usage: spark_job.py <pipeline.json> <result.json>")
        return 2
    pipeline = json.loads(Path(sys.argv[1]).read_text(encoding="utf-8"))
    result = runner._run_spark(pipeline, max_rows=int(__import__("os").environ.get("SPARK_MAX_ROWS", "5000")))
    Path(sys.argv[2]).write_text(json.dumps(result, ensure_ascii=False, default=str), encoding="utf-8")
    print(json.dumps({"status": "ok", "rows": result.get("row_count", 0)}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
