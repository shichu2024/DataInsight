"""Validate and optionally compile a logical DAG YAML/JSON file.

Examples:
    python scripts/validate_logical_dag.py logical-dag-demo.yaml
    python scripts/validate_logical_dag.py logical-dag-demo.yaml --canonical
    python scripts/validate_logical_dag.py logical-dag-demo.yaml --pipeline
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from layered import compile as layer_compile  # noqa: E402
from layered import yaml_dag  # noqa: E402


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("files", nargs="+")
    parser.add_argument("--canonical", action="store_true", help="print canonical v1 DAG")
    parser.add_argument("--pipeline", action="store_true", help="print compiled standard pipeline")
    args = parser.parse_args()
    failed = 0
    for name in args.files:
        path = Path(name)
        if not path.exists():
            print(f"FAIL {name}: file not found")
            failed += 1
            continue
        try:
            result = yaml_dag.validate(path)
        except yaml_dag.LogicalDagError as exc:
            print(f"FAIL {name}: {exc}")
            failed += 1
            continue
        if result["issues"]:
            failed += 1
            print(f"FAIL {name}")
            for issue in result["issues"]:
                print("  -", issue)
            continue
        print(f"OK {name} ({len(result['canonical'].get('nodes') or [])} stages)")
        for warning in result["warnings"]:
            print("  warning:", warning)
        if args.canonical:
            print(json.dumps(result["canonical"], ensure_ascii=False, indent=2))
        if args.pipeline:
            print(json.dumps(layer_compile.logical_to_pipeline(result["canonical"]), ensure_ascii=False, indent=2))
    return 0 if failed == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
