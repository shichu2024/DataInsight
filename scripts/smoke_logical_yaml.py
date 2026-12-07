"""Smoke test for logical DAG YAML v2.

Run:
    python scripts/smoke_logical_yaml.py
"""
from __future__ import annotations

import copy
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from layered import compile as layer_compile  # noqa: E402
from layered import yaml_dag  # noqa: E402

FAILURES = 0
EXAMPLE = ROOT / "logical-dag-demo.yaml"


def check(label: str, ok: bool, detail: str = "") -> None:
    global FAILURES
    if ok:
        print(f"  ✓ {label}")
    else:
        FAILURES += 1
        print(f"  ✗ {label} {detail}")


def main() -> int:
    document = yaml_dag.load_document(EXAMPLE)
    result = yaml_dag.validate(document)
    check("example valid", result["ok"], str(result["issues"]))
    canonical = result["canonical"]
    check("stage mapping", len(canonical["nodes"]) == 5, str(len(canonical["nodes"])))
    check("connection mapping", all(n.get("inputs") is not None for n in canonical["nodes"]))
    check("sink output", any(o["node"] == "sink_file" for o in canonical["outputs"]))
    pipeline = layer_compile.logical_to_pipeline(canonical)
    check("compile pipeline", any(n.get("sink", {}).get("type") == "file" for n in pipeline["nodes"]))

    # Physical key rejection.
    bad = copy.deepcopy(document)
    bad["spec"]["stages"][0]["operator"]["properties"] = {"engineType": "sparkBatch"}
    check("physical key rejected", bool(yaml_dag.validate(bad)["issues"]))

    # Missing input connection.
    bad = copy.deepcopy(document)
    bad["spec"]["connections"] = [c for c in bad["spec"]["connections"] if c["to"]["stage"] != "factor"]
    check("missing input rejected", bool(yaml_dag.validate(bad)["issues"]))

    # Missing output port.
    bad = copy.deepcopy(document)
    bad["spec"]["connections"][0]["from"]["port"] = "missing"
    check("bad port rejected", bool(yaml_dag.validate(bad)["issues"]))

    # Cycle.
    bad = copy.deepcopy(document)
    bad["spec"]["connections"].append({"from": {"stage": "factor", "port": "output"}, "to": {"stage": "anomaly", "port": "input"}})
    check("cycle rejected", bool(yaml_dag.validate(bad)["issues"]))

    # v1 JSON compatibility.
    v1 = {
        "dag_version": "1.0",
        "nodes": [
            {"id": "src", "kind": "source", "plugin": "sql_source", "params": {}},
            {"id": "out", "kind": "sink", "plugin": "file", "inputs": ["src"], "params": {}},
        ],
        "outputs": [{"id": "result", "node": "out", "mode": "export"}],
    }
    check("v1 compatibility", yaml_dag.validate(v1)["ok"], str(yaml_dag.validate(v1)["issues"]))

    print(f"\n{'PASSED' if FAILURES == 0 else f'FAILED ({FAILURES})'}")
    return 0 if FAILURES == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
